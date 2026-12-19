"""API HTTP du pipeline : reçoit des fichiers, les dépose dans S3 et publie un job dans SQS.

Contrat : voir docs/CONTRAT.md (source de vérité partagée avec le worker).
"""

import json
import os
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from flask import Flask, Response, jsonify, request
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from werkzeug.utils import secure_filename

APP_VERSION = os.environ.get("APP_VERSION", "dev")
BUCKET_NAME = os.environ.get("BUCKET_NAME", "uploads")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "jobs")
TABLE_NAME = os.environ.get("TABLE_NAME", "results")
SECRETS_DIR = os.environ.get("SECRETS_DIR", "/run/secrets")

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # 10 Mo max par fichier

# --- Métriques Prometheus -----------------------------------------------------
# Noms et types fixés par docs/CONTRAT.md (le dashboard Grafana les utilise tels quels).
UPLOADS = Counter("uploads_total", "Fichiers déposés avec succès (job publié dans SQS)")
HTTP_REQUESTS = Counter("http_requests_total", "Requêtes HTTP traitées par l'API", ["route", "code"])
UPLOAD_BYTES = Histogram(
    "upload_bytes",
    "Taille des fichiers déposés, en octets",
    buckets=(100, 1_000, 10_000, 100_000, 1_000_000, 10 * 1024 * 1024),  # de 100 o à 10 Mo
)

AWS_ERRORS = (BotoCoreError, ClientError)  # Floci injoignable, ressource absente, timeout…


def read_secret(name, env_var):
    """Lit un Docker secret (/run/secrets/<name>), sinon la variable d'environnement."""
    try:
        with open(os.path.join(SECRETS_DIR, name), encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return os.environ.get(env_var)


def aws(service, kind="client"):
    """Crée un client (ou une ressource) boto3 pointant vers Floci."""
    factory = boto3.client if kind == "client" else boto3.resource
    return factory(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=read_secret("aws_access_key_id", "AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=read_secret("aws_secret_access_key", "AWS_SECRET_ACCESS_KEY"),
        config=Config(connect_timeout=2, read_timeout=5, retries={"max_attempts": 2}),
    )


def to_json(item):
    """DynamoDB renvoie les nombres en Decimal : on les convertit en int."""
    return {k: int(v) if isinstance(v, Decimal) else v for k, v in item.items()}


@app.after_request
def count_request(response):
    # Le label `route` reprend le modèle de la route (/status/<job_id>) et non l'URL réelle :
    # sinon chaque job_id créerait une nouvelle série Prometheus.
    route = request.url_rule.rule if request.url_rule else "unknown"
    HTTP_REQUESTS.labels(route=route, code=str(response.status_code)).inc()
    return response


@app.errorhandler(413)
def file_too_large(_err):
    return jsonify(error="fichier trop volumineux (10 Mo max)"), 413


@app.errorhandler(BotoCoreError)
@app.errorhandler(ClientError)
def storage_unavailable(err):
    # Floci (S3, DynamoDB ou SQS) ne répond pas : 503 explicite plutôt qu'une erreur 500.
    app.logger.warning("stockage indisponible : %s", err)
    return jsonify(error="stockage indisponible, réessayez plus tard"), 503


@app.get("/healthz")
def healthz():
    try:
        aws("s3").head_bucket(Bucket=BUCKET_NAME)  # Floci répond ET le bucket existe
    except AWS_ERRORS as err:
        app.logger.warning("healthz : Floci injoignable : %s", err)
        return jsonify(status="error"), 503
    return jsonify(status="ok", version=APP_VERSION)


@app.post("/upload")
def upload():
    file = request.files.get("file")
    if file is None or not file.filename:
        return jsonify(error="champ multipart 'file' manquant"), 400
    data = file.read()
    job_id = str(uuid.uuid4())
    filename = secure_filename(file.filename) or "fichier"
    key = f"{job_id}/{filename}"
    now = datetime.now(UTC).isoformat()

    # Ordre imposé par le contrat : S3 → DynamoDB → SQS.
    # 1. Le fichier d'abord : quand le worker lira le message, l'objet existera déjà.
    aws("s3").put_object(Bucket=BUCKET_NAME, Key=key, Body=data)

    # 2. L'item PENDING avant le message : /status répond tout de suite, et le worker
    #    ne peut pas passer l'item à DONE avant qu'il existe (sinon PENDING écraserait DONE).
    aws("dynamodb", "resource").Table(TABLE_NAME).put_item(
        Item={"job_id": job_id, "status": "PENDING", "filename": filename, "submitted_at": now}
    )

    # 3. Le message en dernier : c'est lui qui déclenche le traitement par le worker.
    sqs = aws("sqs")
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
    message = {"job_id": job_id, "bucket": BUCKET_NAME, "key": key, "filename": filename, "submitted_at": now}
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(message))

    # Métriques comptées seulement quand le job est réellement publié.
    UPLOADS.inc()
    UPLOAD_BYTES.observe(len(data))
    return jsonify(job_id=job_id), 202


@app.get("/status/<job_id>")
def status(job_id):
    item = aws("dynamodb", "resource").Table(TABLE_NAME).get_item(Key={"job_id": job_id}).get("Item")
    if item is None:
        return jsonify(error=f"job {job_id} inconnu"), 404
    return jsonify(to_json(item))


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)
