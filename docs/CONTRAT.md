# Contrat d'interface v1

> Source de vérité partagée par l'API, le worker, la plateforme et la CI.
> À remplir **ensemble** en séquence 0, puis à valider dans l'issue « Contrat d'interface v1 »
> (modèle d'issue « Contrat d'interface »). Toute modification ultérieure passe par une PR relue
> par les rôles concernés.
>
> Validé par : API ☐ · Worker ☐ · Plateforme ☑ · CI & Ops ☑

## Ressources AWS (Floci)

| Élément | Valeur |
|---|---|
| Endpoint (dans le réseau Docker) | `http://floci:4566` |
| Région | `us-east-1` |
| Bucket S3 | `uploads` |
| Queue SQS | `jobs` |
| Dead-letter queue | `jobs-dlq`, `maxReceiveCount=3` |
| Table DynamoDB | `results`, clé de partition `job_id` (S), `PAY_PER_REQUEST` |
| Clé S3 d'un fichier | `<job_id>/<filename>` (filename passé dans `secure_filename`) |

## Message SQS (JSON, publié par l'API)

```json
{
  "job_id": "3f2b8c1e-7a4d-4e9b-9c1a-2d5f6e7a8b90",
  "bucket": "uploads",
  "key": "3f2b8c1e-7a4d-4e9b-9c1a-2d5f6e7a8b90/rapport.txt",
  "filename": "rapport.txt",
  "submitted_at": "2026-12-18T12:00:00+00:00"
}
```

Champs obligatoires pour le worker : `job_id`, `bucket`, `key`. `job_id` est un UUID v4 (36 caractères).

## Item DynamoDB (`results`)

| Attribut | Type | Écrit par | Remarque |
|---|---|---|---|
| `job_id` | S | API | clé de partition |
| `status` | S | API puis worker | valeurs possibles : `PENDING`, `DONE`, `FAILED` |
| `filename` | S | API (repris par le worker) | nom du fichier déposé |
| `submitted_at` | S | API | date ISO 8601 UTC |
| `lines` | N | worker | si `DONE` |
| `words` | N | worker | si `DONE` |
| `bytes` | N | worker | si `DONE` |
| `sha256` | S | worker | empreinte hexadécimale, si `DONE` |
| `processed_at` | S | worker | date ISO 8601 UTC, si `DONE` ou `FAILED` |
| `error` | S | worker | message d'erreur, si `FAILED` (ex. « fichier introuvable ») |

## API HTTP (port 8000)

| Route | Requête | Réponses |
|---|---|---|
| `POST /upload` | multipart/form-data, champ `file` (10 Mo max) | `202 {"job_id": "…"}` · `400 {"error": …}` si `file` manque · `413` si trop gros |
| `GET /status/<job_id>` | aucun corps | `200` avec l'item DynamoDB (nombres en entiers) · `404 {"error": …}` si inconnu |
| `GET /healthz` | aucun corps | `200 {"status": "ok", "version": "<APP_VERSION>"}` si Floci répond · `503 {"status": "error"}` sinon |
| `GET /metrics` | aucun corps | `200`, format texte Prometheus |

## Gestion des erreurs du worker

| Cas | Décision |
|---|---|
| Succès | item `DONE` + statistiques, `delete_message`, `jobs_processed_total` +1 |
| Fichier S3 absent | item `FAILED` avec `error` contenant « introuvable », `delete_message`, `jobs_failed_total` +1 (pas de retry) |
| Message illisible | pas de `delete_message` : `change_message_visibility(VisibilityTimeout=0)`, `jobs_failed_total` +1 ; après 3 réceptions SQS l'envoie dans `jobs-dlq`. Le worker ne plante jamais. |

## Métriques Prometheus

| Service | Port | Métriques |
|---|---|---|
| API | 8000 (`/metrics`) | `uploads_total` (Counter), `http_requests_total{route,code}` (Counter), `upload_bytes` (Histogram, 100 o à 10 Mo) |
| Worker | 9100 (`/metrics`) | `jobs_processed_total` (Counter), `jobs_failed_total` (Counter), `job_processing_seconds` (Histogram) |

## Configuration commune

| Variable | Défaut |
|---|---|
| `AWS_ENDPOINT_URL` | `http://floci:4566` |
| `AWS_DEFAULT_REGION` | `us-east-1` |
| `BUCKET_NAME` | `uploads` |
| `QUEUE_NAME` | `jobs` (la DLQ s'appelle `${QUEUE_NAME}-dlq`) |
| `TABLE_NAME` | `results` |
| `METRICS_PORT` (worker) | `9100` |
| `SECRETS_DIR` | `/run/secrets` |
| `APP_VERSION` (API) | `dev` (fixé au build par `ARG APP_VERSION`) |

**Secrets** : Docker secrets `aws_access_key_id` et `aws_secret_access_key`, lus dans `/run/secrets/<nom>` par l'API, le worker et l'init. S'ils sont absents (mode compose), on lit les variables `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (valeur `test` pour Floci).
