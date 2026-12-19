# syntax=docker/dockerfile:1
# Build multi-stage : pip et ses fichiers temporaires restent dans le stage `builder`,
# l'image finale (slim) ne contient que Python, le venv des dépendances et app.py.

# --- Stage 1 : installation des dépendances dans un venv ------------------------
FROM python:3.12.16-slim-trixie AS builder
RUN python -m venv /opt/venv
COPY requirements.txt /tmp/requirements.txt
RUN /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# --- Stage 2 : image d'exécution -------------------------------------------------
FROM python:3.12.16-slim-trixie
ARG APP_VERSION=1.0.0
# Une seule variable auto-référencée par instruction ENV (règle hadolint DL3044)
ENV APP_VERSION=$APP_VERSION
ENV PATH=/opt/venv/bin:$PATH
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
LABEL org.opencontainers.image.version=$APP_VERSION

# Utilisateur non-root d'UID fixe : le même que `user: "10001"` dans compose.yml
RUN useradd --no-log-init --uid 10001 --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY app.py .

USER 10001
EXPOSE 8000
# Pas de curl dans l'image slim : Python fait la requête (503 ou refus de connexion → exit 1)
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)"]
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--threads", "4", "--access-logfile", "-", "app:app"]
