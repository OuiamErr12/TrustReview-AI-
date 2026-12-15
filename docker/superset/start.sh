#!/usr/bin/env bash
# Prépare la base de métadonnées, crée l'administrateur (idempotent) puis lance le serveur web.
set -euo pipefail

superset db upgrade
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" --password "${SUPERSET_ADMIN_PASSWORD}" \
  --firstname Admin --lastname TrustReview --email admin@trustreview.local || true
superset init

exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 --limit-request-line 0 \
  "superset.app:create_app()"
