# Serveur MLflow 2.x : tracking et Model Registry dans PostgreSQL, artefacts sur le volume /mlflow.
FROM python:3.10-slim

RUN pip install --no-cache-dir "mlflow==2.22.5" "psycopg2-binary==2.9.13" \
 && useradd -u 50000 -g 0 -m trust \
 && mkdir -p /mlflow/artifacts && chown -R 50000:0 /mlflow

USER 50000
EXPOSE 5000
# Les identifiants PostgreSQL arrivent par l'environnement (voir docker-compose.yml)
CMD mlflow server \
      --host 0.0.0.0 --port 5000 --workers 2 \
      --backend-store-uri "postgresql://mlflow:${MLFLOW_DB_PASSWORD}@postgres:5432/mlflow" \
      --artifacts-destination /mlflow/artifacts \
      --serve-artifacts
