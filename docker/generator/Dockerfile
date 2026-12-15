# Générateur d'avis (profil tools), lancé à la demande : docker compose run --rm generator
FROM python:3.10-slim
RUN pip install --no-cache-dir "psycopg2-binary>=2.9,<3" && useradd -u 50000 -g 0 -m trust
USER 50000
WORKDIR /app
ENTRYPOINT ["python", "/app/generator.py"]
