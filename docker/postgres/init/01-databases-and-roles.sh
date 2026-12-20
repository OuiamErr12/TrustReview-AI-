#!/usr/bin/env bash
# Exécuté une seule fois, à la création du volume pg_data.
# Crée les six bases, un propriétaire par base, et les rôles debezium et moderator.
# Les mots de passe viennent des variables d'environnement (fichier .env).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v shop_pw="$SHOP_DB_PASSWORD" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v mlflow_pw="$MLFLOW_DB_PASSWORD" \
  -v superset_pw="$SUPERSET_DB_PASSWORD" \
  -v hive_pw="$HIVE_DB_PASSWORD" \
  -v ops_pw="$OPS_DB_PASSWORD" \
  -v debezium_pw="$DEBEZIUM_DB_PASSWORD" \
  -v moderator_pw="$MODERATOR_DB_PASSWORD" \
  -v grafana_pw="${GRAFANA_RO_PASSWORD:-change-me}" <<'SQL'
-- Propriétaires des bases
CREATE ROLE shop_app LOGIN PASSWORD :'shop_pw';
CREATE ROLE airflow  LOGIN PASSWORD :'airflow_pw';
CREATE ROLE mlflow   LOGIN PASSWORD :'mlflow_pw';
CREATE ROLE superset LOGIN PASSWORD :'superset_pw';
CREATE ROLE hive     LOGIN PASSWORD :'hive_pw';
CREATE ROLE ops_app  LOGIN PASSWORD :'ops_pw';

-- Rôles métier (§ 9.3) : les droits sur les tables sont donnés quand les tables existent (phases 2-3)
CREATE ROLE debezium  LOGIN REPLICATION PASSWORD :'debezium_pw';
CREATE ROLE moderator LOGIN PASSWORD :'moderator_pw';
CREATE ROLE grafana_ro LOGIN PASSWORD :'grafana_pw';

CREATE DATABASE shop      OWNER shop_app;
CREATE DATABASE airflow   OWNER airflow;
CREATE DATABASE mlflow    OWNER mlflow;
CREATE DATABASE superset  OWNER superset;
CREATE DATABASE metastore OWNER hive;
CREATE DATABASE ops       OWNER ops_app;

-- Personne d'autre que le propriétaire ne se connecte par défaut
REVOKE CONNECT ON DATABASE shop, airflow, mlflow, superset, metastore, ops FROM PUBLIC;
GRANT CONNECT ON DATABASE shop TO debezium, moderator;
GRANT CONNECT ON DATABASE ops  TO superset, grafana_ro;
SQL

# PostgreSQL 15+ : le schéma public n'est plus modifiable par tous ; on le confie au propriétaire de chaque base.
for pair in shop:shop_app airflow:airflow mlflow:mlflow superset:superset metastore:hive ops:ops_app; do
  db="${pair%%:*}"; owner="${pair##*:}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" \
    -c "ALTER SCHEMA public OWNER TO ${owner};"
done

echo "Bases et rôles TrustReview créés."
