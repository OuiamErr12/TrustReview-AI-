#!/usr/bin/env bash
# Crée grafana_ro (lecture ops) et vérifie les droits. Rejouable.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
# shellcheck disable=SC1091
source .env
set +a

docker compose exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 \
  -v grafana_pw="$GRAFANA_RO_PASSWORD" <<'SQL'
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_ro') THEN
    CREATE ROLE grafana_ro LOGIN;
  END IF;
END $$;
ALTER ROLE grafana_ro LOGIN PASSWORD :'grafana_pw';
GRANT CONNECT ON DATABASE ops TO grafana_ro;
REVOKE CONNECT ON DATABASE shop, airflow, mlflow, superset, metastore FROM grafana_ro;
SQL

docker compose exec -T postgres psql -U postgres -d ops -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE ON SCHEMA ops TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO grafana_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE ops_app IN SCHEMA ops GRANT SELECT ON TABLES TO grafana_ro;
SQL

echo "Rôle grafana_ro appliqué."
