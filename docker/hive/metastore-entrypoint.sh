#!/usr/bin/env bash
# Démarre le Hive Metastore : crée le schéma dans PostgreSQL au premier lancement seulement.
set -euo pipefail

: "${HIVE_DB_PASSWORD:?HIVE_DB_PASSWORD manquant (voir .env)}"
JDBC_URL="jdbc:postgresql://postgres:5432/metastore"

export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Xmx384m -Djavax.jdo.option.ConnectionPassword=${HIVE_DB_PASSWORD}"

if /opt/hive/bin/schematool -dbType postgres -url "$JDBC_URL" -userName hive -passWord "$HIVE_DB_PASSWORD" -info >/dev/null 2>&1; then
  echo "Schéma du Metastore déjà présent."
else
  echo "Initialisation du schéma du Metastore..."
  /opt/hive/bin/schematool -dbType postgres -url "$JDBC_URL" -userName hive -passWord "$HIVE_DB_PASSWORD" -initSchema
fi

exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service metastore
