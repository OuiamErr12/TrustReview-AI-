#!/usr/bin/env bash
# Télécharge les JAR ajoutés à Spark 3.5 : Delta Lake, connecteur Kafka, pilote PostgreSQL.
# Utilisé par l'image Spark et par l'image Airflow, pour avoir exactement les mêmes versions.
set -euo pipefail

JARS_DIR="${1:?usage: install-spark-jars.sh <dossier_jars>}"
MAVEN="https://repo1.maven.org/maven2"

SPARK_VERSION="3.5.3"
DELTA_VERSION="3.2.1"
KAFKA_CLIENTS_VERSION="3.4.1"
POSTGRES_JDBC_VERSION="42.7.4"

JARS=(
  "io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar"
  "io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"
  "org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar"
  "org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar"
  "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
  "org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"
)

for jar in "${JARS[@]}"; do
  echo "Téléchargement de ${jar##*/}"
  curl -fsSL --retry 3 -o "${JARS_DIR}/${jar##*/}" "${MAVEN}/${jar}"
done
