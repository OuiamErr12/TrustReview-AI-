"""Création de la session Spark commune (Delta + Hive Metastore viennent de spark-defaults.conf)."""
import os
import uuid

from pyspark.sql import SparkSession


def get_spark(app_name: str, cores: int | None = None, extra: dict | None = None) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if cores:
        builder = builder.config("spark.cores.max", str(cores))
    for k, v in (extra or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def new_run_id(prefix: str) -> str:
    """Identifiant d'exécution : celui d'Airflow s'il est fourni, sinon un identifiant manuel."""
    return os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or f"{prefix}__manual__{uuid.uuid4().hex[:12]}"


def run_sql_file(spark: SparkSession, path: str) -> None:
    """Exécute un fichier SQL de plusieurs instructions séparées par ';' (commentaires -- ignorés)."""
    text = "\n".join(l for l in open(path, encoding="utf-8").read().splitlines() if not l.strip().startswith("--"))
    for stmt in [s.strip() for s in text.split(";") if s.strip()]:
        spark.sql(stmt)
