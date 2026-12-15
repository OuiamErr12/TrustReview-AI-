"""Vérifie que l'image Spark embarque les bibliothèques et la configuration attendues."""
import importlib.metadata as md
from pathlib import Path

CONF = Path("/opt/spark/conf/spark-defaults.conf").read_text()


def test_delta_extension_configured():
    assert "io.delta.sql.DeltaSparkSessionExtension" in CONF
    assert "thrift://hive-metastore:9083" in CONF


def test_python_libraries_versions():
    assert md.version("delta-spark").startswith("3.2.")
    assert md.version("great_expectations").startswith("1.")
    assert md.version("mlflow").startswith("2.")


def test_extra_jars_present():
    jars = {p.name for p in Path("/opt/spark/jars").glob("*.jar")}
    for prefix in ("delta-spark_2.12-3.2", "spark-sql-kafka-0-10_2.12-3.5", "postgresql-42"):
        assert any(j.startswith(prefix) for j in jars), prefix
