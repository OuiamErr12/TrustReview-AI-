"""Session Spark locale pour les tests (sans cluster ni Metastore)."""
import os
import sys

import pytest

sys.path.insert(0, "/opt/trustreview")
os.environ.setdefault("PSEUDONYMISATION_HMAC_KEY", "cle-de-test")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.catalogImplementation", "in-memory")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()
