"""Test de fumée du Lakehouse : Delta Lake + Hive Metastore partagé entre conteneurs.

Usage (lancé par `make smoke`) :
  spark-submit smoke_delta_hms.py write   # dans un conteneur : crée bronze.smoke_test
  spark-submit smoke_delta_hms.py read    # dans un autre conteneur : relit la table via le Metastore
"""
import os
import shutil
import sys

from pyspark.sql import SparkSession

EXPECTED_ROWS = 5
TABLE_DIR = "/lakehouse/bronze/smoke_test"

mode = sys.argv[1]
spark = SparkSession.builder.appName(f"trustreview-smoke-{mode}").config("spark.cores.max", "1").getOrCreate()

if mode == "write":
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze LOCATION 'file:///lakehouse/bronze'")
    spark.sql("DROP TABLE IF EXISTS bronze.smoke_test")
    # Un essai précédent interrompu peut laisser un dossier Delta sans entrée dans le Metastore :
    # on le supprime pour que le test soit rejouable (le volume /lakehouse est monté dans ce conteneur).
    if os.path.exists(TABLE_DIR):
        shutil.rmtree(TABLE_DIR)
        print(f"Dossier résiduel supprimé : {TABLE_DIR}")
    (spark.range(EXPECTED_ROWS)
          .selectExpr("id", "concat('avis_', id) AS label", "current_timestamp() AS _ingested_at")
          .write.format("delta").saveAsTable("bronze.smoke_test"))
    print("ECRITURE OK : bronze.smoke_test créée")

elif mode == "read":
    df = spark.table("bronze.smoke_test")
    n = df.count()
    df.show(truncate=False)
    detail = spark.sql("DESCRIBE DETAIL bronze.smoke_test").select("format", "location", "numFiles").collect()[0]
    print(f"format={detail.format} location={detail.location} numFiles={detail.numFiles}")
    spark.sql("DESCRIBE HISTORY bronze.smoke_test").select("version", "operation").show()
    if n != EXPECTED_ROWS or detail.format != "delta":
        print(f"LECTURE KO : {n} lignes, format {detail.format}")
        sys.exit(1)
    print(f"LECTURE OK : {n} lignes relues depuis un autre conteneur")

spark.stop()
