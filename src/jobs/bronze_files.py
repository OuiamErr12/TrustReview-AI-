"""Bronze - ingestion des fichiers (Amazon 2023, Fake Reviews Dataset), en ajout seul.

Pour chaque fichier : empreinte SHA-256 ; s'il figure déjà dans ops.ingested_files, il est ignoré
(un second chargement n'ajoute rien). Sinon chaque ligne est écrite telle quelle dans _raw, avec
les colonnes techniques ; une ligne illisible est aussi écrite, avec _parse_error renseigné.

Usage : spark-submit /opt/trustreview/jobs/bronze_files.py --root /data/landing [--run-id ID]
"""
import argparse
import csv
import glob
import gzip
import hashlib
import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common.ops import ensure_ops_schema, is_ingested, register_file
from common.spark import get_spark, new_run_id, run_sql_file

csv.field_size_limit(sys.maxsize)

DATASETS = [
    # (motif de fichiers sous --root, table cible, source, format)
    ("amazon/reviews/*.jsonl.gz", "bronze.amazon_reviews_raw", "amazon_2023", "jsonl"),
    ("amazon/meta/*.jsonl.gz", "bronze.amazon_meta_raw", "amazon_2023", "jsonl"),
    ("fake_reviews/*.csv", "bronze.fake_reviews_raw", "fake_reviews_osf", "csv"),
]
FAKE_SCHEMA = StructType([StructField(c, StringType()) for c in
                          ("category", "rating", "label", "text_", "_corrupt_record")])


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def count_records(path: str, fmt: str) -> int:
    """Comptage indépendant de Spark, pour vérifier fichier = Bronze."""
    if fmt == "jsonl":
        opener = gzip.open if path.endswith(".gz") else open
        with opener(path, "rb") as f:
            return sum(1 for _ in f)
    with open(path, encoding="utf-8", newline="") as f:
        return sum(1 for _ in csv.DictReader(f))


def read_file(spark, path: str, fmt: str):
    if fmt == "jsonl":
        df = spark.read.text(path).withColumnRenamed("value", "_raw")
        # from_json renvoie NULL si la ligne n'est pas un objet JSON valide
        parsed = F.from_json("_raw", "MAP<STRING,STRING>")
        return df.withColumn("_parse_error", F.when(parsed.isNull(), F.lit("invalid_json")))
    df = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
          .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
          .schema(FAKE_SCHEMA).csv(path))
    return df.select(
        F.coalesce("_corrupt_record", F.to_json(F.struct("category", "rating", "label", "text_"))).alias("_raw"),
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_csv")).alias("_parse_error"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", default="/data/landing")
    p.add_argument("--run-id", default=None)
    p.add_argument("--database", default="bronze",
                   help="base cible (bronze par défaut) ; une autre base sert à tester seed sans toucher Bronze")
    a = p.parse_args()
    run_id = a.run_id or new_run_id("bronze_files")

    spark = get_spark("trustreview-bronze-files", cores=3)
    run_sql_file(spark, "/opt/sql/ddl/10_bronze.sql")
    ensure_ops_schema()
    if a.database != "bronze":
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {a.database}")
        for _, t, _, _ in DATASETS:
            target = t.replace("bronze.", f"{a.database}.")
            if not spark.catalog.tableExists(target):
                (spark.table(t).limit(0).write.format("delta").partitionBy("_ingest_date").saveAsTable(target))

    summary = []
    for pattern, table, source, fmt in DATASETS:
        table = table.replace("bronze.", f"{a.database}.")
        for path in sorted(glob.glob(os.path.join(a.root, pattern))):
            sha = sha256_file(path)
            if is_ingested(path, sha, table):
                print(f"IGNORE (déjà chargé) {path}")
                summary.append((path, table, "skipped", None, None))
                continue
            # Reprise après incident : le fichier peut être en Bronze sans être au registre
            already = spark.table(table).where(F.col("_source_file") == path).count()
            records = count_records(path, fmt)
            if already == 0:
                df = (read_file(spark, path, fmt)
                      .withColumn("_source", F.lit(source))
                      .withColumn("_source_file", F.lit(path))
                      .withColumn("_ingested_at", F.current_timestamp())
                      .withColumn("_run_id", F.lit(run_id))
                      .withColumn("_ingest_date", F.current_date()))
                df.write.format("delta").mode("append").saveAsTable(table)
            loaded = spark.table(table).where(F.col("_source_file") == path).count()
            register_file(path, sha, table, os.path.getsize(path), records, loaded, run_id)
            status = "ok" if loaded == records else "MISMATCH"
            print(f"{status} {path} -> {table} : fichier={records} bronze={loaded}")
            summary.append((path, table, status, records, loaded))

    print("RESUME", run_id)
    for row in summary:
        print("  ", row)
    spark.stop()
    if any(s[2] == "MISMATCH" for s in summary):
        sys.exit(1)


if __name__ == "__main__":
    main()
