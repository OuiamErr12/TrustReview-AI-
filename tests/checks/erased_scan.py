"""Recherche, par pseudonyme uniquement, de toute ligne d'un utilisateur effacé (ops.erased_users).

Parcourt :
  - toutes les tables de toutes les bases du Metastore : colonne user_pseudo_id, ou _raw (user_id Amazon,
    after.user_ref / before.user_ref Debezium) pseudonymisé avec la même fonction HMAC que Silver ;
  - les 3 topics CDC Kafka (valeur Debezium, du plus ancien au plus récent offset) ;
  - PostgreSQL shop.reviews (user_ref pseudonymisé) ;
  - les fichiers d'avis sous /data (jsonl.gz).
N'affiche que des comptages ; aucun identifiant brut n'est lu hors de la mémoire du job.

Usage : docker compose exec -T spark-master spark-submit /opt/tests/checks/erased_scan.py
"""
import glob
import os
import sys

sys.path.insert(0, "/opt/trustreview")
import psycopg2  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.erased_filter import filter_jsonl_gz  # noqa: E402
from common.ops import erased_pseudo_ids  # noqa: E402
from common.pii import hmac_key, pseudonymise, pseudonymise_py  # noqa: E402
from common.spark import get_spark  # noqa: E402

RAW_PATHS = ["$.user_id", "$.after.user_ref", "$.before.user_ref"]
TOPICS = ["shop.public.reviews", "shop.public.products", "shop.public.moderation_decisions"]


def hits_in(df, col_name, erased):
    return df.where(pseudonymise(F.col(col_name)).isin(erased)).count()


def main():
    erased = sorted(erased_pseudo_ids())
    key = hmac_key()
    print("UTILISATEURS_EFFACES", len(erased), flush=True)
    spark = get_spark("trustreview-erased-scan", cores=3)
    found, total = {}, 0

    for db in [r[0] for r in spark.sql("SHOW DATABASES").collect()]:
        for t in spark.catalog.listTables(db):
            name = f"{db}.{t.name}"
            try:
                df = spark.table(name)
            except Exception as exc:  # table illisible : signalée, pas ignorée en silence
                found[name] = f"illisible ({type(exc).__name__})"
                continue
            if "user_pseudo_id" in df.columns:
                n = df.where(F.col("user_pseudo_id").isin(erased)).count()
            elif "_raw" in df.columns:
                ids = df.select(F.explode(F.array(*[F.get_json_object("_raw", p) for p in RAW_PATHS])).alias("u")) \
                        .where(F.col("u").isNotNull())
                n = hits_in(ids, "u", erased)
            else:
                continue
            found[name] = n
            total += n

    for topic in TOPICS:
        k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
             .option("subscribe", topic).option("startingOffsets", "earliest").option("endingOffsets", "latest")
             .load().select(F.col("value").cast("string").alias("v")))
        ids = k.select(F.explode(F.array(*[F.get_json_object("v", p) for p in RAW_PATHS])).alias("u")) \
               .where(F.col("u").isNotNull())
        n = hits_in(ids, "u", erased)
        found[f"kafka:{topic}"] = n
        total += n

    conn = psycopg2.connect(host="postgres", dbname="shop", user="shop_app", password=os.environ["SHOP_DB_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute("SELECT DISTINCT user_ref FROM reviews")
        n = sum(1 for (u,) in cur.fetchall() if pseudonymise_py(u, key) in set(erased))
    conn.close()
    found["postgres:shop.reviews (user_ref distincts)"] = n
    total += n

    for f in sorted(glob.glob("/data/**/*.jsonl.gz", recursive=True)):
        if "/meta" in f:
            continue
        _, removed = filter_jsonl_gz(f, "/tmp/erased_scan.chk", set(erased), key)
        found[f"fichier:{f}"] = removed
        total += removed
    if os.path.exists("/tmp/erased_scan.chk"):
        os.remove("/tmp/erased_scan.chk")

    for k_, v in found.items():
        print("TROUVE", k_, v, flush=True)
    print("TOTAL", total, flush=True)
    print("RESULTAT", "OK" if total == 0 and not any(isinstance(v, str) for v in found.values()) else "A_VOIR")
    spark.stop()


if __name__ == "__main__":
    main()
