"""Silver - couche batch : Bronze -> Silver par MERGE, avec les mêmes fonctions que le streaming.

Incrémental : seules les lignes Bronze ingérées après le dernier passage (ops.silver_watermarks) sont traitées.
--full retraite tout Bronze (le MERGE sur review_id garantit des comptages identiques).

Usage : spark-submit /opt/trustreview/jobs/silver_batch.py [--full]
"""
import argparse

from pyspark.sql import functions as F

from common.delta_utils import merge_upsert
from common.ops import ensure_ops_schema, erased_pseudo_ids, ops_conn
from common.reviews import (annotate_reviews, labelled_from_bronze, split_reviews, moderation_from_cdc, products_from_cdc,
                            products_from_meta, standardise_amazon, standardise_shop_cdc)
from common.spark import get_spark, run_sql_file


def get_wm(table):
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS ops.silver_watermarks (
                         source_table TEXT PRIMARY KEY, last_ingested_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)""")
        cur.execute("SELECT last_ingested_at FROM ops.silver_watermarks WHERE source_table=%s", (table,))
        row = cur.fetchone()
        return row[0] if row else None


def set_wm(table, value):
    if value is None:
        return
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO ops.silver_watermarks VALUES (%s,%s,now())
                       ON CONFLICT (source_table) DO UPDATE SET last_ingested_at=EXCLUDED.last_ingested_at, updated_at=now()""",
                    (table, value))


def incremental(spark, table, full):
    df = spark.table(table)
    wm = None if full else get_wm(table)
    if wm is not None:
        df = df.where(F.col("_ingested_at") > F.lit(wm.replace(tzinfo=None)))
    new_wm = df.agg(F.max("_ingested_at")).first()[0]
    return df, new_wm


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--full", action="store_true")
    a = p.parse_args()
    spark = get_spark("trustreview-silver-batch", cores=4, extra={"spark.executor.memory": "2g"})
    run_sql_file(spark, "/opt/sql/ddl/10_bronze.sql")
    run_sql_file(spark, "/opt/sql/ddl/30_silver.sql")
    ensure_ops_schema()
    report = {}

    # 1. Produits : métadonnées Amazon puis mises à jour boutique
    meta, wm_meta = incremental(spark, "bronze.amazon_meta_raw", a.full)
    if wm_meta:
        merge_upsert(spark, "silver.products", products_from_meta(meta), ["product_id"])
    cdc_p, wm_cdc_p = incremental(spark, "bronze.cdc_products", a.full)
    if wm_cdc_p:
        merge_upsert(spark, "silver.products", products_from_cdc(cdc_p, spark.table("silver.products")), ["product_id"],
                     update_condition="s.updated_at >= t.updated_at OR t.updated_at IS NULL")
    products = spark.table("silver.products").cache()

    # 2. Avis : historique Amazon et avis boutique (CDC), mêmes règles
    for src, std_fn in (("bronze.amazon_reviews_raw", standardise_amazon), ("bronze.cdc_reviews", standardise_shop_cdc)):
        bronze, wm = incremental(spark, src, a.full)
        if wm is None:
            continue
        # Calcul coûteux fait une seule fois, réparti sur 16 partitions, puis matérialisé
        # Liste de blocage du droit à l'effacement (ops.erased_users), relue à chaque source
        annotated = annotate_reviews(std_fn(bronze.repartition(16)), products,
                                     erased_pseudo_ids()).localCheckpoint(eager=True)
        valid, quarantine = split_reviews(annotated)
        valid = valid.localCheckpoint(eager=True)
        quarantine = quarantine.localCheckpoint(eager=True)
        merge_upsert(spark, "silver.reviews", valid, ["review_id"])
        merge_upsert(spark, "silver.quarantine", quarantine, ["quarantine_id"])
        report[src] = {"bronze_in": bronze.count(), "valid": valid.count(), "quarantined": quarantine.count()}
        set_wm(src, wm)

    # 3. Jeu étiqueté (petit : toujours retraité en entier)
    labelled, lq = labelled_from_bronze(spark.table("bronze.fake_reviews_raw"))
    merge_upsert(spark, "silver.labelled_reviews", labelled, ["review_id"])
    merge_upsert(spark, "silver.quarantine", lq, ["quarantine_id"])

    # 4. Décisions de modération
    mod, wm_mod = incremental(spark, "bronze.cdc_moderation", a.full)
    if wm_mod:
        merge_upsert(spark, "silver.moderation_decisions", moderation_from_cdc(mod), ["decision_id"])

    set_wm("bronze.amazon_meta_raw", wm_meta)
    set_wm("bronze.cdc_products", wm_cdc_p)
    set_wm("bronze.cdc_moderation", wm_mod)
    counts = {t: spark.table(t).count() for t in
              ("silver.reviews", "silver.quarantine", "silver.products", "silver.labelled_reviews", "silver.moderation_decisions")}
    print("RAPPORT", report)
    print("COMPTAGES", counts)
    spark.stop()


if __name__ == "__main__":
    main()
