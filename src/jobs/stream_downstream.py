"""Couche vitesse après Bronze : mêmes fonctions que le batch (src/common), appelées dans foreachBatch.

reviews    : Silver (conform_reviews + MERGE), règles R1-R3 sur le contexte récent, scoring (modèle
             champion du registry, ou modèle factice tant qu'aucun n'existe), MERGE dans
             gold.review_predictions et gold.fact_review, suspects vers shop.moderation_queue (flux F5).
products   : MERGE dans silver.products.
moderation : MERGE dans silver.moderation_decisions (le statut Gold est mis à jour au run batch suivant).
"""
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from common.delta_utils import merge_upsert
from common.gold import build_fact, latest_moderation, load_thresholds, merge_predictions
from common.ops import erased_pseudo_ids
from common.reviews import annotate_reviews, moderation_from_cdc, products_from_cdc, split_reviews, standardise_shop_cdc
from common.rules import apply_rules_incremental
from common.spark import run_sql_file
from ml.score import ModelHolder, score

QUEUE_SQL = """INSERT INTO moderation_queue (review_id, shop_review_id, product_id, p_suspect, reasons, model_version)
               VALUES %s ON CONFLICT (review_id) DO NOTHING"""


def publish_queue(rows):
    if not rows:
        return
    conn = psycopg2.connect(host="postgres", dbname="shop", user="shop_app", password=os.environ["SHOP_DB_PASSWORD"])
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, QUEUE_SQL, rows)
    finally:
        conn.close()


def reasons_col():
    return F.concat_ws(",", F.when(F.col("is_suspect_ml"), F.lit("ml_score")), F.when(F.col("flag_burst"), F.lit("R1_burst")),
                       F.when(F.col("flag_user_rate"), F.lit("R2_user_rate")), F.when(F.col("flag_rating_dev"), F.lit("R3_rating_dev")))


def make_downstream(spark):
    for f in ("30_silver", "40_gold"):
        run_sql_file(spark, f"/opt/sql/ddl/{f}.sql")
    holder = ModelHolder(spark, check_every_s=int(os.environ.get("MODEL_CHECK_SECONDS", "600")))
    state = {"thr": None, "thr_at": 0.0}

    def thresholds():
        if state["thr"] is None or time.time() - state["thr_at"] > 600:
            state["thr"], state["thr_at"] = load_thresholds(spark), time.time()
        return state["thr"]

    def reviews(bronze, batch_id):
        cached = []
        try:
            products = spark.table("silver.products")
            # Mêmes fonctions que silver_batch.py ; l'annotation (UDF pandas) est calculée une seule fois par micro-lot.
            # La liste de blocage est relue à chaque lot pour appliquer les effacements sans redémarrer le flux.
            annotated = annotate_reviews(
                standardise_shop_cdc(bronze), products, erased_pseudo_ids()
            ).localCheckpoint(eager=True)
            cached.append(annotated)
            valid, quarantine = split_reviews(annotated)
            valid = valid.localCheckpoint(eager=True)
            cached.append(valid)
            quarantine = quarantine.localCheckpoint(eager=True)
            cached.append(quarantine)
            n_valid, n_quar = valid.count(), quarantine.count()
            if n_valid:
                merge_upsert(spark, "silver.reviews", valid, ["review_id"])
            if n_quar:
                merge_upsert(spark, "silver.quarantine", quarantine, ["quarantine_id"])
            if n_valid == 0:
                return {"n_predictions": 0, "n_suspect": 0, "n_quarantined": n_quar}

            thr = thresholds()
            if thr:
                keys = valid.select("product_id", "user_pseudo_id").distinct()
                ctx = (spark.table("silver.reviews")
                       .where(F.col("review_ts") >= F.expr("current_timestamp() - INTERVAL 1 DAY"))
                       .join(keys.select("product_id").distinct(), "product_id", "left_semi"))
                flags = apply_rules_incremental(valid, ctx, thr)
            else:
                flags = valid.select("review_id", *[F.lit(None).cast("boolean").alias(c)
                                                    for c in ("flag_burst", "flag_user_rate", "flag_rating_dev")])

            model = holder.get()
            preds = (score(valid.select("review_id", "text_clean", "rating", "category"), model)
                     .select("review_id", "p_suspect", "is_suspect_ml",
                             F.lit(float(model.threshold)).alias("threshold"),
                             "model_version", F.lit("stream").alias("scored_by"),
                             F.current_timestamp().alias("scored_at"))
                     .persist())
            cached.append(preds)
            merge_predictions(spark, preds)
            mod = latest_moderation(
                spark.table("silver.moderation_decisions")
                .join(valid.select("review_id"), "review_id", "left_semi")
            )
            fact = build_fact(
                valid, flags,
                spark.table("gold.review_predictions")
                .join(valid.select("review_id"), "review_id", "left_semi"),
                mod,
            )
            merge_upsert(spark, "gold.fact_review", fact, ["review_id"])
            written_at = time.time()

            suspects = (fact.where("is_suspect")
                        .join(valid.select("review_id", "shop_review_id"), "review_id")
                        .select("review_id", "shop_review_id", F.col("product_key"), "p_suspect",
                                reasons_col().alias("reasons"), "model_version").collect())
            publish_queue([tuple(r) for r in suspects])

            # Latence de bout en bout : écriture Gold - horodatage Kafka de l'événement.
            kts = [r[0] for r in bronze.select(F.col("_kafka_timestamp").cast("double")).collect() if r[0]]
            lat = sorted(int((written_at - t) * 1000) for t in kts)
            percentile = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))] if lat else None
            n_susp = preds.where("is_suspect_ml").count()
            return {"n_predictions": n_valid, "n_suspect": n_susp,
                    "p50": percentile(0.5), "p95": percentile(0.95)}
        finally:
            for frame in reversed(cached):
                frame.unpersist()

    def products(bronze, batch_id):
        upd = products_from_cdc(bronze, spark.table("silver.products"))
        merge_upsert(spark, "silver.products", upd, ["product_id"],
                     update_condition="s.updated_at >= t.updated_at OR t.updated_at IS NULL")
        return {}

    def moderation(bronze, batch_id):
        merge_upsert(spark, "silver.moderation_decisions", moderation_from_cdc(bronze), ["decision_id"])
        return {}

    return {"reviews": reviews, "products": products, "moderation": moderation}
