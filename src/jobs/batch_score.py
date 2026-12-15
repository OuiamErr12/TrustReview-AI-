"""Scoring batch (§ 7.2 batch_score) : modèle champion du registry -> gold.review_predictions (MERGE prioritaire).

Rescoring complet si le champion a changé depuis le dernier passage, sinon seuls les avis sans prédiction
de cette version. Le fait gold.fact_review est ensuite mis à jour pour les avis scorés.

Usage : spark-submit /opt/trustreview/jobs/batch_score.py [--full]
"""
import argparse
import json

from pyspark.sql import functions as F

from common.delta_utils import merge_upsert
from common.gold import build_fact, latest_moderation, load_thresholds, merge_predictions
from common.rules import apply_rules
from common.spark import get_spark, run_sql_file
from ml.score import load_champion, score


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true")
    a = ap.parse_args()
    spark = get_spark("trustreview-batch-score", cores=3, extra={"spark.executor.memory": "2g"})
    for f in ("30_silver", "40_gold"):
        run_sql_file(spark, f"/opt/sql/ddl/{f}.sql")
    model, version = load_champion()
    if version == 0:
        raise SystemExit("Aucun modèle champion dans le registry : lancer l'entraînement d'abord.")
    silver = spark.table("silver.reviews")
    preds = spark.table("gold.review_predictions")
    done = preds.where((F.col("model_version") == version) & (F.col("scored_by") == "batch")).select("review_id")
    todo = silver if a.full else silver.join(done, "review_id", "left_anti")
    todo = todo.select("review_id", "text_clean", "rating", "category").repartition(24)
    n = todo.count()
    print(f"Modèle champion v{version}, seuil {model.threshold} : {n} avis à scorer", flush=True)
    if n:
        out = (score(todo, model)
               .select("review_id", "p_suspect", "is_suspect_ml", F.lit(float(model.threshold)).alias("threshold"),
                       "model_version", F.lit("batch").alias("scored_by"), F.current_timestamp().alias("scored_at")))
        merge_predictions(spark, out)

    # Mise à jour du fait (même fonction que le streaming), avec les drapeaux recalculés sur tout Silver
    thr = load_thresholds(spark)
    flags = apply_rules(silver, thr).select("review_id", "flag_burst", "flag_user_rate", "flag_rating_dev")
    fact = build_fact(silver, flags, spark.table("gold.review_predictions"),
                      latest_moderation(spark.table("silver.moderation_decisions")))
    merge_upsert(spark, "gold.fact_review", fact, ["review_id"])
    summary = (spark.table("gold.review_predictions").groupBy("model_version", "scored_by")
               .agg(F.count("*").alias("n"), F.sum(F.col("is_suspect_ml").cast("int")).alias("n_suspect_ml"),
                    F.round(F.avg("p_suspect"), 4).alias("avg_p")).collect())
    print("PREDICTIONS", json.dumps([r.asDict() for r in summary]))
    spark.stop()


if __name__ == "__main__":
    main()
