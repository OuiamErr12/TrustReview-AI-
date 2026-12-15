"""Gold - couche batch : étoile (§ 6.1), features, règles R1-R3, agrégats et cube.

1. Seuils R1/R2 au percentile 99 de l'historique (recalculés avec --recompute-thresholds ou s'ils n'existent pas).
2. gold.features_reviews : variables de style + drapeaux, pour Amazon/boutique (dataset='scoring') et le jeu étiqueté.
3. Dimensions (recréées) et gold.fact_review (MERGE sur review_id).
4. Agrégats gold.agg_* et gold.cube_reviews, recalculés à partir de fact_review.

Usage : spark-submit /opt/trustreview/jobs/gold_build.py [--recompute-thresholds]
"""
import argparse
import json

from pyspark.sql import functions as F

from common.delta_utils import merge_upsert
from common.features import add_style_features
from common.gold import (MODERATION, PREDICTED, build_fact, category_key, latest_moderation, load_thresholds,
                         rebuild_aggregates, write_table)
from common.rules import apply_rules, compute_thresholds
from common.spark import get_spark, run_sql_file


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--recompute-thresholds", action="store_true")
    a = p.parse_args()
    # Plus de partitions plutôt que plus de mémoire : avec 12 partitions (regroupées en 4 par AQE), les fenêtres
    # de rolling_counts faisaient tomber l'exécuteur de 1 Go (OutOfMemoryError, 2026-12-13).
    spark = get_spark("trustreview-gold-build", cores=3,
                      extra={"spark.sql.shuffle.partitions": "48",
                             "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m"})
    for f in ("10_bronze", "30_silver", "40_gold"):
        run_sql_file(spark, f"/opt/sql/ddl/{f}.sql")

    silver = spark.table("silver.reviews").repartition(48).cache()
    # 1. Seuils (historique Amazon uniquement : le flux simulé ne doit pas déplacer la référence)
    thr = load_thresholds(spark)
    if thr is None or a.recompute_thresholds:
        t = compute_thresholds(silver.where("review_source = 'amazon_history'"))
        rows = [(k, 0.99, v, n) for k, (v, n) in t.items()]
        (spark.createDataFrame(rows, "rule STRING, percentile DOUBLE, value DOUBLE, n_observations BIGINT")
         .withColumn("computed_at", F.current_timestamp())
         .write.format("delta").mode("append").saveAsTable("gold.rule_thresholds"))
        thr = {k: v for k, (v, _) in t.items()}
    print("SEUILS", json.dumps(thr))

    # 2. Drapeaux et features
    flagged = apply_rules(silver, thr).cache()
    flags = flagged.select("review_id", "flag_burst", "flag_user_rate", "flag_rating_dev")
    feats_scoring = add_style_features(flagged).select(
        "review_id", F.lit("scoring").alias("dataset"), "category", "rating", F.lit(None).cast("int").alias("label"),
        "n_chars", "n_words", "n_sentences", "avg_word_len", "lexical_diversity", "upper_ratio", "n_exclam",
        "n_question", "digit_ratio", "first_person_ratio", "is_extreme_rating",
        "product_reviews_10min", "user_reviews_day", "product_avg_rating", "flag_burst", "flag_user_rate",
        "flag_rating_dev", "helpful_vote", "verified_purchase", "review_source")
    feats_labelled = add_style_features(spark.table("silver.labelled_reviews")).select(
        "review_id", F.lit("labelled").alias("dataset"), "category", "rating", "label",
        "n_chars", "n_words", "n_sentences", "avg_word_len", "lexical_diversity", "upper_ratio", "n_exclam",
        "n_question", "digit_ratio", "first_person_ratio", "is_extreme_rating",
        *[F.lit(None).cast(t).alias(c) for c, t in (("product_reviews_10min", "bigint"), ("user_reviews_day", "bigint"),
                                                     ("product_avg_rating", "double"), ("flag_burst", "boolean"),
                                                     ("flag_user_rate", "boolean"), ("flag_rating_dev", "boolean"),
                                                     ("helpful_vote", "int"), ("verified_purchase", "boolean"))],
        F.lit("fake_reviews").alias("review_source"))
    write_table(feats_scoring.unionByName(feats_labelled), "gold.features_reviews",
                "Variables de style et signaux comportementaux ; dataset = scoring ou labelled")

    # 3. Dimensions
    # Calendrier prolongé d'un an après aujourd'hui : les avis du streaming, datés du jour, doivent trouver leur
    # date_key sans attendre la prochaine construction batch (3 faits orphelins constatés le 2026-12-14).
    bounds = silver.agg(F.min("review_date").alias("lo"),
                        F.greatest(F.max("review_date"), F.date_add(F.current_date(), 365)).alias("hi")).first()
    dim_date = (spark.sql(f"SELECT explode(sequence(DATE'{bounds.lo}', DATE'{bounds.hi}', INTERVAL 1 DAY)) AS date")
                .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                        F.year("date").alias("year"), F.month("date").alias("month"),
                        F.weekofyear("date").alias("week"), F.date_format("date", "EEEE").alias("day_of_week")))
    write_table(dim_date, "gold.dim_date", "Dimension calendrier")
    products = spark.table("silver.products")
    write_table(products.select(F.col("product_id").alias("product_key"), F.col("product_id").alias("parent_asin"),
                                "title", "store", "price", "category"), "gold.dim_product", "Dimension produit")
    cats = products.select("category").union(silver.select("category")).distinct().where("category IS NOT NULL")
    write_table(cats.select(category_key(F.col("category")).alias("category_key"), F.col("category").alias("main_category")),
                "gold.dim_category", "Dimension categorie (categorie du jeu Amazon)")
    labels = {1: "1 etoile", 2: "2 etoiles", 3: "3 etoiles", 4: "4 etoiles", 5: "5 etoiles"}
    write_table(spark.createDataFrame([(k, v) for k, v in labels.items()], "rating TINYINT, rating_label STRING"),
                "gold.dim_rating", "Dimension note")
    write_table(spark.createDataFrame([(i * 4 + j + 1, p, m) for i, p in enumerate(PREDICTED) for j, m in enumerate(MODERATION)],
                                      "status_key INT, predicted_status STRING, moderation_status STRING"),
                "gold.dim_status", "Dimension statut predit x statut de moderation")

    # 4. Fait (MERGE)
    fact = build_fact(silver, flags, spark.table("gold.review_predictions"),
                      latest_moderation(spark.table("silver.moderation_decisions")))
    merge_upsert(spark, "gold.fact_review", fact, ["review_id"])

    # 5. Agrégats et cube, toujours recalculés depuis fact_review (même fonction que l'effacement RGPD)
    rebuild_aggregates(spark)

    counts = {t: spark.table(t).count() for t in
              ("silver.reviews", "gold.fact_review", "gold.features_reviews", "gold.dim_date", "gold.dim_product",
               "gold.dim_category", "gold.dim_status", "gold.agg_daily_category", "gold.agg_monthly",
               "gold.agg_product_risk", "gold.cube_reviews")}
    print("COMPTAGES", json.dumps(counts))
    spark.stop()


if __name__ == "__main__":
    main()
