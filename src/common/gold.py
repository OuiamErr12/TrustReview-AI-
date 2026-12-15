"""Construction des lignes de gold.fact_review : même fonction pour le batch et le streaming (§ 3.5)."""
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.delta_utils import merge_upsert

PREDICTED = ["legitimate", "suspect"]
MODERATION = ["not_reviewed", "pending", "fraud_confirmed", "review_restored"]

# Priorité du § 3.5 : version de modèle supérieure, ou égale avec un résultat batch
PREDICTION_PRIORITY = ("s.model_version > t.model_version OR t.model_version IS NULL "
                       "OR (s.model_version = t.model_version AND (s.scored_by = 'batch' OR t.scored_by = 'stream'))")


def date_key(col: Column) -> Column:
    return F.date_format(col, "yyyyMMdd").cast("int")


def category_key(col: Column) -> Column:
    return F.pmod(F.crc32(F.coalesce(col, F.lit("unknown"))), F.lit(2147483647)).cast("int")


def status_key(pred: Column, mod: Column) -> Column:
    p = F.when(pred == "suspect", 1).otherwise(0)
    m = (F.when(mod == "pending", 1).when(mod == "fraud_confirmed", 2).when(mod == "review_restored", 3).otherwise(0))
    return (p * 4 + m + 1).cast("int")


def latest_moderation(decisions: DataFrame) -> DataFrame:
    w = Window.partitionBy("review_id").orderBy(F.col("decided_at").desc(), F.col("decision_id").desc())
    return (decisions.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("review_id", F.col("decision").alias("moderation_status")))


def build_fact(silver: DataFrame, flags: DataFrame, predictions: DataFrame, moderation: DataFrame) -> DataFrame:
    df = (silver.join(flags, "review_id", "left")
          .join(predictions.select("review_id", "p_suspect", "is_suspect_ml", "model_version", "scored_by"), "review_id", "left")
          .join(moderation, "review_id", "left"))
    is_suspect = (F.coalesce("is_suspect_ml", F.lit(False)) | F.coalesce("flag_burst", F.lit(False))
                  | F.coalesce("flag_user_rate", F.lit(False)) | F.coalesce("flag_rating_dev", F.lit(False)))
    df = (df.withColumn("is_suspect", is_suspect)
            .withColumn("predicted_status", F.when(F.col("is_suspect"), "suspect").otherwise("legitimate"))
            .withColumn("moderation_status", F.coalesce("moderation_status", F.lit("not_reviewed"))))
    return df.select(
        "review_id", date_key(F.col("review_date")).alias("date_key"), F.col("product_id").alias("product_key"),
        category_key(F.col("category")).alias("category_key"), "rating",
        status_key(F.col("predicted_status"), F.col("moderation_status")).alias("status_key"),
        "user_pseudo_id", "p_suspect", "is_suspect_ml",
        F.coalesce("flag_burst", F.lit(False)).alias("flag_burst"),
        F.coalesce("flag_user_rate", F.lit(False)).alias("flag_user_rate"),
        F.coalesce("flag_rating_dev", F.lit(False)).alias("flag_rating_dev"),
        "is_suspect", "predicted_status", "moderation_status", "source_system", "review_source",
        F.col("model_version").cast("int").alias("model_version"), "scored_by", "review_ts", "_lineage",
        F.current_timestamp().alias("_gold_at"))


def merge_predictions(spark: SparkSession, preds: DataFrame) -> None:
    merge_upsert(spark, "gold.review_predictions", preds, ["review_id"], update_condition=PREDICTION_PRIORITY)


def load_thresholds(spark: SparkSession) -> dict | None:
    rows = spark.table("gold.rule_thresholds").collect()
    if not rows:
        return None
    latest = {}
    for r in sorted(rows, key=lambda r: r.computed_at):
        latest[r.rule] = r.value
    return {"burst_10min": latest["burst_10min"], "user_per_day": latest["user_per_day"]}


def write_table(df: DataFrame, name: str, comment: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    df.sparkSession.sql(f"COMMENT ON TABLE {name} IS '{comment}'")


def rebuild_aggregates(spark: SparkSession) -> None:
    """Agrégats gold.agg_* et cube gold.cube_reviews, toujours recalculés depuis gold.fact_review
    (jamais additionnés entre couches). Appelée par gold_build.py et par erase_user.py."""
    f = spark.table("gold.fact_review").join(spark.table("gold.dim_date"), "date_key").join(
        spark.table("gold.dim_category"), "category_key")
    susp = F.col("is_suspect").cast("int")
    write_table(f.groupBy(F.col("date").alias("review_date"), "main_category", "review_source").agg(
        F.count("*").alias("n_reviews"), F.sum(susp).alias("n_suspect"), (F.count("*") - F.sum(susp)).alias("n_legit"),
        F.sum(F.coalesce(F.col("is_suspect_ml"), F.lit(False)).cast("int")).alias("n_suspect_ml"),
        F.sum(F.col("flag_burst").cast("int")).alias("n_flag_burst"),
        F.sum(F.col("flag_user_rate").cast("int")).alias("n_flag_user_rate"),
        F.sum(F.col("flag_rating_dev").cast("int")).alias("n_flag_rating_dev"),
        F.sum((F.col("moderation_status") == "fraud_confirmed").cast("int")).alias("n_fraud_confirmed"),
        F.sum((F.col("moderation_status").isin("fraud_confirmed", "review_restored")).cast("int")).alias("n_reviewed")),
        "gold.agg_daily_category", "Agregat jour x categorie x source")
    write_table(f.groupBy("year", "month", "main_category").agg(
        F.count("*").alias("n_reviews"), F.sum(susp).alias("n_suspect"),
        F.round(F.avg(susp), 4).alias("suspect_rate")), "gold.agg_monthly", "Agregat mensuel par categorie")
    risk = (f.join(spark.table("gold.dim_product").select("product_key", "title"), "product_key", "left")
            .groupBy("product_key", "title", "main_category").agg(
                F.count("*").alias("n_reviews"), F.sum(susp).alias("n_suspect"),
                F.round(F.avg(susp), 4).alias("suspect_rate"), F.round(F.avg("p_suspect"), 4).alias("avg_p_suspect")))
    write_table(risk, "gold.agg_product_risk", "Risque par produit (filtrer n_reviews >= 30 pour le classement)")
    spark.sql(open("/opt/sql/cube/01_cube_reviews.sql", encoding="utf-8").read().rstrip().rstrip(";"))

