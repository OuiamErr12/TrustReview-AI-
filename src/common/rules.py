"""Signaux comportementaux R1-R3 (§ 5.9) : règles explicites, non apprises. Même code en batch et en streaming.

R1 flag_burst      : nombre d'avis du produit sur les 10 dernières minutes (fenêtre glissante) > seuil_burst
R2 flag_user_rate  : nombre d'avis du même utilisateur pseudonymisé le même jour > seuil_user
R3 flag_rating_dev : note 1 ou 5, écart > 2 points à la note moyenne du produit, ET dans une rafale (R1)

Seuils = percentile 99 mesuré sur l'historique (gold.rule_thresholds). Simplification assumée : le
percentile de R1 est global (tous produits) et non par produit, car la plupart des produits ont peu d'avis.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

BURST_WINDOW_S = 600


def rolling_counts(df: DataFrame) -> DataFrame:
    ts = F.col("review_ts").cast("long")
    w_burst = Window.partitionBy("product_id").orderBy(ts).rangeBetween(-BURST_WINDOW_S, 0)
    w_user = Window.partitionBy("user_pseudo_id", "review_date")
    w_prod = Window.partitionBy("product_id")
    return (df.withColumn("product_reviews_10min", F.count(F.lit(1)).over(w_burst))
              .withColumn("user_reviews_day", F.count(F.lit(1)).over(w_user))
              .withColumn("product_avg_rating", F.avg("rating").over(w_prod)))


def compute_thresholds(silver_reviews: DataFrame, percentile: float = 0.99) -> dict:
    c = rolling_counts(silver_reviews.select("product_id", "user_pseudo_id", "review_date", "review_ts", "rating"))
    burst = c.agg(F.percentile_approx("product_reviews_10min", percentile, 10000).alias("p"), F.count("*").alias("n")).first()
    users = (c.select("user_pseudo_id", "review_date", "user_reviews_day").distinct()
              .agg(F.percentile_approx("user_reviews_day", percentile, 10000).alias("p"), F.count("*").alias("n")).first())
    return {"burst_10min": (float(burst.p), int(burst.n)), "user_per_day": (float(users.p), int(users.n))}


def apply_rules(df: DataFrame, thresholds: dict) -> DataFrame:
    """df : avis Silver (au moins product_id, user_pseudo_id, review_date, review_ts, rating). Ajoute les drapeaux."""
    tb, tu = thresholds["burst_10min"], thresholds["user_per_day"]
    out = rolling_counts(df)
    return (out.withColumn("flag_burst", F.col("product_reviews_10min") > F.lit(tb))
               .withColumn("flag_user_rate", F.col("user_reviews_day") > F.lit(tu))
               .withColumn("flag_rating_dev", F.col("rating").isin(1, 5)
                           & (F.abs(F.col("rating") - F.col("product_avg_rating")) > 2) & F.col("flag_burst")))


def apply_rules_incremental(candidates: DataFrame, context: DataFrame, thresholds: dict) -> DataFrame:
    """Streaming : calcule les drapeaux des avis du micro-lot en tenant compte des avis Silver récents du même
    produit / utilisateur (context), puis ne garde que les avis du micro-lot."""
    cols = ["review_id", "product_id", "user_pseudo_id", "review_date", "review_ts", "rating"]
    ids = candidates.select("review_id").withColumn("_cand", F.lit(True))
    both = context.select(*cols).unionByName(candidates.select(*cols)).dropDuplicates(["review_id"])
    flagged = apply_rules(both, thresholds).join(ids, "review_id", "inner")
    return flagged.select("review_id", "product_reviews_10min", "user_reviews_day", "product_avg_rating",
                          "flag_burst", "flag_user_rate", "flag_rating_dev")
