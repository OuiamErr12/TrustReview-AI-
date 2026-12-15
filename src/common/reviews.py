"""Transformations Bronze -> Silver, écrites une seule fois et appelées par le batch ET par foreachBatch.

Chaque source est d'abord ramenée à un format standard (standardise_*), puis `conform_reviews`
applique les mêmes règles à tous les avis : typage, valeurs manquantes, cohérence, normalisation,
masquage, pseudonymisation, identifiant, et séparation valides / quarantaine.
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common.ids import amazon_native_id_col, review_id_col, text_hash_col
from common.pii import pseudonymise
from common.text import clean_text_col, lower_col

CATEGORY_FROM_FILE = r"/(?:meta_)?([A-Za-z_]+?)(?:_malformed)?\.jsonl(?:\.gz)?$"
MIN_TS = "1995-01-01"

AMAZON_REVIEW_SCHEMA = ("STRUCT<rating: DOUBLE, title: STRING, text: STRING, asin: STRING, parent_asin: STRING, "
                        "user_id: STRING, timestamp: BIGINT, helpful_vote: INT, verified_purchase: BOOLEAN>")
AMAZON_META_SCHEMA = ("STRUCT<parent_asin: STRING, title: STRING, main_category: STRING, store: STRING, "
                      "price: STRING, average_rating: DOUBLE, rating_number: INT, categories: ARRAY<STRING>>")
CDC_REVIEW_SCHEMA = ("STRUCT<op: STRING, ts_ms: BIGINT, after: STRUCT<id: BIGINT, product_id: STRING, user_ref: STRING, "
                     "rating: INT, title: STRING, text: STRING, helpful_vote: INT, verified_purchase: BOOLEAN, "
                     "origin_review_ts: BIGINT, source: STRING, created_at: STRING>>")
CDC_PRODUCT_SCHEMA = ("STRUCT<op: STRING, after: STRUCT<product_id: STRING, title: STRING, main_category: STRING, "
                      "store: STRING, price: DOUBLE, average_rating: DOUBLE, rating_number: INT, updated_at: STRING>>")
CDC_MODERATION_SCHEMA = ("STRUCT<op: STRING, after: STRUCT<id: BIGINT, review_id: STRING, decision: STRING, "
                         "moderator: STRING, comment: STRING, decided_at: STRING>>")

STANDARD_COLS = ["source_system", "native_id", "review_source", "product_id", "user_id", "rating_raw",
                 "title", "text", "review_ts", "helpful_vote", "verified_purchase", "shop_review_id",
                 "_parse_error", "_lineage", "_ingested_at", "_order"]


def category_from_file(col: Column) -> Column:
    return F.regexp_extract(col, CATEGORY_FROM_FILE, 1)


# --- Mise au format standard ---------------------------------------------------------------
def standardise_amazon(bronze: DataFrame) -> DataFrame:
    r = F.from_json("_raw", AMAZON_REVIEW_SCHEMA)
    df = bronze.withColumn("r", r)
    return df.select(
        F.lit("amazon").alias("source_system"),
        amazon_native_id_col(F.col("r.user_id"), F.col("r.parent_asin"), F.col("r.timestamp")).alias("native_id"),
        F.lit("amazon_history").alias("review_source"),
        F.col("r.parent_asin").alias("product_id"),
        F.col("r.user_id").alias("user_id"),
        F.col("r.rating").alias("rating_raw"),
        F.col("r.title").alias("title"),
        F.col("r.text").alias("text"),
        (F.col("r.timestamp") / 1000).cast("timestamp").alias("review_ts"),
        F.col("r.helpful_vote").alias("helpful_vote"),
        F.col("r.verified_purchase").alias("verified_purchase"),
        F.lit(None).cast("bigint").alias("shop_review_id"),
        F.when(F.col("_parse_error").isNotNull(), F.col("_parse_error"))
         .when(F.col("r.parent_asin").isNull() & F.col("r.text").isNull(), F.lit("missing_fields")).alias("_parse_error"),
        F.concat_ws("#", "_source_file", F.sha2("_raw", 256)).alias("_lineage"),
        F.col("_ingested_at"),
        F.col("_ingested_at").cast("long").alias("_order"),
    )


def standardise_shop_cdc(bronze: DataFrame) -> DataFrame:
    """Enveloppe Debezium -> format standard. Un avis rejoué depuis Amazon garde son identité Amazon."""
    df = bronze.withColumn("e", F.from_json("_raw", CDC_REVIEW_SCHEMA)).where("e.after IS NOT NULL")
    a = lambda c: F.col(f"e.after.{c}")  # noqa: E731
    is_replay = a("source") == F.lit("replay_amazon")
    return df.select(
        F.when(is_replay, F.lit("amazon")).otherwise(F.lit("shop")).alias("source_system"),
        F.when(is_replay, amazon_native_id_col(a("user_ref"), a("product_id"), a("origin_review_ts")))
         .otherwise(a("id").cast("string")).alias("native_id"),
        a("source").alias("review_source"),
        a("product_id").alias("product_id"),
        a("user_ref").alias("user_id"),
        a("rating").cast("double").alias("rating_raw"),
        a("title").alias("title"),
        a("text").alias("text"),
        F.to_timestamp(a("created_at")).alias("review_ts"),
        a("helpful_vote").alias("helpful_vote"),
        a("verified_purchase").alias("verified_purchase"),
        a("id").alias("shop_review_id"),
        F.col("_parse_error"),
        F.concat_ws("#", "_kafka_topic", "_kafka_partition", "_kafka_offset").alias("_lineage"),
        F.col("_ingested_at"),
        F.col("_kafka_offset").alias("_order"),
    )


# --- Règles communes -----------------------------------------------------------------------
def conform_reviews(std: DataFrame, products: DataFrame, erased: list[str] | None = None) -> tuple[DataFrame, DataFrame]:
    """Renvoie (avis valides au schéma silver.reviews, lignes rejetées au schéma silver.quarantine)."""
    return split_reviews(annotate_reviews(std, products, erased))


def annotate_reviews(std: DataFrame, products: DataFrame, erased: list[str] | None = None) -> DataFrame:
    """Étape coûteuse (UDF de texte et de pseudonymisation) : à matérialiser une seule fois en batch.

    erased : pseudonymes de ops.erased_users (droit à l'effacement). Un avis d'un utilisateur effacé part en
    quarantaine avec le motif erased_user, quel que soit son contenu, et n'entre jamais dans silver.reviews.
    """
    prod = products.select(F.col("product_id").alias("_p_id"), F.col("category").alias("_p_cat"))
    df = (std.join(F.broadcast(prod), std.product_id == prod._p_id, "left")
          .withColumn("text_clean", clean_text_col("text"))
          .withColumn("title_clean", F.coalesce(clean_text_col("title"), F.lit("")))   # titre absent -> chaîne vide
          .withColumn("rating", F.col("rating_raw").cast("tinyint"))
          .withColumn("user_pseudo_id", pseudonymise("user_id"))
          .withColumn("review_id", review_id_col(F.col("source_system"), F.col("native_id"))))
    is_erased = F.col("user_pseudo_id").isin(list(erased)) if erased else F.lit(False)
    reason = (F.when(is_erased, F.lit("erased_user"))
              .when(F.col("_parse_error").isNotNull(), F.concat(F.lit("parse_error:"), F.col("_parse_error")))
              .when(F.col("text_clean").isNull() | (F.length("text_clean") == 0), F.lit("empty_text"))
              .when(F.col("rating_raw").isNull() | ~F.col("rating_raw").between(1, 5)
                    | (F.col("rating_raw") != F.floor("rating_raw")), F.lit("rating_out_of_range"))
              .when(F.col("review_ts").isNull() | (F.col("review_ts") < F.lit(MIN_TS))
                    | (F.col("review_ts") > F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")), F.lit("invalid_date"))
              .when(F.col("_p_id").isNull(), F.lit("unknown_product")))
    return df.withColumn("_reject_reason", reason)


def split_reviews(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = (df.where(F.col("_reject_reason").isNull())
             .withColumn("_rn", F.row_number().over(Window.partitionBy("review_id").orderBy(F.col("_order").desc())))
             .where("_rn = 1")
             .select("review_id", "source_system", "review_source", "product_id",
                     F.col("_p_cat").alias("category"), "user_pseudo_id", "rating", "title_clean", "text_clean",
                     lower_col("text_clean").alias("text_lower"), text_hash_col(lower_col("text_clean")).alias("text_hash"),
                     "review_ts", F.to_date("review_ts").alias("review_date"),
                     F.coalesce("helpful_vote", F.lit(0)).alias("helpful_vote"), "verified_purchase",
                     "shop_review_id", "_lineage", "_ingested_at", F.current_timestamp().alias("_silver_at")))
    quarantine = df.where(F.col("_reject_reason").isNotNull()).select(
        F.sha2(F.concat_ws("|", "_lineage", "_reject_reason"), 256).alias("quarantine_id"),
        F.lit("reviews").alias("entity"), "review_id", "source_system", "review_source", "product_id",
        "user_pseudo_id",
        # Utilisateur effacé : ni son texte ni sa note ne sont gardés, seulement la trace du rejet
        F.when(F.col("_reject_reason") == "erased_user", F.lit(None).cast("string"))
         .otherwise(F.col("rating_raw").cast("string")).alias("rating_raw"),
        F.when(F.col("_reject_reason") == "erased_user", F.lit(None).cast("string"))
         .otherwise(F.substring("text_clean", 1, 500)).alias("text_excerpt"), "_reject_reason", "_lineage",
        "_ingested_at", F.current_timestamp().alias("_quarantined_at"))
    # Une ligne brute répétée dans la source donne le même quarantine_id : une seule ligne par clé, sinon le MERGE
    # insère chaque copie (aucune n'existe encore dans la table cible).
    return valid, quarantine.dropDuplicates(["quarantine_id"])


# --- Produits, jeu étiqueté, décisions --------------------------------------------------------
def products_from_meta(bronze_meta: DataFrame) -> DataFrame:
    m = F.from_json("_raw", AMAZON_META_SCHEMA)
    df = bronze_meta.where("_parse_error IS NULL").withColumn("m", m)
    return (df.select(
        F.col("m.parent_asin").alias("product_id"), F.col("m.title").alias("title"),
        category_from_file(F.col("_source_file")).alias("category"),
        F.col("m.main_category").alias("main_category"), F.col("m.store").alias("store"),
        F.regexp_replace(F.col("m.price"), r"[$,]", "").cast("double").alias("price"),   # absent -> NULL conservé
        F.col("m.average_rating").alias("average_rating"), F.col("m.rating_number").alias("rating_number"),
        F.lit("amazon_meta").alias("product_source"), F.col("_ingested_at").alias("updated_at"))
        .where("product_id IS NOT NULL")
        .withColumn("_rn", F.row_number().over(Window.partitionBy("product_id").orderBy(F.col("updated_at").desc())))
        .where("_rn = 1").drop("_rn"))


def products_from_cdc(bronze_cdc: DataFrame, known: DataFrame) -> DataFrame:
    """Mises à jour du catalogue boutique ; la catégorie reste celle du référentiel Amazon."""
    e = F.from_json("_raw", CDC_PRODUCT_SCHEMA)
    df = bronze_cdc.where("_parse_error IS NULL").withColumn("e", e).where("e.after IS NOT NULL")
    df = df.select(F.col("e.after.product_id").alias("product_id"), F.col("e.after.title").alias("title"),
                   F.col("e.after.main_category").alias("main_category"), F.col("e.after.store").alias("store"),
                   F.col("e.after.price").alias("price"), F.col("e.after.average_rating").alias("average_rating"),
                   F.col("e.after.rating_number").alias("rating_number"), F.lit("shop_cdc").alias("product_source"),
                   F.to_timestamp("e.after.updated_at").alias("updated_at"), F.col("_kafka_offset"))
    df = (df.withColumn("_rn", F.row_number().over(Window.partitionBy("product_id").orderBy(F.col("_kafka_offset").desc())))
          .where("_rn = 1").drop("_rn", "_kafka_offset"))
    cat = known.select("product_id", "category")
    return df.join(cat, "product_id", "left").select(
        "product_id", "title", F.coalesce("category", F.lit("unknown")).alias("category"), "main_category",
        "store", "price", "average_rating", "rating_number", "product_source", "updated_at")


def labelled_from_bronze(bronze_fake: DataFrame) -> tuple[DataFrame, DataFrame]:
    j = F.from_json("_raw", "STRUCT<category: STRING, rating: STRING, label: STRING, text_: STRING>")
    df = (bronze_fake.withColumn("j", j)
          .withColumn("text_clean", clean_text_col(F.col("j.text_")))
          .withColumn("category", F.regexp_replace(F.col("j.category"), r"_5$", ""))
          .withColumn("label_source", F.col("j.label"))
          .withColumn("rating_d", F.col("j.rating").cast("double")))
    reason = (F.when(F.col("_parse_error").isNotNull(), F.concat(F.lit("parse_error:"), F.col("_parse_error")))
              .when(~F.col("label_source").isin("CG", "OR") | F.col("label_source").isNull(), F.lit("invalid_label"))
              .when(F.col("text_clean").isNull() | (F.length("text_clean") == 0), F.lit("empty_text"))
              .when(F.col("rating_d").isNull() | ~F.col("rating_d").between(1, 5), F.lit("rating_out_of_range")))
    df = df.withColumn("_reject_reason", reason).withColumn("_lineage", F.concat_ws("#", "_source_file", F.sha2("_raw", 256)))
    valid = (df.where("_reject_reason IS NULL").select(
        review_id_col("fake_reviews", F.sha2("_raw", 256)).alias("review_id"), "category",
        F.col("rating_d").cast("tinyint").alias("rating"), "label_source",
        F.when(F.col("label_source") == "CG", 1).otherwise(0).cast("int").alias("label"),
        "text_clean", lower_col("text_clean").alias("text_lower"), text_hash_col(lower_col("text_clean")).alias("text_hash"),
        "_lineage", "_ingested_at", F.current_timestamp().alias("_silver_at"))
        .dropDuplicates(["review_id"]))
    quarantine = df.where("_reject_reason IS NOT NULL").select(
        F.sha2(F.concat_ws("|", "_lineage", "_reject_reason"), 256).alias("quarantine_id"),
        F.lit("labelled_reviews").alias("entity"), F.lit(None).cast("string").alias("review_id"),
        F.lit("fake_reviews").alias("source_system"), F.lit("fake_reviews").alias("review_source"),
        F.lit(None).cast("string").alias("product_id"), F.lit(None).cast("string").alias("user_pseudo_id"),
        F.col("j.rating").alias("rating_raw"), F.substring("text_clean", 1, 500).alias("text_excerpt"),
        "_reject_reason", "_lineage", "_ingested_at", F.current_timestamp().alias("_quarantined_at"))
    return valid, quarantine.dropDuplicates(["quarantine_id"])


def moderation_from_cdc(bronze_cdc: DataFrame) -> DataFrame:
    e = F.from_json("_raw", CDC_MODERATION_SCHEMA)
    df = bronze_cdc.where("_parse_error IS NULL").withColumn("e", e).where("e.after IS NOT NULL")
    return (df.select(F.col("e.after.id").alias("decision_id"), F.col("e.after.review_id").alias("review_id"),
                      F.col("e.after.decision").alias("decision"), F.col("e.after.moderator").alias("moderator"),
                      F.to_timestamp("e.after.decided_at").alias("decided_at"),
                      F.concat_ws("#", "_kafka_topic", "_kafka_partition", "_kafka_offset").alias("_lineage"),
                      "_ingested_at", F.current_timestamp().alias("_silver_at"))
            .dropDuplicates(["decision_id"]))
