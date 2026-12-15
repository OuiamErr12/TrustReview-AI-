"""Un test par fonction commune (src/common) : normalisation, identifiant, pseudonymisation, masquage."""
import hashlib
import hmac

from pyspark.sql import functions as F

from common.ids import amazon_native_id_py, review_id_col, review_id_py
from common.pii import pseudonymise, pseudonymise_py
from common.text import clean_text_col, mask_pii, normalize_text


def test_normalize_text():
    assert normalize_text("Great&nbsp;product!<br /><br />Works   fine\n\tthanks") == "Great product! Works fine thanks"
    assert normalize_text("ﬁne ① Ｗｉｄｅ") == "fine 1 Wide"          # NFKC
    assert normalize_text("<b>bold</b> &amp; &lt;ok&gt;") == "bold & <ok>"
    assert normalize_text(None) is None
    assert normalize_text("   ") == ""


def test_mask_pii():
    s = "Mail me at john.doe@example.com or call (555) 123-4567 / +33 6 12 34 56 78, see https://shop.example/p?id=1"
    out = mask_pii(s)
    assert "<EMAIL>" in out and "<URL>" in out and out.count("<PHONE>") == 2
    assert "john" not in out and "555" not in out and "shop.example" not in out
    # Ne masque pas les nombres ordinaires d'un avis
    assert mask_pii("Bought 2 bags of 15 lbs in 2019 for $24.99") == "Bought 2 bags of 15 lbs in 2019 for $24.99"


def test_review_id(spark):
    native = amazon_native_id_py("AE123", "B00XYZ", 1588687728923)
    expected = hashlib.sha256(b"amazon|AE123|B00XYZ|1588687728923").hexdigest()
    assert review_id_py("amazon", native) == expected
    df = spark.createDataFrame([("AE123|B00XYZ|1588687728923",)], ["nid"])
    assert df.select(review_id_col("amazon", F.col("nid")).alias("r")).first().r == expected
    assert review_id_py("shop", "1") != review_id_py("amazon", "1")


def test_pseudonymise(spark):
    key = b"secret"
    expected = hmac.new(key, b"AE123", hashlib.sha256).hexdigest()
    assert pseudonymise_py("AE123", key) == expected
    assert pseudonymise_py("AE123", b"autre") != expected          # dépend de la clé
    df = spark.createDataFrame([("AE123",), (None,)], ["user_id"])
    got = [r.p for r in df.select(pseudonymise("user_id", key).alias("p")).collect()]
    assert got == [expected, None]


def test_clean_text_col_matches_python(spark):
    raw = "Call 555-123-4567<br/>now &amp; e-mail a@b.co"
    df = spark.createDataFrame([(raw,)], ["text"])
    assert df.select(clean_text_col("text").alias("c")).first().c == mask_pii(normalize_text(raw))


def test_split_reviews_quarantine_unique(spark):
    """Une ligne brute répétée (même _lineage, même motif) ne donne qu'une ligne de quarantaine."""
    from common.reviews import split_reviews
    row = ("rid1", "amazon", "amazon_history", "P1", "u1", None, None, "", None, None, 0, True, None,
           "f.jsonl.gz#abc", None, 1, "empty_text")
    cols = ["review_id", "source_system", "review_source", "product_id", "user_pseudo_id", "rating", "title_clean",
            "text_clean", "review_ts", "_p_cat", "helpful_vote", "verified_purchase", "shop_review_id",
            "_lineage", "_ingested_at", "_order", "_reject_reason"]
    df = (spark.createDataFrame([row, row], "review_id string, source_system string, review_source string, "
                                "product_id string, user_pseudo_id string, rating tinyint, title_clean string, "
                                "text_clean string, review_ts timestamp, _p_cat string, helpful_vote int, "
                                "verified_purchase boolean, shop_review_id bigint, _lineage string, "
                                "_ingested_at timestamp, _order long, _reject_reason string")
          .withColumn("rating_raw", F.lit(5.0)))
    valid, quarantine = split_reviews(df.select(*cols, "rating_raw"))
    assert valid.count() == 0
    assert quarantine.count() == 1
