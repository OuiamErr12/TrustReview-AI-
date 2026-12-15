"""Droit à l'effacement : la liste de blocage (ops.erased_users) s'applique dans la fonction Silver commune."""
import datetime as dt

from common.pii import hmac_key, pseudonymise_py
from common.reviews import STANDARD_COLS, annotate_reviews, split_reviews

STD_SCHEMA = ("source_system string, native_id string, review_source string, product_id string, user_id string, "
              "rating_raw double, title string, text string, review_ts timestamp, helpful_vote int, "
              "verified_purchase boolean, shop_review_id bigint, _parse_error string, _lineage string, "
              "_ingested_at timestamp, _order long")


def _std(spark, rows):
    ts = dt.datetime(2026, 12, 14, 12, 0, 0)
    data = [("shop", str(i), "replay_amazon", "P1", user, 5.0, "titre", "Très bon produit, je recommande.", ts, 0,
             True, i, None, f"shop.public.reviews#0#{i}", ts, i) for i, user in rows]
    return spark.createDataFrame(data, STD_SCHEMA).select(*STANDARD_COLS)


def test_erased_user_goes_to_quarantine(spark):
    products = spark.createDataFrame([("P1", "Pet_Supplies")], "product_id string, category string")
    erased = [pseudonymise_py("USER_EFFACE", hmac_key())]
    valid, quarantine = split_reviews(annotate_reviews(_std(spark, [(1, "USER_EFFACE"), (2, "AUTRE")]), products, erased))

    assert [r.shop_review_id for r in valid.collect()] == [2]
    q = quarantine.collect()
    assert len(q) == 1
    assert q[0]._reject_reason == "erased_user"
    assert q[0].user_pseudo_id == erased[0]
    assert q[0].text_excerpt is None and q[0].rating_raw is None     # ni texte ni note conservés


def test_no_blocklist_keeps_reviews(spark):
    products = spark.createDataFrame([("P1", "Pet_Supplies")], "product_id string, category string")
    for erased in (None, []):
        valid, quarantine = split_reviews(annotate_reviews(_std(spark, [(1, "USER_EFFACE")]), products, erased))
        assert valid.count() == 1 and quarantine.count() == 0


def test_file_filter_matches_pii_and_keeps_others(tmp_path):
    """Fichiers sources : même pseudonyme que common.pii ; lignes des autres utilisateurs et ligne tronquée
    (sans user_id) conservées."""
    import gzip

    from common.erased_filter import filter_jsonl_gz, line_is_erased
    from common.pii import pseudonymise_py

    key = b"cle-de-test"
    erased = {pseudonymise_py("EFFACE", key)}
    lines = [b'{"rating": 5.0, "user_id": "EFFACE", "text": "a"}\n',
             b'{"rating": 4.0, "user_id": "GARDE", "text": "b"}\n',
             b'{"rating": 5.0, "title": "tronque", "text": "x\n']
    assert line_is_erased(lines[0], erased, key)
    assert not line_is_erased(lines[1], erased, key)
    assert not line_is_erased(lines[2], erased, key)
    assert not line_is_erased(lines[0], set(), key)
    src, dst = tmp_path / "in.jsonl.gz", tmp_path / "out.jsonl.gz"
    with gzip.open(src, "wb") as f:
        f.writelines(lines)
    assert filter_jsonl_gz(str(src), str(dst), erased, key) == (2, 1)
    with gzip.open(dst, "rb") as f:
        assert f.readlines() == lines[1:]
