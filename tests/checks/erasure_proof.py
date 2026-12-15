"""Preuve de l'effacement d'un utilisateur : lignes restantes par table et time travel vers les versions d'avant.

L'identifiant brut est lu dans la variable d'environnement ERASE_PROOF_USER, jamais en argument ; seul le préfixe
du pseudonyme est affiché.

Usage : docker compose exec -T -e ERASE_PROOF_USER=... spark-master spark-submit /opt/tests/checks/erasure_proof.py
        [--time-travel]   (versions d'avant lues dans la dernière demande done de ops.erasure_requests)
"""
import json
import os
import sys

sys.path.insert(0, "/opt/trustreview")
import psycopg2  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.ops import ops_conn  # noqa: E402
from common.pii import hmac_key, pseudonymise_py  # noqa: E402
from common.spark import get_spark  # noqa: E402

raw = os.environ["ERASE_PROOF_USER"]
pseudo = pseudonymise_py(raw, hmac_key())
spark = get_spark("erasure_proof", cores=2)
spark.sparkContext.setLogLevel("ERROR")

conds = {
    "bronze.amazon_reviews_raw": F.get_json_object("_raw", "$.user_id") == F.lit(raw),
    "bronze.cdc_reviews": (F.get_json_object("_raw", "$.after.user_ref") == F.lit(raw))
                          | (F.get_json_object("_raw", "$.before.user_ref") == F.lit(raw)),
    "silver.reviews": F.col("user_pseudo_id") == pseudo,
    "silver.quarantine": F.col("user_pseudo_id") == pseudo,
    "gold.fact_review": F.col("user_pseudo_id") == pseudo,
}
ids = [r.review_id for t in ("silver.reviews", "gold.fact_review")
       for r in spark.table(t).where(conds[t]).select("review_id").distinct().collect()]
counts = {t: spark.table(t).where(c).count() for t, c in conds.items()}
counts["silver.quarantine (erased_user)"] = spark.table("silver.quarantine").where(
    conds["silver.quarantine"] & (F.col("_reject_reason") == "erased_user")).count()
for t in ("gold.review_predictions", "gold.features_reviews"):
    counts[t] = spark.table(t).where(F.col("review_id").isin(ids)).count() if ids else 0
conn = psycopg2.connect(host="postgres", dbname="shop", user="shop_app", password=os.environ["SHOP_DB_PASSWORD"])
with conn, conn.cursor() as cur:
    cur.execute("SELECT count(*) FROM reviews WHERE user_ref = %s", (raw,))
    counts["shop.reviews"] = cur.fetchone()[0]
conn.close()
with ops_conn() as c, c.cursor() as cur:
    cur.execute("SELECT count(*) FROM ops.erased_users WHERE user_pseudo_id = %s", (pseudo,))
    counts["ops.erased_users"] = cur.fetchone()[0]
print("PSEUDO", pseudo[:12] + "…", flush=True)
print("COMPTAGES", json.dumps(counts), flush=True)

if "--time-travel" in sys.argv:
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("""SELECT request_id, rows_deleted FROM ops.erasure_requests WHERE user_pseudo_id = %s
                       AND status = 'done' AND (rows_deleted->'vacuumed') IS NOT NULL
                       AND jsonb_array_length(rows_deleted->'vacuumed') > 0 ORDER BY request_id LIMIT 1""", (pseudo,))
        req = cur.fetchone()
    if not req:
        print("TIME_TRAVEL aucune demande avec VACUUM pour cet utilisateur", flush=True)
    else:
        for t, v in req[1]["versions_before"].items():
            if t not in conds:
                continue
            try:
                n = spark.read.format("delta").option("versionAsOf", v).table(t).where(conds[t]).count()
                print("TIME_TRAVEL", t, f"version {v}", f"lignes de l'utilisateur = {n}", flush=True)
            except Exception as exc:
                kind = type(exc).__name__
                hint = "fichiers supprimés par VACUUM" if "does not exist" in str(exc) or "FileNotFound" in str(exc) \
                    or "FILE_NOT_FOUND" in str(exc) or "FileReadException" in str(exc) else str(exc)[:160].replace(raw, "<masqué>")
                print("TIME_TRAVEL", t, f"version {v}", f"illisible ({kind} : {hint})", flush=True)
spark.stop()
