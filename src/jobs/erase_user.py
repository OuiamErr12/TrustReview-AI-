"""Droit à l'effacement (RGPD, art. 17 ; § 9.5) : supprime toutes les données d'un utilisateur, partout.

Étapes :
 1. Demande enregistrée dans ops.erasure_requests (statut pending), avec le seul pseudonyme HMAC :
    le user_id en clair n'est écrit dans aucune table, aucun journal et aucune sortie.
 2. Pseudonyme ajouté à ops.erased_users AVANT les suppressions : le batch et le streaming envoient dès lors
    tout nouvel avis de cet utilisateur en quarantaine (motif erased_user).
 3. Suppressions : bronze.amazon_reviews_raw et bronze.cdc_reviews (via _raw), silver.reviews,
    silver.quarantine, gold.fact_review, puis, via les review_id supprimés, gold.review_predictions,
    gold.features_reviews et silver.moderation_decisions ; PostgreSQL shop.reviews (et les décisions et la
    file de modération de ses avis).
 4. Agrégats Gold et cube recalculés depuis fact_review (même fonction que gold_build.py).
 5. VACUUM RETAIN 0 HOURS sur les tables Delta touchées : les anciennes versions qui contenaient
    l'utilisateur deviennent illisibles (time travel impossible).
 6. Demande au statut done, avec le nombre de lignes supprimées par table.

spark-streaming doit être arrêté pendant l'opération (le VACUUM à 0 heure supprimerait les fichiers d'une
écriture concurrente non encore validée) : la cible `make erase` l'arrête puis le relance.
Idempotent : une 2e exécution supprime 0 ligne et ne recrée pas l'utilisateur dans la liste de blocage.

Usage : spark-submit /opt/trustreview/jobs/erase_user.py --user <user_id brut>
        (ou --shop-user <user_ref> : même espace d'identifiants, le user_ref d'un avis rejoué est le user_id Amazon)
"""
import argparse
import json
import os

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common.gold import rebuild_aggregates
from common.ops import ensure_ops_schema, ops_conn
from common.pii import hmac_key, pseudonymise_py
from common.spark import get_spark

# Tables Delta et condition de suppression. "ids" = review_id de l'utilisateur, collectés avant toute suppression.
BY_RAW = {
    "bronze.amazon_reviews_raw": lambda raw: F.get_json_object("_raw", "$.user_id") == F.lit(raw),
    "bronze.cdc_reviews": lambda raw: ((F.get_json_object("_raw", "$.after.user_ref") == F.lit(raw))
                                       | (F.get_json_object("_raw", "$.before.user_ref") == F.lit(raw))),
}
BY_PSEUDO = ["silver.reviews", "silver.quarantine", "gold.fact_review"]
BY_REVIEW_ID = ["gold.review_predictions", "gold.features_reviews", "silver.moderation_decisions"]
ALL_DELTA = list(BY_RAW) + BY_PSEUDO + BY_REVIEW_ID


def shop_conn():
    return psycopg2.connect(host="postgres", dbname="shop", user="shop_app", password=os.environ["SHOP_DB_PASSWORD"])


def delete_count(spark, table, cond) -> int:
    """DELETE Delta ; renvoie le nombre de lignes supprimées (métrique numDeletedRows du commit).
    Le prédicat est écrit dans l'historique Delta (commitInfo) : il ne doit contenir que des pseudonymes ou des
    review_id, jamais l'identifiant brut (voir delete_raw_rows)."""
    before = DeltaTable.forName(spark, table).history(1).first().version
    DeltaTable.forName(spark, table).delete(cond)
    last = DeltaTable.forName(spark, table).history(1).first()
    if last.version == before:      # aucune ligne : Delta n'écrit pas de commit
        return 0
    return int((last.operationMetrics or {}).get("numDeletedRows", 0))


def delete_raw_rows(spark, table, cond) -> int:
    """Suppression Bronze sans identifiant brut dans l'historique Delta.

    Un DELETE avec la condition sur _raw écrirait le user_id en clair dans le prédicat du commit
    (_delta_log/*.json, DESCRIBE HISTORY), qui survit au VACUUM. On sélectionne donc d'abord les lignes par un
    filtre DataFrame (jamais journalisé), puis on supprime par MERGE sur _raw : le commit ne contient que
    « t._raw = s._raw »."""
    src = spark.table(table).where(cond).select("_raw").distinct().cache()
    if src.limit(1).count() == 0:
        src.unpersist()
        return 0
    (DeltaTable.forName(spark, table).alias("t")
     .merge(src.alias("s"), "t._raw = s._raw").whenMatchedDelete().execute())
    src.unpersist()
    last = DeltaTable.forName(spark, table).history(1).first()
    return int((last.operationMetrics or {}).get("numTargetRowsDeleted", 0))


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--user", help="user_id brut (Amazon)")
    g.add_argument("--shop-user", help="user_ref brut de la boutique")
    ap.add_argument("--skip-vacuum", action="store_true", help="tests uniquement : garde l'historique Delta")
    a = ap.parse_args()
    raw, kind = (a.user, "user_id") if a.user else (a.shop_user, "shop_user_ref")
    pseudo = pseudonymise_py(raw, hmac_key())

    ensure_ops_schema()
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("INSERT INTO ops.erasure_requests (user_pseudo_id, id_kind, status) VALUES (%s, %s, 'pending') "
                    "RETURNING request_id", (pseudo, kind))
        request_id = cur.fetchone()[0]
        cur.execute("INSERT INTO ops.erased_users (user_pseudo_id, request_id) VALUES (%s, %s) "
                    "ON CONFLICT (user_pseudo_id) DO NOTHING", (pseudo, request_id))
    print(f"DEMANDE {request_id} : user_pseudo_id {pseudo[:12]}… ({kind}), statut pending", flush=True)

    spark = get_spark("trustreview-erase-user", cores=3,
                      extra={"spark.databricks.delta.retentionDurationCheck.enabled": "false"})
    deleted = {}
    try:
        # review_id de l'utilisateur, collectés AVANT les suppressions (Silver, quarantaine et fait)
        ids = sorted({r.review_id for t in BY_PSEUDO
                      for r in spark.table(t).where(F.col("user_pseudo_id") == pseudo).select("review_id").collect()
                      if r.review_id})
        versions_before = {t: DeltaTable.forName(spark, t).history(1).first().version for t in ALL_DELTA}
        print(f"AVIS {len(ids)} review_id à effacer", flush=True)

        for t, cond in BY_RAW.items():
            deleted[t] = delete_raw_rows(spark, t, cond(raw))
        for t in BY_PSEUDO:
            deleted[t] = delete_count(spark, t, F.col("user_pseudo_id") == pseudo)
        for t in BY_REVIEW_ID:
            deleted[t] = delete_count(spark, t, F.col("review_id").isin(ids)) if ids else 0

        # PostgreSQL : avis de la boutique, puis décisions et file de modération de ces avis
        with shop_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM moderation_decisions WHERE review_id = ANY(%s)", (ids,))
            deleted["shop.moderation_decisions"] = cur.rowcount
            cur.execute("DELETE FROM moderation_queue WHERE review_id = ANY(%s)", (ids,))
            deleted["shop.moderation_queue"] = cur.rowcount
            cur.execute("DELETE FROM reviews WHERE user_ref = %s", (raw,))
            deleted["shop.reviews"] = cur.rowcount
        print("SUPPRIME", json.dumps(deleted), flush=True)

        rebuild_aggregates(spark)
        print("AGREGATS recalculés depuis gold.fact_review", flush=True)

        touched = [t for t in ALL_DELTA if deleted.get(t)]
        if not a.skip_vacuum:
            for t in touched:
                spark.sql(f"VACUUM {t} RETAIN 0 HOURS")
            print("VACUUM RETAIN 0 HOURS :", ", ".join(touched) or "aucune table modifiée", flush=True)

        details = {"rows_deleted": deleted, "review_ids": len(ids), "versions_before": versions_before,
                   "vacuumed": [] if a.skip_vacuum else touched}
        with ops_conn() as c, c.cursor() as cur:
            cur.execute("UPDATE ops.erasure_requests SET status='done', processed_at=now(), rows_deleted=%s "
                        "WHERE request_id=%s", (json.dumps(details), request_id))
        print("RESULTAT", json.dumps({"request_id": request_id, **details}), flush=True)
    except Exception as exc:
        # Le plan Spark d'une erreur peut contenir le littéral : on masque l'identifiant brut avant de l'écrire
        msg = str(exc)[:2000].replace(raw, "<user_id masqué>")
        with ops_conn() as c, c.cursor() as cur:
            cur.execute("UPDATE ops.erasure_requests SET status='failed', processed_at=now(), error=%s, rows_deleted=%s "
                        "WHERE request_id=%s", (msg, json.dumps({"rows_deleted": deleted}), request_id))
        raise SystemExit(f"Échec de l'effacement (demande {request_id}) : {msg[:500]}") from None
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
