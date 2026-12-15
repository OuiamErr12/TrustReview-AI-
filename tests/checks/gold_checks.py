"""Contrôles de cohérence Gold et exécution des requêtes du cube (sql/cube/02 à 07).

Contrôles : doublons de review_id, fact = silver.reviews, clés de dimension orphelines,
total du cube = total du fait, prédictions par version de modèle (aucune v0 attendue après le scoring batch).
Code de retour 1 si un contrôle échoue.

Usage : spark-submit --conf spark.cores.max=2 /opt/tests/checks/gold_checks.py [motif des fichiers SQL]
"""
import glob
import sys
import time

sys.path.insert(0, "/opt/trustreview")
from common.spark import get_spark  # noqa: E402

spark = get_spark("gold_checks")
spark.sparkContext.setLogLevel("ERROR")
one = lambda sql: spark.sql(sql).first().asDict()  # noqa: E731

checks = {
    "doublons_fact": one("SELECT count(*) - count(DISTINCT review_id) AS n FROM gold.fact_review"),
    "fact_vs_silver": one("SELECT (SELECT count(*) FROM gold.fact_review) AS fact, (SELECT count(*) FROM silver.reviews) AS silver"),
    "orphelins": one("""SELECT sum(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END) AS sans_date,
                               sum(CASE WHEN c.category_key IS NULL THEN 1 ELSE 0 END) AS sans_categorie,
                               sum(CASE WHEN p.product_key IS NULL THEN 1 ELSE 0 END) AS sans_produit
                        FROM gold.fact_review f LEFT JOIN gold.dim_date d USING (date_key)
                        LEFT JOIN gold.dim_category c USING (category_key) LEFT JOIN gold.dim_product p USING (product_key)"""),
    "cube_vs_fait": one("SELECT (SELECT n_reviews FROM gold.cube_reviews WHERE gid = 15) AS cube_total, (SELECT count(*) FROM gold.fact_review) AS fait"),
    "predictions_v0": one("SELECT count(*) AS n FROM gold.review_predictions WHERE model_version = 0"),
    "fact_v0": one("SELECT count(*) AS n FROM gold.fact_review WHERE model_version = 0"),
}
by_version = [r.asDict() for r in spark.sql(
    "SELECT model_version, scored_by, count(*) AS n FROM gold.review_predictions GROUP BY 1, 2 ORDER BY 1, 2").collect()]
flags = one("""SELECT sum(cast(flag_burst AS int)) AS r1, sum(cast(flag_user_rate AS int)) AS r2,
                      sum(cast(flag_rating_dev AS int)) AS r3, sum(cast(is_suspect_ml AS int)) AS ml,
                      sum(cast(is_suspect AS int)) AS suspects, count(*) AS total FROM gold.fact_review""")
for k, v in checks.items():
    print("CHECK", k, v, flush=True)
print("CHECK predictions_par_version", by_version, flush=True)
print("CHECK drapeaux", flags, flush=True)

ok = (checks["doublons_fact"]["n"] == 0
      and checks["fact_vs_silver"]["fact"] == checks["fact_vs_silver"]["silver"]
      and not any(checks["orphelins"].values())
      and checks["cube_vs_fait"]["cube_total"] == checks["cube_vs_fait"]["fait"]
      and checks["predictions_v0"]["n"] == 0 and checks["fact_v0"]["n"] == 0)

pattern = sys.argv[1] if len(sys.argv) > 1 else "/opt/sql/cube/0[2-7]*.sql"
for f in sorted(glob.glob(pattern)):
    t = time.time()
    rows = spark.sql(open(f, encoding="utf-8").read().strip().rstrip(";")).collect()
    print("CUBE", f.split("/")[-1], f"{len(rows)} lignes en {time.time() - t:.1f} s", flush=True)
    for r in rows[:5]:
        print("    ", r.asDict(), flush=True)
print("RESULTAT", "OK" if ok else "ECHEC", flush=True)
spark.stop()
sys.exit(0 if ok else 1)
