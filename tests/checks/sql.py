"""Exécute des requêtes Spark SQL passées en arguments et affiche chaque ligne (préfixe ROW).

Usage : spark-submit --conf spark.cores.max=2 /opt/tests/checks/sql.py "SELECT ..." ["SELECT ..." ...]
"""
import sys

sys.path.insert(0, "/opt/trustreview")
from common.spark import get_spark  # noqa: E402

spark = get_spark("sql_check")
spark.sparkContext.setLogLevel("ERROR")
for sql in sys.argv[1:]:
    print("SQL>", sql, flush=True)
    for r in spark.sql(sql).collect():
        print("ROW", r.asDict(), flush=True)
spark.stop()
