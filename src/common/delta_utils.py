"""MERGE Delta avec nouvelles tentatives (le batch et le streaming peuvent écrire la même table)."""
import random
import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def merge_upsert(spark: SparkSession, table: str, df: DataFrame, keys: list[str],
                 update_condition: str | None = None, retries: int = 5) -> None:
    """MERGE INTO table USING df ON clés : mise à jour si la clé existe (et si update_condition), sinon insertion."""
    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    for attempt in range(1, retries + 1):
        try:
            m = DeltaTable.forName(spark, table).alias("t").merge(df.alias("s"), cond)
            m = m.whenMatchedUpdateAll(condition=update_condition) if update_condition else m.whenMatchedUpdateAll()
            m.whenNotMatchedInsertAll().execute()
            return
        except Exception as exc:  # conflits de concurrence Delta : ConcurrentAppendException, etc.
            if "Concurrent" not in type(exc).__name__ + str(exc)[:300] or attempt == retries:
                raise
            time.sleep(min(30, 2 ** attempt) + random.random())
