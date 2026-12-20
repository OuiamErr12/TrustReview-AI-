"""Couche vitesse : Kafka (Debezium) -> Bronze CDC, puis Bronze -> Silver -> scoring -> Gold.

Six requêtes Structured Streaming, micro-lots de 5 s, checkpoints dans /lakehouse/_checkpoints/v1 :
- 3 requêtes « ingestion » Kafka -> Bronze, très légères, pour que l'arrivée en Bronze reste rapide ;
- 3 requêtes « aval » qui lisent les tables Bronze Delta en flux et appliquent le code de src/common.
Les deux familles tournent dans des pools FAIR séparés : un aval lent ne retarde pas l'ingestion.
Idempotence : chaque écriture Bronze porte txnAppId/txnVersion (= identifiant du micro-lot) ; si un
micro-lot est rejoué après un redémarrage, Delta reconnaît la transaction déjà validée et ne l'ajoute pas.
"""
import os
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common.ops import ensure_ops_schema, ops_conn
from common.spark import get_spark, run_sql_file

CHECKPOINTS = os.environ.get("STREAM_CHECKPOINTS", "/lakehouse/_checkpoints/v1")
TRIGGER = os.environ.get("STREAM_TRIGGER", "5 seconds")
TOPICS = {
    "reviews": ("shop.public.reviews", "bronze.cdc_reviews"),
    "products": ("shop.public.products", "bronze.cdc_products"),
    "moderation": ("shop.public.moderation_decisions", "bronze.cdc_moderation"),
}


def to_bronze(kafka_df: DataFrame, batch_id: int, name: str) -> DataFrame:
    value = F.col("value").cast("string")
    return kafka_df.select(
        value.alias("_raw"),
        F.when(F.col("value").isNull(), F.lit("tombstone"))
         .when(F.from_json(value, "MAP<STRING,STRING>").isNull(), F.lit("invalid_json")).alias("_parse_error"),
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
        F.lit("debezium_shop").alias("_source"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit(f"stream_{name}_{batch_id}").alias("_run_id"),
        F.current_date().alias("_ingest_date"),
    )


def record_metrics(name: str, batch_id: int, n_rows: int, n_errors: int, duration_ms: int, extra: dict) -> None:
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO ops.stream_metrics (batch_id, query_name, ts, num_input_rows, batch_duration_ms,
                         n_parse_errors, n_predictions, n_suspect, latency_p50_ms, latency_p95_ms)
                       VALUES (%s,%s,now(),%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (batch_id, name, n_rows, duration_ms, n_errors, extra.get("n_predictions"),
                     extra.get("n_suspect"), extra.get("p50"), extra.get("p95")))
        cur.execute("""INSERT INTO ops.stream_heartbeat VALUES (%s,%s,now())
                       ON CONFLICT (query_name) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, last_seen = now()""",
                    (name, batch_id))


class StreamMetricsListener(StreamingQueryListener):
    """Complète ops.stream_metrics avec le débit Spark et le retard Kafka (maxOffsetsBehindLatest).

    kafka-exporter ne voit pas ce retard : Spark Structured Streaming stocke ses offsets dans
    ses checkpoints, pas dans un groupe de consommateurs.
    """

    def onQueryStarted(self, event) -> None:  # noqa: N802
        return

    def onQueryTerminated(self, event) -> None:  # noqa: N802
        return

    def onQueryProgress(self, event) -> None:  # noqa: N802
        p = event.progress
        max_lag = None
        for src in p.sources or []:
            metrics = dict(src.metrics or {})
            raw = metrics.get("maxOffsetsBehindLatest")
            if raw is None:
                continue
            try:
                val = int(float(raw))
            except (TypeError, ValueError):
                continue
            max_lag = val if max_lag is None else max(max_lag, val)
        try:
            with ops_conn() as c, c.cursor() as cur:
                cur.execute(
                    """UPDATE ops.stream_metrics
                       SET input_rows_per_second = %s,
                           processed_rows_per_second = %s,
                           max_offsets_behind_latest = %s
                       WHERE query_name = %s AND batch_id = %s""",
                    (p.inputRowsPerSecond, p.processedRowsPerSecond, max_lag, p.name, p.batchId),
                )
        except Exception as exc:  # le flux ne doit pas s'arrêter pour une métrique
            print(f"METRICS_LISTENER {exc}", flush=True)


def make_batch_fn(name: str, table: str):
    def process(kafka_df: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        bronze = to_bronze(kafka_df, batch_id, name).persist()
        try:
            (bronze.write.format("delta").mode("append")
                   .option("txnAppId", f"bronze_{name}").option("txnVersion", batch_id)
                   .saveAsTable(table))
            n = bronze.count()
            n_err = bronze.where("_parse_error IS NOT NULL").count() if n else 0
        finally:
            bronze.unpersist(blocking=True)
        record_metrics(name, batch_id, n, n_err, int((time.time() - t0) * 1000), {})
    return process


def make_downstream_fn(name: str, downstream):
    def process(bronze: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        bronze = bronze.persist()
        try:
            n = bronze.count()
            extra = downstream(bronze, batch_id) if n else {}
        finally:
            bronze.unpersist(blocking=True)
        record_metrics(f"{name}_aval", batch_id, n, None, int((time.time() - t0) * 1000), extra or {})
    return process


def build_downstream(spark):
    """Traitements après Bronze. Importés ici pour que la couche vitesse réutilise le code batch."""
    try:
        from jobs.stream_downstream import make_downstream
    except ImportError:
        return {}
    return make_downstream(spark)


def main():
    spark = get_spark("trustreview-stream-reviews", cores=1,
                      extra={"spark.sql.streaming.stopGracefullyOnShutdown": "true",
                             "spark.scheduler.mode": "FAIR"})
    run_sql_file(spark, "/opt/sql/ddl/10_bronze.sql")
    ensure_ops_schema()
    spark.streams.addListener(StreamMetricsListener())
    downstream = build_downstream(spark)

    queries = []
    sc = spark.sparkContext
    sc.setLocalProperty("spark.scheduler.pool", "ingestion")
    for name, (topic, table) in TOPICS.items():
        src = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", "kafka:29092")
               .option("subscribe", topic)
               .option("startingOffsets", "earliest")
               .option("failOnDataLoss", "false")
               .option("maxOffsetsPerTrigger", 20000)
               .load())
        q = (src.writeStream.queryName(name)
             .foreachBatch(make_batch_fn(name, table))
             .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
             .trigger(processingTime=TRIGGER)
             .start())
        queries.append(q)
        print(f"Requête {name} démarrée : {topic} -> {table}", flush=True)

    sc.setLocalProperty("spark.scheduler.pool", "aval")
    for name, (_, table) in TOPICS.items():
        if name not in downstream:
            continue
        # skipChangeCommits : un DELETE dans Bronze (droit à l'effacement, erase_user.py) ne doit pas arrêter la
        # requête ; les lignes supprimées le sont déjà en aval par erase_user, il n'y a rien à propager.
        q = (spark.readStream.format("delta").option("maxFilesPerTrigger", 50)
             .option("skipChangeCommits", "true").table(table)
             .writeStream.queryName(f"{name}_aval")
             .foreachBatch(make_downstream_fn(name, downstream[name]))
             .option("checkpointLocation", f"{CHECKPOINTS}/{name}_aval")
             .trigger(processingTime=TRIGGER)
             .start())
        queries.append(q)
        print(f"Requête {name}_aval démarrée : {table} -> Silver/Gold", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
