"""Vérifie que chaque offset Kafka d'un topic CDC est présent dans sa table Bronze (aucun trou).

À lancer AVANT de purger un topic (kafka-delete-records.sh) : Bronze devient alors la seule copie des événements.
Pour chaque partition : offsets de début et de fin, nombre de messages Kafka, nombre présents en Bronze, et les
offsets manquants. Un offset manquant n'est accepté que s'il s'agit d'un événement d'un utilisateur effacé
(ops.erased_users, comparaison par pseudonyme), retiré volontairement de Bronze par erase_user.py.
Affiche aussi les offsets du dernier lot validé du checkpoint streaming (le streaming doit être à jour).

Usage : docker compose exec -T spark-master spark-submit /opt/tests/checks/kafka_bronze_coverage.py \
          [--topic shop.public.reviews] [--table bronze.cdc_reviews] [--checkpoint reviews] [--partitions 0,1]
"""
import argparse
import glob
import json
import os
import sys

sys.path.insert(0, "/opt/trustreview")
from pyspark.sql import functions as F  # noqa: E402

from common.ops import erased_pseudo_ids  # noqa: E402
from common.pii import pseudonymise  # noqa: E402
from common.spark import get_spark  # noqa: E402

RAW_PATHS = ["$.after.user_ref", "$.before.user_ref"]
CHECKPOINTS = os.environ.get("STREAM_CHECKPOINTS", "/lakehouse/_checkpoints/v1")


def last_checkpoint_offsets(name, topic):
    files = [f for f in glob.glob(f"{CHECKPOINTS}/{name}/offsets/*") if os.path.basename(f).isdigit()]
    if not files:
        return None, {}
    last = max(files, key=lambda f: int(os.path.basename(f)))
    with open(last, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    for line in lines[2:]:
        data = json.loads(line)
        if topic in data:
            return int(os.path.basename(last)), {int(p): o for p, o in data[topic].items()}
    return int(os.path.basename(last)), {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="shop.public.reviews")
    ap.add_argument("--table", default="bronze.cdc_reviews")
    ap.add_argument("--checkpoint", default="reviews")
    ap.add_argument("--partitions", default="0,1")
    args = ap.parse_args()
    parts = [int(p) for p in args.partitions.split(",")]

    erased = sorted(erased_pseudo_ids())
    spark = get_spark("trustreview-kafka-bronze-coverage", cores=3)

    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
         .option("subscribe", args.topic).option("startingOffsets", "earliest").option("endingOffsets", "latest")
         .load().where(F.col("partition").isin(parts))
         .select("partition", "offset", F.col("value").cast("string").alias("v")))
    if erased:
        k = k.withColumn("erased", F.exists(F.array(*[pseudonymise(F.get_json_object("v", p)) for p in RAW_PATHS]),
                                            lambda u: u.isNotNull() & u.isin(erased)))
    else:
        k = k.withColumn("erased", F.lit(False))
    k = k.drop("v").cache()

    b = (spark.table(args.table).where((F.col("_kafka_topic") == args.topic) & F.col("_kafka_partition").isin(parts))
         .select(F.col("_kafka_partition").alias("partition"), F.col("_kafka_offset").alias("offset")).distinct())

    stats = {r["partition"]: r for r in k.groupBy("partition").agg(
        F.min("offset").alias("debut"), F.max("offset").alias("fin"), F.count("*").alias("n_kafka")).collect()}
    in_bronze = {r["partition"]: r["n"] for r in k.join(b, ["partition", "offset"]).groupBy("partition")
                 .agg(F.count("*").alias("n")).collect()}
    missing = k.join(b, ["partition", "offset"], "left_anti").orderBy("partition", "offset").collect()

    batch, ckpt = last_checkpoint_offsets(args.checkpoint, args.topic)
    ok = True
    for p in parts:
        s = stats.get(p)
        if s is None:
            print("PARTITION", p, "vide", flush=True)
            continue
        miss = [r for r in missing if r["partition"] == p]
        bad = [r["offset"] for r in miss if not r["erased"]]
        print("PARTITION", p, "debut", s["debut"], "fin", s["fin"], "fin_exclusive", s["fin"] + 1,
              "messages_kafka", s["n_kafka"], "presents_bronze", in_bronze.get(p, 0),
              "manquants_efface", sum(1 for r in miss if r["erased"]), "manquants_autres", len(bad),
              "checkpoint_lot", batch, "checkpoint_offset", ckpt.get(p), flush=True)
        if bad:
            print("TROU", p, bad[:50], flush=True)
        if s["n_kafka"] != s["fin"] - s["debut"] + 1:
            print("OFFSETS_NON_CONTIGUS", p, flush=True)
            ok = False
        if bad or ckpt.get(p) != s["fin"] + 1:
            ok = False
    print("RESULTAT", "OK" if ok else "A_VOIR", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
