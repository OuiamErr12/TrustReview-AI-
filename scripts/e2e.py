#!/usr/bin/env python3
"""Test de bout en bout : insertion boutique -> Kafka -> Bronze -> Silver -> score -> Gold."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_env() -> dict:
    env = os.environ.copy()
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env.setdefault(k.strip(), v.strip())
    return env


def run(cmd: list[str], env: dict, timeout: int = 120) -> str:
    p = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)}\n{p.stdout}\n{p.stderr}")
    return p.stdout


def psql(env: dict, db: str, sql: str) -> str:
    return run(["docker", "compose", "exec", "-T", "postgres",
                "psql", "-U", "postgres", "-d", db, "-tA", "-c", sql], env)


def running_container(env: dict, service: str) -> str:
    return run([
        "docker", "ps", "-q",
        "--filter", f"label=com.docker.compose.service={service}",
        "--filter", "status=running",
    ], env).strip()


def wait_for_healthy(env: dict, container: str, service: str, timeout: int = 120) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        health = run([
            "docker", "inspect", "--format", "{{.State.Health.Status}}", container,
        ], env).strip()
        if health == "healthy":
            return
        if health == "unhealthy":
            raise RuntimeError(f"{service} est unhealthy après son redémarrage")
        time.sleep(3)
    raise TimeoutError(f"{service} n'est pas redevenu healthy après {timeout} s")


def ensure_running(env: dict, container: str, service: str) -> None:
    running = run([
        "docker", "inspect", "--format", "{{.State.Running}}", container,
    ], env).strip()
    if running != "true":
        run(["docker", "start", container], env, timeout=60)
    wait_for_healthy(env, container, service)


def wait_for_stream_batch(env: dict, previous_batch: int, timeout: int = 900) -> int:
    deadline = time.monotonic() + timeout
    sql = (
        "SELECT COALESCE(MAX(batch_id),"
        f"{previous_batch}) FROM ops.stream_metrics "
        "WHERE query_name='reviews_aval' "
        f"AND batch_id>{previous_batch} AND COALESCE(n_predictions,0)>0"
    )
    while time.monotonic() < deadline:
        current = int(psql(env, "ops", sql).strip())
        if current > previous_batch:
            return current
        time.sleep(3)
    raise TimeoutError(f"reviews_aval n'a pas traité de nouveau lot en {timeout} s")


def spark_gold_row(env: dict, shop_id: int) -> str:
    thrift_container = run(
        [
            "docker", "ps", "-q",
            "--filter", "label=com.docker.compose.service=spark-thrift",
            "--filter", "status=running",
        ],
        env,
    ).strip()
    review_id = hashlib.sha256(f"shop|{shop_id}".encode("utf-8")).hexdigest()
    if thrift_container:
        sql = (
            "SELECT concat('E2E_GOLD_RESULT|', CAST(f.review_id AS STRING), '|', "
            "CAST(f.model_version AS STRING), '|', f.scored_by, '|', f.predicted_status, '|', "
            "CAST(ROUND(f.p_suspect,4) AS STRING)) "
            "FROM gold.fact_review f "
            f"WHERE f.review_id='{review_id}'"
        )
        return run([
            "docker", "exec", "-i", thrift_container,
            "/opt/spark/bin/beeline", "-u", "jdbc:hive2://spark-thrift:10000",
            "--silent=true", "--showHeader=false", "--outputformat=tsv2", "-e", sql,
        ], env, timeout=180)

    code = (
        "from pyspark.sql import SparkSession\n"
        "spark=SparkSession.builder.master('local[1]').appName('trustreview-e2e-poll').config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','2').getOrCreate()\n"
        "spark.sparkContext.setLogLevel('ERROR')\n"
        f"query=\"SELECT f.review_id, f.model_version, f.scored_by, f.predicted_status, ROUND(f.p_suspect,4) FROM gold.fact_review f WHERE f.review_id='{review_id}'\"\n"
        "try:\n"
        "    row=spark.sql(query).first()\n"
        "    if row:\n"
        "        print('E2E_GOLD_RESULT|'+'|'.join(str(value) for value in row), flush=True)\n"
        "finally:\n"
        "    spark.stop()\n"
    )
    return run(["docker", "compose", "exec", "-T", "spark-master",
                "python3", "-c", code], env, timeout=180)


def verify_gold_without_streaming_load(env: dict, shop_id: int) -> str:
    stream_container = running_container(env, "spark-streaming")
    if not stream_container:
        return spark_gold_row(env, shop_id)

    run(["docker", "stop", "--time", "60", stream_container], env, timeout=75)
    try:
        raw = spark_gold_row(env, shop_id)
    finally:
        ensure_running(env, stream_container, "spark-streaming")
    return raw


def run_e2e(env: dict) -> int:
    t_start = datetime.now(timezone.utc)
    before_metrics = int(psql(
        env, "ops",
        "SELECT COALESCE(MAX(batch_id),0) FROM ops.stream_metrics WHERE query_name='reviews_aval'",
    ).strip())
    print("E2E start", t_start.isoformat(), "reviews_aval batch", before_metrics)

    out = run(["docker", "compose", "--profile", "core", "--profile", "tools", "run", "--rm",
               "generator", "--mode", "single", "--id", str(int(time.time()) % 1000)], env, timeout=180)
    print(out)
    payload = json.loads([ln for ln in out.splitlines() if ln.startswith("{")][-1])
    shop_id = int(payload["shop_review_id"])
    t_insert = time.time()
    print("inserted shop_review_id", shop_id)

    review_id = None
    gold_row = None
    delay = 0.0
    try:
        after_metrics = wait_for_stream_batch(env, before_metrics)
        delay = time.time() - t_insert
        raw = verify_gold_without_streaming_load(env, shop_id)
        for ln in raw.splitlines():
            if "E2E_GOLD_RESULT|" in ln:
                gold_row = [p.strip() for p in ln.split("E2E_GOLD_RESULT|", 1)[1].split("|")]
                review_id = gold_row[0]
                break
    except (RuntimeError, TimeoutError, subprocess.TimeoutExpired) as exc:
        print(f"E2E_VALIDATION {exc}", flush=True)

    if not gold_row:
        print("E2E ECHEC : avis absent de gold.fact_review après le micro-lot confirmé")
        return 1

    print("GOLD", gold_row)
    print(f"DELAI_BOUT_EN_BOUT_S {delay:.1f}")
    print("METRICS_BATCH", before_metrics, "->", after_metrics)

    mesures = ROOT / "docs" / "mesures.md"
    block = (
        f"\n## Test de bout en bout (échantillon, {t_start.strftime('%Y-%m-%d')})\n\n"
        f"| Mesure | Valeur | Commande |\n| --- | --- | --- |\n"
        f"| Insertion boutique | shop_review_id {shop_id} | `make e2e` (`scripts/e2e.py`, generator `--mode single`) |\n"
        f"| Présence Gold | review_id `{review_id}`, model_version {gold_row[1] if len(gold_row)>1 else '?'}, "
        f"scored_by {gold_row[2] if len(gold_row)>2 else '?'} | PySpark local sur `gold.fact_review` joint à `silver.reviews` |\n"
        f"| Délai insertion → Gold | {delay:.1f} s | horloge hôte, validation du micro-lot puis lecture Spark unique |\n"
        f"| Micro-lots reviews_aval | {before_metrics} → {after_metrics} | `ops.stream_metrics` |\n"
    )
    text = mesures.read_text(encoding="utf-8")
    marker = "## Test de bout en bout"
    if marker in text:
        text = text[: text.index(marker)].rstrip() + "\n" + block
    else:
        text = text.rstrip() + "\n" + block
    mesures.write_text(text, encoding="utf-8")
    print("E2E OK")
    return 0


def main() -> int:
    env = load_env()
    env["MSYS_NO_PATHCONV"] = "1"
    thrift_container = running_container(env, "spark-thrift")
    if thrift_container:
        run(["docker", "stop", "--time", "60", thrift_container], env, timeout=75)
    try:
        return run_e2e(env)
    finally:
        if thrift_container:
            ensure_running(env, thrift_container, "spark-thrift")


if __name__ == "__main__":
    sys.exit(main())
