"""DAG manuel du droit à l'effacement (RGPD).

Déclenchement : Trigger DAG avec la configuration JSON
  {"shop_user": "<user_ref boutique>"}
ou
  {"user_id": "<user_id Amazon brut>"}

L'identifiant passe par des variables d'environnement, jamais dans la ligne de commande
journalisée. Contrairement à `make erase`, ce DAG n'arrête pas spark-streaming : pour un
VACUUM RETAIN 0 HOURS complet, utiliser `make erase`.
"""
from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_erase(**context) -> None:
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    env = os.environ.copy()
    env["PYTHONPATH"] = "/opt/trustreview"
    cmd = ["/home/airflow/.local/lib/python3.10/site-packages/pyspark/bin/spark-submit",
           "--master", "spark://spark-master:7077", "--conf", "spark.cores.max=2",
           "/opt/trustreview/jobs/erase_user.py"]
    if conf.get("shop_user"):
        cmd += ["--shop-user", conf["shop_user"]]
    elif conf.get("user_id"):
        cmd += ["--user", conf["user_id"]]
    else:
        raise ValueError("Fournir dag_run.conf.shop_user ou dag_run.conf.user_id")
    subprocess.run(cmd, check=True, env=env)
    subprocess.run(["python3", "/opt/trustreview/jobs/purge_erased_files.py"], check=True, env=env)


with DAG(
    dag_id="trustreview_erasure",
    description="Droit à l'effacement RGPD (déclenchement manuel)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "trustreview", "retries": 0, "execution_timeout": timedelta(hours=2)},
    tags=["trustreview", "rgpd"],
) as dag:
    PythonOperator(task_id="erase_user", python_callable=run_erase)
