"""DAG batch TrustReview : Bronze -> Silver -> GX -> Gold -> (train) -> score -> Gold.

Le flux Kafka -> Delta reste un job Spark Structured Streaming permanent (conteneur spark-streaming).
Ce DAG n'orchestre que la chaîne batch. L'identifiant d'exécution Airflow est lu par
common.spark.new_run_id via la variable d'environnement AIRFLOW_CTX_DAG_RUN_ID, déjà fournie
par Airflow pendant chaque tâche.

Planification : quotidienne à 02:00. L'entraînement n'est lancé que le dimanche, ou si le
paramètre force_retrain est vrai. Un échec Great Expectations critique arrête la suite.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "trustreview",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

SPARK_SUBMIT = (
    "/home/airflow/.local/lib/python3.10/site-packages/pyspark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.cores.max=2 --conf spark.executor.memory=1g "
    "--conf spark.driver.memory=1g "
)


def _spark_task(task_id: str, command: str, timeout_hours: float = 2) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=command,
        env={"PYTHONPATH": "/opt/trustreview"},
        append_env=True,
        execution_timeout=timedelta(hours=timeout_hours),
    )


def choose_train_branch(**context) -> str:
    params = context.get("params") or {}
    if params.get("force_retrain"):
        return "train"
    logical = context["logical_date"]
    if logical.weekday() == 6:  # dimanche
        return "train"
    return "skip_train"


with DAG(
    dag_id="trustreview_pipeline",
    description="Chaîne batch Bronze -> Silver -> GX -> Gold -> score, entraînement hebdomadaire",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"force_retrain": Param(False, type="boolean")},
    tags=["trustreview", "batch"],
) as dag:
    bronze_files = _spark_task(
        "bronze_files",
        SPARK_SUBMIT + "/opt/trustreview/jobs/bronze_files.py --root /data/sample",
        timeout_hours=1,
    )
    silver_batch = _spark_task(
        "silver_batch",
        SPARK_SUBMIT + "/opt/trustreview/jobs/silver_batch.py",
        timeout_hours=1,
    )
    gx_validate = _spark_task(
        "gx_validate",
        SPARK_SUBMIT + "/opt/trustreview/jobs/gx_validate.py",
        timeout_hours=1,
    )
    gold_build = _spark_task(
        "gold_build",
        SPARK_SUBMIT + "/opt/trustreview/jobs/gold_build.py",
        timeout_hours=1,
    )
    branch_train = BranchPythonOperator(
        task_id="should_retrain",
        python_callable=choose_train_branch,
    )
    train = _spark_task(
        "train",
        SPARK_SUBMIT + "--driver-memory 2g --conf spark.executor.memory=2g /opt/trustreview/ml/train.py",
        timeout_hours=3,
    )
    reload_check = _spark_task(
        "reload_check",
        SPARK_SUBMIT + "/opt/trustreview/ml/reload_check.py",
        timeout_hours=1,
    )
    skip_train = EmptyOperator(task_id="skip_train")
    batch_score = _spark_task(
        "batch_score",
        SPARK_SUBMIT + "/opt/trustreview/jobs/batch_score.py",
        timeout_hours=1,
    )
    batch_score.trigger_rule = "none_failed_min_one_success"
    gold_rebuild = _spark_task(
        "gold_rebuild",
        SPARK_SUBMIT + "/opt/trustreview/jobs/gold_build.py",
        timeout_hours=1,
    )

    bronze_files >> silver_batch >> gx_validate >> gold_build >> branch_train
    branch_train >> train >> reload_check >> batch_score
    branch_train >> skip_train >> batch_score
    batch_score >> gold_rebuild
