"""Contrôle « mêmes résultats après rechargement depuis le registry » (§ 5.7), relançable seul.

Recharge models:/trustreview-classifier@champion, le réévalue sur le jeu de test figé (même découpage que
train.py, déterministe) et compare aux métriques test_* enregistrées par le run d'entraînement.
Sert aussi à terminer un entraînement interrompu à cette étape, sans refaire les heures d'entraînement.

Usage : spark-submit /opt/trustreview/ml/reload_check.py
"""
import json
import os

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F

from common.spark import get_spark
from ml.evaluate import metrics_at
from ml.score import MODEL_NAME, load_champion
from ml.train import prepare


def main():
    spark = get_spark("trustreview-reload-check", cores=3, extra={"spark.executor.memory": "2g"})
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    client = MlflowClient()
    mv = client.get_model_version_by_alias(MODEL_NAME, "champion")
    run = client.get_run(mv.run_id)
    logged = run.data.metrics
    trained_on = int(run.data.params["train_delta_version"])
    current = spark.sql("DESCRIBE HISTORY silver.labelled_reviews").agg(F.max("version")).first()[0]

    split, _ = prepare(spark)
    test = split.where("split='test'").select("review_id", "text_clean", "rating", "category", "label")
    model, version = load_champion()
    pred = model.transform(test).cache()
    m = metrics_at(pred, model.threshold)

    keys = ("accuracy", "precision", "recall", "f1", "auc_roc", "auc_pr")
    diffs = {k: abs(m[k] - logged[f"test_{k}"]) for k in keys}
    same_cm = all(m["confusion"][k] == int(logged[f"test_cm_{k}"]) for k in ("tn", "fp", "fn", "tp"))
    out = {"model_version": version, "threshold": model.threshold, "rows": m["n"],
           "labelled_delta_version_trained": trained_on, "labelled_delta_version_now": current,
           "max_abs_metric_diff": max(diffs.values()), "same_confusion_matrix": same_cm,
           "reloaded": {k: round(m[k], 4) for k in keys}, "confusion": m["confusion"]}
    with mlflow.start_run(run_id=mv.run_id):
        mlflow.log_metrics({"reload_check_rows": m["n"], "reload_check_max_abs_diff": out["max_abs_metric_diff"],
                            "reload_check_same_confusion": float(same_cm)})
    print("RELOAD_CHECK", json.dumps(out), flush=True)
    spark.stop()
    # Matrice de confusion identique exigée ; les AUC de BinaryClassificationEvaluator regroupent les scores par
    # paliers selon le partitionnement, d'où un écart possible de l'ordre de 1e-5 (8,9e-6 mesuré le 2026-12-14).
    if not same_cm or out["max_abs_metric_diff"] > 1e-4:
        raise SystemExit("Résultats différents après rechargement depuis le registry")


if __name__ == "__main__":
    main()
