"""Évaluation (§ 5.5) : métriques MLlib, choix du seuil sur la validation, matrice de confusion, courbes ROC et PR."""
import json
import os
import tempfile

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from sklearn.metrics import precision_recall_curve, roc_curve  # noqa: E402

THRESHOLDS = [round(x, 2) for x in np.arange(0.05, 0.96, 0.01)]


def with_p(pred: DataFrame) -> DataFrame:
    return pred.withColumn("p_suspect", vector_to_array("probability")[1])


def choose_threshold(pred: DataFrame) -> tuple[float, float]:
    """Seuil qui maximise le F1 de la classe suspecte (calculé sur les probabilités de validation)."""
    pdf = pred.select("p_suspect", "label").toPandas()
    p, y = pdf.p_suspect.to_numpy(), pdf.label.to_numpy()
    best = (0.5, -1.0)
    for t in THRESHOLDS:
        yhat = p >= t
        tp = int(((yhat == 1) & (y == 1)).sum()); fp = int(((yhat == 1) & (y == 0)).sum()); fn = int(((yhat == 0) & (y == 1)).sum())
        f1 = 2 * tp / (2 * tp + fp + fn) if tp else 0.0
        if f1 > best[1]:
            best = (t, f1)
    return best


def metrics_at(pred: DataFrame, threshold: float) -> dict:
    """Six métriques du § 5.5 avec les évaluateurs MLlib, au seuil donné, plus la matrice de confusion."""
    d = pred.withColumn("pred_t", (F.col("p_suspect") >= threshold).cast("double")).withColumn("label_d", F.col("label").cast("double")).cache()
    mc = lambda m: MulticlassClassificationEvaluator(labelCol="label_d", predictionCol="pred_t", metricName=m, metricLabel=1.0).evaluate(d)  # noqa: E731
    bc = lambda m: BinaryClassificationEvaluator(labelCol="label_d", rawPredictionCol="p_suspect", metricName=m).evaluate(d)  # noqa: E731
    cm = {f"{int(r.label_d)}_{int(r.pred_t)}": r["count"] for r in d.groupBy("label_d", "pred_t").count().collect()}
    out = {"accuracy": MulticlassClassificationEvaluator(labelCol="label_d", predictionCol="pred_t", metricName="accuracy").evaluate(d),
           "precision": mc("precisionByLabel"), "recall": mc("recallByLabel"), "f1": mc("fMeasureByLabel"),
           "auc_roc": bc("areaUnderROC"), "auc_pr": bc("areaUnderPR"), "threshold": threshold, "n": d.count(),
           "confusion": {"tn": cm.get("0_0", 0), "fp": cm.get("0_1", 0), "fn": cm.get("1_0", 0), "tp": cm.get("1_1", 0)}}
    d.unpersist()
    return out


def log_artifacts(mlflow, pred: DataFrame, m: dict, prefix: str) -> None:
    """Matrice de confusion (PNG + JSON), courbes ROC et PR (PNG)."""
    pdf = pred.select("p_suspect", "label").toPandas()
    with tempfile.TemporaryDirectory() as tmp:
        cm = m["confusion"]
        json.dump({**cm, "threshold": m["threshold"]}, open(os.path.join(tmp, f"{prefix}_confusion_matrix.json"), "w"), indent=2)
        fig, ax = plt.subplots(figsize=(4, 4))
        arr = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]])
        ax.imshow(arr, cmap="Blues")
        for (i, j), v in np.ndenumerate(arr):
            ax.text(j, i, str(v), ha="center", va="center")
        ax.set_xticks([0, 1], ["prédit OR", "prédit CG"]); ax.set_yticks([0, 1], ["réel OR", "réel CG"])
        ax.set_title(f"{prefix} (seuil {m['threshold']})")
        fig.tight_layout(); fig.savefig(os.path.join(tmp, f"{prefix}_confusion_matrix.png")); plt.close(fig)
        fpr, tpr, _ = roc_curve(pdf.label, pdf.p_suspect)
        prec, rec, _ = precision_recall_curve(pdf.label, pdf.p_suspect)
        for name, (x, y, xl, yl, val) in {"roc": (fpr, tpr, "FPR", "TPR", m["auc_roc"]),
                                          "pr": (rec, prec, "Recall", "Precision", m["auc_pr"])}.items():
            fig, ax = plt.subplots(figsize=(4, 4))
            ax.plot(x, y); ax.set_xlabel(xl); ax.set_ylabel(yl); ax.set_title(f"{prefix} {name.upper()} (aire {val:.4f})")
            fig.tight_layout(); fig.savefig(os.path.join(tmp, f"{prefix}_{name}_curve.png")); plt.close(fig)
        mlflow.log_artifacts(tmp, artifact_path="evaluation")


def flat(m: dict, prefix: str) -> dict:
    out = {f"{prefix}_{k}": v for k, v in m.items() if isinstance(v, (int, float))}
    out.update({f"{prefix}_cm_{k}": v for k, v in m.get("confusion", {}).items()})
    return out
