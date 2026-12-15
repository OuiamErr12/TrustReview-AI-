"""Fonction de scoring commune au batch et au streaming (contrat C3) :

    score(df: DataFrame, model) -> DataFrame   # ajoute p_suspect (0-1), is_suspect_ml et model_version

`model` est un ChampionModel chargé depuis le Model Registry MLflow (models:/trustreview-classifier@champion)
ou, tant qu'aucun modèle n'est enregistré, un DummyModel (score sans valeur prédictive, version 0).
Entrées attendues : review_id, text_clean, rating, category.
"""
import os
import time

from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MODEL_NAME = "trustreview-classifier"
DFS_TMP = "/lakehouse/_mlflow_tmp"     # volume partagé : les exécuteurs lisent le modèle copié ici


class DummyModel:
    """Modèle factice (phases 3 à 5) : score pseudo-aléatoire déterministe par review_id."""
    version = 0
    threshold = 0.5

    def transform(self, df: DataFrame) -> DataFrame:
        key = F.coalesce(F.col("review_id"), F.lit(""))
        return df.withColumn("p_suspect", (F.abs(F.hash(key)) % 1000) / F.lit(1000.0))


class ChampionModel:
    def __init__(self, pipeline_model, version: int, threshold: float):
        self.pipeline_model, self.version, self.threshold = pipeline_model, int(version), float(threshold)

    def transform(self, df: DataFrame) -> DataFrame:
        cols = df.columns
        out = self.pipeline_model.transform(df)
        return out.select(*cols, vector_to_array("probability")[1].alias("p_suspect"))


def score(df: DataFrame, model) -> DataFrame:
    out = model.transform(df)
    return (out.withColumn("is_suspect_ml", F.col("p_suspect") >= F.lit(float(model.threshold)))
               .withColumn("model_version", F.lit(int(model.version)).cast("int")))


def load_champion(alias: str = "champion"):
    """Renvoie (ChampionModel, version) ou (DummyModel, 0) si l'alias n'existe pas encore."""
    import mlflow
    from mlflow.tracking import MlflowClient
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    client = MlflowClient()
    try:
        mv = client.get_model_version_by_alias(MODEL_NAME, alias)
    except Exception:
        return DummyModel(), 0
    # Le modèle est téléchargé dans le volume partagé : mlflow.spark.load_model("models:/...") le mettrait dans le
    # /tmp local du driver, invisible des exécuteurs (FileNotFoundException sur spark-worker, 2026-12-14).
    from pyspark.ml import PipelineModel
    dst = os.path.join(DFS_TMP, "registry", f"v{mv.version}")
    if not os.path.isdir(os.path.join(dst, "sparkml")):
        os.makedirs(dst, exist_ok=True)
        mlflow.artifacts.download_artifacts(artifact_uri=f"models:/{MODEL_NAME}/{mv.version}", dst_path=dst)
    pm = PipelineModel.load("file://" + os.path.join(dst, "sparkml"))
    threshold = float(client.get_run(mv.run_id).data.params.get("threshold", 0.5))
    return ChampionModel(pm, int(mv.version), threshold), int(mv.version)


class ModelHolder:
    """Garde le modèle en mémoire et vérifie périodiquement si l'alias champion a changé (rechargement à chaud)."""

    def __init__(self, spark, check_every_s: int = 600):
        self.check_every_s, self.checked_at = check_every_s, 0.0
        self.model, self.version = DummyModel(), -1

    def get(self):
        if time.time() - self.checked_at >= self.check_every_s or self.version < 0:
            self.checked_at = time.time()
            try:
                from mlflow.tracking import MlflowClient
                import mlflow
                mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
                current = int(MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion").version)
            except Exception:
                current = 0
            if current != self.version:
                self.model, self.version = load_champion() if current else (DummyModel(), 0)
                print(f"Modèle de scoring chargé : version {self.version}", flush=True)
        return self.model
