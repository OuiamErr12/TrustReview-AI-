"""Entraînement et comparaison des modèles (§ 5), suivi MLflow, enregistrement dans le Model Registry.

Étapes :
 1. Données : silver.labelled_reviews ; dédoublonnage par empreinte du texte AVANT découpage.
 2. Découpage stratifié label x catégorie 70/15/15 (graine 42, hachage déterministe) ; contrôle d'absence
    d'empreinte commune entre entraînement et test ; textes CG du test exportés pour le générateur.
 3. Trois familles (LR, RF, NB) : TrainValidationSplit sur l'entraînement, un run MLflow imbriqué par combinaison ;
    métriques sur la validation au seuil choisi sur la validation ; artefacts.
 4. Références naïves, ablation, leave-one-category-out, variante déséquilibrée à 10 % avec pondération.
 5. Choix (§ 5.7), évaluation unique sur le test, enregistrement (alias challenger puis champion si le portail
    de qualité est franchi), contrôle « mêmes scores après rechargement depuis le registry ».

Usage : spark-submit --driver-memory 2g /opt/trustreview/ml/train.py [--skip-extras]
"""
import argparse
import csv
import json
import os
import time

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.spark import get_spark
from ml.evaluate import choose_threshold, flat, log_artifacts, metrics_at, with_p
from ml.pipelines import SEED, logistic, naive_bayes, random_forest
from ml.score import DFS_TMP, MODEL_NAME, load_champion

EXPERIMENT = "trustreview-classification"
INPUT_COLS = ["review_id", "text_clean", "rating", "category", "label", "text_hash"]


# --- 1-2. Données --------------------------------------------------------------------------------
def prepare(spark):
    raw = spark.table("silver.labelled_reviews")
    n_raw = raw.count()
    # Textes identiques après normalisation : une seule ligne ; si les étiquettes divergent, le texte est écarté
    by_hash = raw.groupBy("text_hash").agg(F.countDistinct("label").alias("n_labels"))
    w = Window.partitionBy("text_hash").orderBy("review_id")
    dedup = (raw.join(by_hash.where("n_labels = 1"), "text_hash", "left_semi")
             .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn"))
    u = (F.pmod(F.xxhash64(F.col("text_hash"), F.lit(SEED)), F.lit(1_000_000)) / 1_000_000.0)
    ranked = dedup.withColumn("_u", u).withColumn(
        "_pr", F.percent_rank().over(Window.partitionBy("label", "category").orderBy("_u", "text_hash")))
    split = ranked.withColumn("split", F.when(F.col("_pr") < 0.70, "train").when(F.col("_pr") < 0.85, "validation")
                              .otherwise("test")).select(*INPUT_COLS, "split").withColumn("w", F.lit(1.0)).cache()
    stats = {"n_labelled_raw": n_raw, "n_after_dedup": split.count(),
             "n_conflicting_label_hashes": by_hash.where("n_labels > 1").count()}
    for r in split.groupBy("split").agg(F.count("*").alias("n"), F.avg("label").alias("pos")).collect():
        stats[f"n_{r.split}"] = r.n
        stats[f"pos_rate_{r.split}"] = round(r.pos, 4)
    tr, te = split.where("split='train'").select("text_hash"), split.where("split='test'").select("text_hash")
    stats["hash_overlap_train_test"] = tr.join(te, "text_hash").count()
    stats["hash_overlap_train_validation"] = tr.join(split.where("split='validation'").select("text_hash"), "text_hash").count()
    return split, stats


def export_cg_test(split: DataFrame, path="/data/replay/cg_test.csv"):
    """Jeu de démonstration isolé (§ 5.3) : le générateur n'injecte que des avis CG du jeu de test."""
    rows = split.where("split='test' AND label=1").select("category", "rating", "text_clean").collect()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["category", "rating", "label", "text_"])
        for r in rows:
            wr.writerow([r.category, float(r.rating), "CG", r.text_clean])
    return len(rows)


# --- 3. Familles de modèles --------------------------------------------------------------------
def tune_and_eval(name, pipeline, estimator, grid, train, val, params_extra):
    """TVS sur l'entraînement (un run imbriqué par combinaison), puis seuil + métriques sur la validation."""
    t0 = time.time()
    tvs = TrainValidationSplit(estimator=pipeline, estimatorParamMaps=grid, trainRatio=0.8, seed=SEED, parallelism=1,
                               evaluator=BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR"))
    tvs_model = tvs.fit(train)
    for pm, metric in zip(grid, tvs_model.validationMetrics):
        with mlflow.start_run(run_name=f"{name}_combinaison", nested=True):
            mlflow.log_params({p.name: v for p, v in pm.items()})
            mlflow.log_metric("tvs_area_under_pr", metric)
    best_pm = grid[max(range(len(grid)), key=lambda i: tvs_model.validationMetrics[i])]
    model = tvs_model.bestModel
    pred = with_p(model.transform(val)).cache()
    t, _ = choose_threshold(pred)
    m = metrics_at(pred, t)
    t1 = time.time()
    scored = model.transform(val.limit(10000)).count()
    latency = time.time() - t1
    mlflow.log_params({**{f"best_{p.name}": v for p, v in best_pm.items()}, **params_extra, "threshold": t})
    mlflow.log_metrics({**flat(m, "val"), "train_seconds": round(t1 - t0, 1),
                        "scoring_seconds_for_val_rows": round(latency, 2), "scoring_rows": scored})
    log_artifacts(mlflow, pred, m, name)
    pred.unpersist()
    return model, m, {p.name: v for p, v in best_pm.items()}


def fit_eval(pipeline, train, val, label):
    model = pipeline.fit(train)
    pred = with_p(model.transform(val)).cache()
    t, _ = choose_threshold(pred)
    m = metrics_at(pred, t)
    pred.unpersist()
    print(label, json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items()}), flush=True)
    return model, m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-extras", action="store_true", help="sans ablation, LOCO ni variante déséquilibrée")
    a = ap.parse_args()
    spark = get_spark("trustreview-train", cores=3, extra={"spark.executor.memory": "2g"})
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment(EXPERIMENT)
    os.makedirs(DFS_TMP, exist_ok=True)
    results = {}

    split, stats = prepare(spark)
    assert stats["hash_overlap_train_test"] == 0, "empreinte commune entre entraînement et test"
    stats["n_cg_test_exported"] = export_cg_test(split)
    delta_version = spark.sql("DESCRIBE HISTORY silver.labelled_reviews").agg(F.max("version")).first()[0]
    train = split.where("split='train'").cache()
    val = split.where("split='validation'").cache()
    test = split.where("split='test'").cache()
    print("DONNEES", json.dumps(stats), flush=True)
    results["data"] = stats
    common_params = {"seed": SEED, "split": "70/15/15 stratifié label x catégorie",
                     "train_delta_table": "silver.labelled_reviews", "train_delta_version": delta_version,
                     "source_csv_sha256": "ea03422988824bc917b5f7217e3867e27b597c647d5261adfae73cd7a85e1e1a"}

    # 3. Trois familles
    candidates = {}
    for name, (pipe, est), grid_fn, extra in (
        ("logistic_regression", logistic("combined", 30000),
         lambda e: ParamGridBuilder().addGrid(e.regParam, [0.0, 0.01, 0.1]).addGrid(e.elasticNetParam, [0.0, 0.5]).build(),
         {"vocab_size": 30000, "features": "tfidf+style+categorie"}),
        ("random_forest", random_forest(5000),
         lambda e: ParamGridBuilder().addGrid(e.numTrees, [50, 100]).addGrid(e.maxDepth, [8, 12]).build(),
         {"vocab_size": 5000, "features": "tfidf+style+categorie"}),
        ("naive_bayes", naive_bayes(30000),
         lambda e: ParamGridBuilder().addGrid(e.smoothing, [0.5, 1.0]).build(),
         {"vocab_size": 30000, "features": "comptages de tokens"}),
    ):
        with mlflow.start_run(run_name=name) as run:
            mlflow.log_params({**common_params, **extra, "model": name})
            mlflow.log_metrics({k: v for k, v in stats.items() if isinstance(v, (int, float))})
            model, m, best = tune_and_eval(name, pipe, est, grid_fn(est), train, val, extra)
            candidates[name] = {"model": model, "metrics": m, "best_params": best, "run_id": run.info.run_id}
            results[name] = {"validation": m, "best_params": best}
            print(name, json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items()}), flush=True)

    # 4. Références et analyses complémentaires (sur la validation)
    with mlflow.start_run(run_name="references_et_analyses"):
        maj = train.agg(F.avg("label")).first()[0]
        maj_class = 1 if maj >= 0.5 else 0
        vpos = val.agg(F.sum("label"), F.count("*")).first()
        tp = vpos[0] if maj_class == 1 else 0
        maj_m = {"accuracy": (vpos[0] if maj_class else vpos[1] - vpos[0]) / vpos[1],
                 "precision": (tp / vpos[1]) if maj_class else 0.0, "recall": 1.0 if maj_class else 0.0}
        maj_m["f1"] = (2 * maj_m["precision"] * maj_m["recall"] / (maj_m["precision"] + maj_m["recall"])) if tp else 0.0
        results["baseline_majority"] = {"majority_class": maj_class, **maj_m}
        mlflow.log_metrics({f"baseline_majority_{k}": v for k, v in maj_m.items()})
        _, m_len = fit_eval(logistic("length")[0], train, val, "baseline_length")
        results["baseline_length"] = m_len
        mlflow.log_metrics(flat(m_len, "baseline_length"))
        lr_best = candidates["logistic_regression"]["best_params"]

        def lr_pipe(features):
            pipe, lr = logistic(features, 30000)
            lr.setRegParam(lr_best["regParam"]).setElasticNetParam(lr_best["elasticNetParam"])
            return pipe

        if not a.skip_extras:
            for feats in ("text", "style"):
                _, m = fit_eval(lr_pipe(feats), train, val, f"ablation_{feats}")
                results[f"ablation_{feats}"] = m
                mlflow.log_metrics(flat(m, f"ablation_{feats}"))
            results["ablation_combined"] = candidates["logistic_regression"]["metrics"]
            # Leave-one-category-out : entraînement sur 9 catégories, évaluation sur la validation de la 10e
            loco = {}
            for cat in sorted(r.category for r in train.select("category").distinct().collect()):
                _, m = fit_eval(lr_pipe("combined"), train.where(F.col("category") != cat),
                                val.where(F.col("category") == cat), f"loco_{cat}")
                loco[cat] = m
                mlflow.log_metrics({f"loco_{cat}_f1": m["f1"], f"loco_{cat}_auc_pr": m["auc_pr"]})
            results["loco"] = loco
            # Variante déséquilibrée : 10 % de classe suspecte dans l'entraînement et la validation
            def at_10pct(df, seed):
                neg = df.where("label=0")
                n_pos = int(neg.count() / 9)
                pos = df.where("label=1").orderBy(F.rand(seed)).limit(n_pos)
                return neg.unionByName(pos)
            tr10, va10 = at_10pct(train, SEED).cache(), at_10pct(val, SEED + 1).cache()
            n1, n0 = tr10.where("label=1").count(), tr10.where("label=0").count()
            w1, w0 = (n0 + n1) / (2.0 * n1), (n0 + n1) / (2.0 * n0)
            tr10w = tr10.withColumn("w", F.when(F.col("label") == 1, w1).otherwise(w0))
            _, m_unw = fit_eval(lr_pipe("combined"), tr10, va10, "imbalanced_10pct_sans_ponderation")
            _, m_w = fit_eval(lr_pipe("combined"), tr10w, va10, "imbalanced_10pct_avec_ponderation")
            results["imbalanced_10pct"] = {"train_pos": n1, "train_neg": n0, "w_pos": w1, "w_neg": w0,
                                           "sans_ponderation": m_unw, "avec_ponderation": m_w}
            mlflow.log_metrics({**flat(m_unw, "imb10_unweighted"), **flat(m_w, "imb10_weighted")})

    # 5. Choix du modèle final (§ 5.7) : F1 validation ; écart < 0,01 -> régression logistique préférée
    ranked = sorted(candidates, key=lambda n: (candidates[n]["metrics"]["f1"], candidates[n]["metrics"]["auc_pr"]), reverse=True)
    best = ranked[0]
    lr_f1 = candidates["logistic_regression"]["metrics"]["f1"]
    if best != "logistic_regression" and candidates[best]["metrics"]["f1"] - lr_f1 < 0.01:
        best = "logistic_regression"
    chosen = candidates[best]
    t = chosen["metrics"]["threshold"]
    test_pred = with_p(chosen["model"].transform(test)).cache()
    m_test = metrics_at(test_pred, t)      # seule utilisation du jeu de test
    floor = max(results["baseline_length"]["f1"], results["baseline_majority"]["f1"])
    results["final"] = {"model": best, "threshold": t, "test": m_test, "quality_floor_val_f1": floor}

    with mlflow.start_run(run_name=f"final_{best}") as run:
        mlflow.log_params({**common_params, "model": best, "threshold": t, "selection": "F1 validation (§ 5.7)",
                           **{f"best_{k}": v for k, v in chosen["best_params"].items()}})
        mlflow.log_metrics({**flat(chosen["metrics"], "val"), **flat(m_test, "test"), "quality_floor_val_f1": floor})
        log_artifacts(mlflow, test_pred, m_test, f"final_{best}_test")
        info = mlflow.spark.log_model(chosen["model"], artifact_path="model", registered_model_name=MODEL_NAME,
                                      dfs_tmpdir=DFS_TMP)
        final_run = run.info.run_id
    client = MlflowClient()
    version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL_NAME}'") if v.run_id == final_run)
    client.set_registered_model_alias(MODEL_NAME, "challenger", version)

    # Portail de qualité : battre le champion actuel sur le test figé et dépasser le plancher
    promote, reason = True, "aucun champion"
    try:
        champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
        champ_f1 = client.get_run(champ.run_id).data.metrics.get("test_f1", -1)
        promote, reason = m_test["f1"] > champ_f1, f"F1 test champion v{champ.version} = {champ_f1}"
    except Exception:
        pass
    promote = promote and chosen["metrics"]["f1"] > floor
    if promote:
        client.set_registered_model_alias(MODEL_NAME, "champion", version)
    results["registry"] = {"version": version, "challenger": True, "champion": promote, "reason": reason}

    # Contrôle : mêmes scores avant et après rechargement depuis le registry
    if promote:
        reloaded, _ = load_champion()
        sample = test.limit(2000)
        before = with_p(chosen["model"].transform(sample)).select("review_id", F.col("p_suspect").alias("p1"))
        after = reloaded.transform(sample.select("review_id", "text_clean", "rating", "category")).select("review_id", F.col("p_suspect").alias("p2"))
        diff = before.join(after, "review_id").agg(F.max(F.abs(F.col("p1") - F.col("p2"))).alias("d"), F.count("*").alias("n")).first()
        results["reload_check"] = {"rows": diff.n, "max_abs_diff": diff.d}
        with mlflow.start_run(run_id=final_run):
            mlflow.log_metrics({"reload_check_rows": diff.n, "reload_check_max_abs_diff": diff.d})

    def clean(o):
        if isinstance(o, dict):
            return {k: clean(v) for k, v in o.items()}
        return round(o, 6) if isinstance(o, float) else o
    json.dump(clean(results), open("/opt/trustreview/ml/last_results.json", "w"), indent=1)
    print("RESULTATS", json.dumps(clean(results)), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
