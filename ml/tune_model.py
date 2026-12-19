"""Lot 2 (reglage) - Recherche d'hyperparametres pour le modele ET0 J+1.

Principe
  * recherche ALEATOIRE dans une grille (RandomForest et GBT), n_iter essais par famille ;
  * chaque essai est entraine sur `train` (2015-2023) et note sur `val` (2024) :
    decoupage CHRONOLOGIQUE, donc pas de validation croisee aleatoire (elle melangerait
    passe et futur et donnerait des scores trop optimistes) ;
  * le meilleur essai (RMSE val) est reentraine sur train+val, puis evalue UNE SEULE FOIS
    sur `test` (2025) ;
  * le modele est sauvegarde dans un dossier A PART (model_et0_tuned) : model_et0, utilise
    par le lot 4, n'est pas ecrase. Pour l'utiliser : predict_stream.py --model <chemin>.

Memes variables que ml/train_model.py : le contrat de donnees du streaming ne change pas.
Lancement : voir ml/run_tune.sh
"""
import argparse
import json
import os
import random
import time

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = os.getenv("HDFS_URI", "hdfs://namenode:8020")

# A garder identique a ml/train_model.py
FEATURES = ["lat", "lon", "temp_moy", "temp_min", "temp_max", "humidite_moy",
            "vent_moy", "vent_max", "rayonnement_moy", "pluie_jour", "et0_jour",
            "mois", "jour_annee", "doy_sin", "doy_cos"]
LABEL = "et0_j_plus_1"

GRIDS = {
    "random_forest": {
        "numTrees": [50, 100, 200, 300],
        "maxDepth": [6, 8, 10, 12],
        "minInstancesPerNode": [1, 5, 10, 20],
        "featureSubsetStrategy": ["onethird", "sqrt", "0.7", "all"],
        "subsamplingRate": [0.7, 0.85, 1.0],
    },
    "gbt": {
        "maxIter": [50, 100, 200],
        "maxDepth": [3, 4, 5, 6],
        "stepSize": [0.03, 0.05, 0.1, 0.2],
        "subsamplingRate": [0.6, 0.8, 1.0],
        "minInstancesPerNode": [1, 5, 10, 20],
    },
}
BASELINE = {"family": "random_forest", "params": {"numTrees": 80, "maxDepth": 10}}  # reglage actuel


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--input", default=f"{HDFS}/data/meteo/ml/dataset_journalier")
    p.add_argument("--model-out", default=f"{HDFS}/data/meteo/ml/model_et0_tuned")
    p.add_argument("--results-out", default=f"{HDFS}/data/meteo/ml/resultats_tuning")
    p.add_argument("--n-iter", type=int, default=15, help="essais par famille de modele")
    p.add_argument("--families", default="random_forest,gbt")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--no-save", action="store_true", help="ne reentraine/sauvegarde pas")
    return p.parse_args()


def estimator(family, params, seed):
    cls = RandomForestRegressor if family == "random_forest" else GBTRegressor
    return cls(featuresCol="features", labelCol=LABEL, predictionCol="prediction",
               seed=seed, **params)


def score(df):
    return {m: RegressionEvaluator(labelCol=LABEL, predictionCol="prediction",
                                   metricName=m).evaluate(df) for m in ("mae", "rmse", "r2")}


def sample_trials(families, n_iter, seed):
    rng = random.Random(seed)
    trials = []
    for fam in families:
        grid, seen = GRIDS[fam], set()
        space = 1
        for v in grid.values():
            space *= len(v)
        while len(seen) < min(n_iter, space):
            combo = tuple(rng.choice(v) for v in grid.values())
            if combo not in seen:
                seen.add(combo)
                trials.append({"family": fam, "params": dict(zip(grid.keys(), combo))})
    return trials


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("lot2_tune_model").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    data = spark.read.parquet(args.input)
    asm = VectorAssembler(inputCols=FEATURES, outputCol="features", handleInvalid="error")
    # le VectorAssembler est applique une seule fois : seul l'estimateur est reentraine
    train = asm.transform(data.filter(F.col("split") == "train")).cache()
    val = asm.transform(data.filter(F.col("split") == "val")).cache()
    print(f"[1] train={train.count()} val={val.count()} | {len(FEATURES)} variables", flush=True)

    trials = [BASELINE] + sample_trials(args.families.split(","), args.n_iter, args.seed)
    print(f"[2] {len(trials)} essais (le 1er = reglage actuel de train_model.py)\n", flush=True)

    results = []
    for i, t in enumerate(trials):
        t0 = time.time()
        model = estimator(t["family"], t["params"], args.seed).fit(train)
        r_val, r_tr = score(model.transform(val)), score(model.transform(train))
        results.append({**t, "val": r_val, "train_rmse": r_tr["rmse"],
                        "secondes": round(time.time() - t0, 1)})
        print(f"  essai {i:>2} {t['family']:<14} val RMSE={r_val['rmse']:.4f} "
              f"MAE={r_val['mae']:.4f} R2={r_val['r2']:.4f} | train RMSE={r_tr['rmse']:.4f} "
              f"| {results[-1]['secondes']}s | {t['params']}", flush=True)

    ranked = sorted(results, key=lambda r: r["val"]["rmse"])
    base = results[0]
    print("\n[3] Top 5 (RMSE validation 2024, mm/jour)")
    for r in ranked[:5]:
        gap = r["val"]["rmse"] - r["train_rmse"]
        print(f"  {r['val']['rmse']:.4f}  MAE={r['val']['mae']:.4f}  R2={r['val']['r2']:.4f}  "
              f"ecart val-train={gap:+.3f}  {r['family']} {r['params']}")
    best = ranked[0]
    gain = 100 * (base["val"]["rmse"] - best["val"]["rmse"]) / base["val"]["rmse"]
    print(f"\n    Reglage actuel : RMSE val={base['val']['rmse']:.4f} | meilleur : "
          f"{best['val']['rmse']:.4f} ({gain:+.2f} %)")
    if best is base:
        print("    Le reglage actuel reste le meilleur : le modele est deja pres de son optimum.")

    final_info = {}
    if not args.no_save:
        full = data.filter(F.col("split").isin("train", "val"))
        test = data.filter(F.col("split") == "test")
        pipe = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features",
                                                handleInvalid="error"),
                                estimator(best["family"], best["params"], args.seed)])
        final = pipe.fit(full)
        final_test = score(final.transform(test))
        print(f"\n[4] Modele final (train+val) sur test 2025 (mesure unique) : "
              f"MAE={final_test['mae']:.4f} RMSE={final_test['rmse']:.4f} R2={final_test['r2']:.4f}")
        final.write().overwrite().save(args.model_out)
        check = score(PipelineModel.load(args.model_out).transform(test))
        print(f"[5] Sauvegarde -> {args.model_out} | rechargement identique : "
              f"{abs(check['rmse'] - final_test['rmse']) < 1e-9}")
        final_info = {"test": final_test, "model_path": args.model_out}

    out = {"meilleur": best, "reglage_actuel": base, "essais": ranked, **final_info}
    spark.createDataFrame([(json.dumps(out),)], ["json"]).coalesce(1) \
         .write.mode("overwrite").text(args.results_out)
    print(f"[6] Resultats -> {args.results_out}")
    spark.stop()


if __name__ == "__main__":
    main()
