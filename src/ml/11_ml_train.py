"""MLlib : entrainement, comparaison et sauvegarde des modeles de prediction des retards.

  Classification (vol en retard >= 15 min ?)  : LogisticRegression, RandomForest, GBT
  Regression     (combien de minutes ?)        : LinearRegression, RandomForest, GBT
  Deux scenarios : "pre" (avant depart) et "post" (retard au depart connu).

Usage :  python src/ml/11_ml_train.py            (complet, ~5-10 min)
         python src/ml/11_ml_train.py --fast     (40 % des donnees, test rapide)
Sorties : models/*  et  results/ml/*.json
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

import config
from utils import ml_features as mf
from utils.spark_session import get_spark


# ------------------------------------------------------------------ metriques "maison" (numpy)
def roc_points(y, p, n=80):
    order = np.argsort(-p)
    y = y[order]
    tp, fp = np.cumsum(y), np.cumsum(1 - y)
    tpr, fpr = tp / max(tp[-1], 1), fp / max(fp[-1], 1)
    idx = np.unique(np.linspace(0, len(y) - 1, n).astype(int))
    return [[0.0, 0.0]] + [[round(float(fpr[i]), 4), round(float(tpr[i]), 4)] for i in idx]


def confusion(y, p, thr):
    pred = (p >= thr).astype(int)
    tp = int(((pred == 1) & (y == 1)).sum()); fp = int(((pred == 1) & (y == 0)).sum())
    fn = int(((pred == 0) & (y == 1)).sum()); tn = int(((pred == 0) & (y == 0)).sum())
    prec = tp / max(tp + fp, 1); rec = tp / max(tp + fn, 1)
    f1 = 2 * prec * rec / max(prec + rec, 1e-9)
    return dict(tp=tp, fp=fp, fn=fn, tn=tn, precision=prec, recall=rec, f1=f1, accuracy=(tp + tn) / len(y))


def best_threshold(y, p):
    grid = np.arange(0.05, 0.85, 0.01)
    return float(max(grid, key=lambda t: confusion(y, p, t)["f1"]))


def scores(df):
    pdf = df.select("LABEL", vector_to_array("probability")[1].alias("p")).toPandas()
    return pdf["LABEL"].to_numpy(), pdf["p"].to_numpy()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fast", action="store_true", help="utilise 40 %% des donnees")
    args = ap.parse_args()

    spark = get_spark("FlightInsight_ML", shuffle_partitions=16, memory="4g")
    df = mf.load_ml_dataframe(spark)
    if args.fast:
        df = df.sample(0.4, seed=1)
    train, val, test = df.randomSplit([0.7, 0.15, 0.15], seed=42)

    log("Calcul des encodages (jeu d'entrainement uniquement)...")
    enc = mf.fit_encodings(train)
    mf.save_encodings(enc)
    tr = mf.apply_encodings(spark, train, enc).cache()
    va = mf.apply_encodings(spark, val, enc).cache()
    te = mf.apply_encodings(spark, test, enc).cache()
    n_tr, n_va, n_te = tr.count(), va.count(), te.count()
    pos_rate = float(tr.agg(F.avg("LABEL")).first()[0])
    log(f"train={n_tr:,} val={n_va:,} test={n_te:,} | taux de retards>=15min (train) = {pos_rate:.1%}")

    auc_eval = BinaryClassificationEvaluator(labelCol="LABEL", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    pr_eval = BinaryClassificationEvaluator(labelCol="LABEL", rawPredictionCol="rawPrediction", metricName="areaUnderPR")

    out = {"dataset": {"train": n_tr, "val": n_va, "test": n_te, "positive_rate": pos_rate,
                       "threshold_minutes": config.DELAY_THRESHOLD, "features": len(mf.BASE_FEATURES)},
           "classification": {}, "regression": {}}

    # ------------------------------------------------------------------ CLASSIFICATION
    for scenario, kinds in (("pre", ["lr", "rf", "gbt"]), ("post", ["gbt"])):
        res = {"models": {}}
        fitted = {}
        for kind in kinds:
            t0 = time.time()
            log(f"[classification/{scenario}] entrainement {kind} ...")
            model = mf.build_pipeline(kind, scenario, "classification").fit(tr)
            fitted[kind] = model
            pv = model.transform(va)
            pt = model.transform(te).cache()
            yv, sv = scores(pv)
            thr = best_threshold(yv, sv)  # seuil choisi sur la validation, jamais sur le test
            yt, st = scores(pt)
            m = confusion(yt, st, thr)
            m.update(threshold=thr, auc=auc_eval.evaluate(pt), auc_pr=pr_eval.evaluate(pt),
                     roc=roc_points(yt, st), train_seconds=round(time.time() - t0, 1))
            res["models"][kind] = m
            last = model.stages[-1]
            if hasattr(last, "featureImportances"):
                imp = last.featureImportances.toArray()
                names = mf.feature_names(model, scenario)
                top = sorted(zip(names, imp), key=lambda x: -x[1])[:15]
                m["importances"] = [[n, round(float(v), 4)] for n, v in top]
            log(f"    AUC={m['auc']:.4f} AUC-PR={m['auc_pr']:.4f} F1={m['f1']:.3f} (seuil {thr:.2f}) en {m['train_seconds']}s")
            pt.unpersist()
        best = max(res["models"], key=lambda k: res["models"][k]["auc"])
        res["best"] = best
        out["classification"][scenario] = res
        path = config.MODELS / f"classif_{scenario}"
        fitted[best].write().overwrite().save(config.p(path))
        (path / "meta.json").write_text(json.dumps({"kind": best, "threshold": res["models"][best]["threshold"]}))
        log(f"    meilleur modele ({scenario}) : {best} -> {path.name}")

    # ------------------------------------------------------------------ REGRESSION
    reg_eval = {m: RegressionEvaluator(labelCol="DELAY_CLIP", predictionCol="prediction", metricName=m)
                for m in ("rmse", "mae", "r2")}
    mean_clip = float(tr.agg(F.avg("DELAY_CLIP")).first()[0])
    base_rmse = float(te.select(F.sqrt(F.avg((F.col("DELAY_CLIP") - mean_clip) ** 2))).first()[0])
    for scenario, kinds in (("pre", ["lin", "gbt"]), ("post", ["lin", "gbt"])):
        res = {"models": {}, "baseline_rmse": base_rmse}
        fitted = {}
        for kind in kinds:
            t0 = time.time()
            log(f"[regression/{scenario}] entrainement {kind} ...")
            model = mf.build_pipeline(kind, scenario, "regression").fit(tr)
            fitted[kind] = model
            pt = model.transform(te).cache()
            r = {m: float(e.evaluate(pt)) for m, e in reg_eval.items()}
            r["train_seconds"] = round(time.time() - t0, 1)
            sample = pt.select("DELAY_CLIP", "prediction").sample(0.02, seed=3).limit(700).toPandas()
            r["sample"] = [[round(a, 1), round(b, 1)] for a, b in zip(sample["DELAY_CLIP"], sample["prediction"])]
            res["models"][kind] = r
            log(f"    RMSE={r['rmse']:.2f} MAE={r['mae']:.2f} R2={r['r2']:.3f} (reference sans modele : RMSE={base_rmse:.2f})")
            pt.unpersist()
        best = min(res["models"], key=lambda k: res["models"][k]["rmse"])
        res["best"] = best
        out["regression"][scenario] = res
        path = config.MODELS / f"regr_{scenario}"
        fitted[best].write().overwrite().save(config.p(path))
        (path / "meta.json").write_text(json.dumps({"kind": best}))

    (config.RES_ML / "metrics.json").write_text(json.dumps(out, indent=1))
    log(f"Termine -> {config.RES_ML / 'metrics.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
