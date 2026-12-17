"""MLlib non supervise : segmentation des aeroports par K-Means (profil d'exploitation).

Chaque aeroport est decrit par : volume (log), retard moyen au depart, part de vols en retard >= 15 min,
taux d'annulation, temps de roulage au decollage (taxi-out), distance moyenne des vols.
Le nombre de clusters k est choisi automatiquement par le score de silhouette.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

import config
from utils.spark_session import get_spark

FEATS = ["log_volume", "avg_dep_delay", "late_rate", "cancel_rate", "avg_taxi_out", "avg_distance"]


def main():
    spark = get_spark("FlightInsight_KMeans")
    flights = spark.read.parquet(config.processed("flights")).filter(F.length("ORIGIN_AIRPORT") == 3)
    airports = spark.read.parquet(config.processed("airports"))

    prof = (
        flights.groupBy("ORIGIN_AIRPORT")
        .agg(
            F.count("*").alias("n_flights"),
            F.avg("DEPARTURE_DELAY").alias("avg_dep_delay"),
            F.avg(F.when(F.col("ARRIVAL_DELAY") >= config.DELAY_THRESHOLD, 1.0).otherwise(0.0)).alias("late_rate"),
            F.avg(F.col("CANCELLED").cast("double")).alias("cancel_rate"),
            F.avg("TAXI_OUT").alias("avg_taxi_out"),
            F.avg("DISTANCE").alias("avg_distance"),
        )
        .filter(F.col("n_flights") >= 300)
        .withColumn("log_volume", F.log10("n_flights"))
        .dropna()
    )
    asm = VectorAssembler(inputCols=FEATS, outputCol="raw")
    scl = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    prep = Pipeline(stages=[asm, scl]).fit(prof)
    data = prep.transform(prof).cache()
    print(f"Aeroports retenus (>=300 vols) : {data.count()}")

    evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
    scores, models = {}, {}
    for k in range(3, 8):
        m = KMeans(k=k, seed=7, maxIter=60, featuresCol="features").fit(data)
        scores[k] = float(evaluator.evaluate(m.transform(data)))
        models[k] = m
        print(f"  k={k} silhouette={scores[k]:.3f}")
    # compromis : on prefere k entre 4 et 6 (lisible) avec la meilleure silhouette
    best_k = max((k for k in scores if 4 <= k <= 6), key=lambda k: scores[k])
    pred = models[best_k].transform(data).withColumnRenamed("prediction", "cluster")

    pdf = (pred.drop("raw", "features")
           .join(airports.select(F.col("IATA_CODE").alias("ORIGIN_AIRPORT"), "AIRPORT", "CITY", "STATE", "LATITUDE", "LONGITUDE"),
                 "ORIGIN_AIRPORT", "left")
           .toPandas())

    # nommage automatique des clusters d'apres leurs caracteristiques moyennes
    cl = pdf.groupby("cluster").agg(vol=("n_flights", "mean"), late=("late_rate", "mean"), n=("n_flights", "size"))
    names, left = {}, set(cl.index)
    hub = cl["vol"].idxmax(); names[hub] = "Grands hubs"; left.discard(hub)
    if left:
        w = cl.loc[list(left), "late"].idxmax(); names[w] = "Sous tension (retards élevés)"; left.discard(w)
    if left:
        g = cl.loc[list(left), "late"].idxmin(); names[g] = "Petits aéroports très fluides"; left.discard(g)
    for c in sorted(left, key=lambda c: -cl.loc[c, "vol"]):
        base = "Aéroports moyens, plutôt ponctuels" if cl.loc[c, "vol"] > 2000 else "Aéroports régionaux"
        names[c] = base if base not in names.values() else f"{base} ({c})"
    pdf["cluster_name"] = pdf["cluster"].map(names)
    pdf.to_parquet(config.RES_ML / "airport_clusters.parquet", index=False)
    summary = (pdf.groupby("cluster_name")
               .agg(aeroports=("ORIGIN_AIRPORT", "size"), vols_moyens=("n_flights", "mean"),
                    retard_depart_moyen=("avg_dep_delay", "mean"), taux_retard=("late_rate", "mean"),
                    taux_annulation=("cancel_rate", "mean")).round(3).reset_index())
    (config.RES_ML / "clustering.json").write_text(json.dumps(
        {"k": best_k, "silhouette": scores, "summary": summary.to_dict("records")}, indent=1))
    print(summary.to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
