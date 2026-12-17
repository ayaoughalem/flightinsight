"""Benchmark RDD vs DataFrame vs Spark SQL (meme calcul : retard moyen par compagnie)."""
from __future__ import annotations

import statistics
import time

from pyspark.sql import functions as F

import config


def _time(fn, repeat: int = 3):
    ts, res = [], None
    for _ in range(repeat):
        t0 = time.perf_counter()
        res = fn()
        ts.append(time.perf_counter() - t0)
    return statistics.median(ts), res


def run(spark, repeat: int = 3) -> dict:
    df = (spark.read.parquet(config.processed("flights"))
          .filter((F.col("CANCELLED") == 0) & F.col("ARRIVAL_DELAY").isNotNull())
          .select("AIRLINE", "ARRIVAL_DELAY", "ORIGIN_AIRPORT"))
    df.cache().count()
    df.createOrReplaceTempView("bench_flights")
    out = {"rows": df.count(), "repeat": repeat, "tests": []}

    def rdd_reduce():
        r = df.rdd.map(lambda x: (x["AIRLINE"], (1, float(x["ARRIVAL_DELAY"])))).reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        return sorted((k, v[1] / v[0]) for k, v in r.collect())

    def rdd_group():
        r = df.rdd.map(lambda x: (x["AIRLINE"], float(x["ARRIVAL_DELAY"]))).groupByKey().mapValues(lambda v: sum(v) / len(v))
        return sorted(r.collect())

    def dataframe():
        return df.groupBy("AIRLINE").agg(F.avg("ARRIVAL_DELAY").alias("m")).orderBy("AIRLINE").collect()

    def sql():
        return spark.sql("SELECT AIRLINE, AVG(ARRIVAL_DELAY) m FROM bench_flights GROUP BY AIRLINE ORDER BY AIRLINE").collect()

    for name, fn, note in [
        ("RDD · reduceByKey", rdd_reduce, "agrégation locale (combiner) avant le shuffle"),
        ("RDD · groupByKey", rdd_group, "tout est envoyé au shuffle : à éviter"),
        ("DataFrame", dataframe, "optimiseur Catalyst + exécution Tungsten (JVM)"),
        ("Spark SQL", sql, "même plan optimisé que le DataFrame"),
    ]:
        t, _ = _time(fn, repeat)
        out["tests"].append({"name": name, "seconds": round(t, 4), "note": note})

    # lecture : Parquet (colonnaire) vs CSV (texte)
    csv_dir = config.RAW / "flights_sample"
    t_par, _ = _time(lambda: spark.read.parquet(config.processed("flights")).agg(F.avg("ARRIVAL_DELAY")).collect(), repeat)
    out["io"] = [{"name": "Parquet", "seconds": round(t_par, 4)}]
    if csv_dir.exists():
        t_csv, _ = _time(lambda: spark.read.option("header", True).option("inferSchema", True).csv(config.p(csv_dir))
                         .agg(F.avg("ARRIVAL_DELAY")).collect(), 2)
        out["io"].append({"name": "CSV (avec inferSchema)", "seconds": round(t_csv, 4)})

    # cache : meme requete avec / sans persistance
    raw = spark.read.parquet(config.processed("flights"))
    heavy = lambda d: d.groupBy("ORIGIN_AIRPORT", "AIRLINE").agg(F.avg("ARRIVAL_DELAY")).count()
    t_nc, _ = _time(lambda: heavy(raw), repeat)
    cached = raw.cache(); cached.count()
    t_c, _ = _time(lambda: heavy(cached), repeat)
    cached.unpersist()
    out["cache"] = [{"name": "Sans cache", "seconds": round(t_nc, 4)}, {"name": "Avec cache()", "seconds": round(t_c, 4)}]
    out["partitions"] = int(raw.rdd.getNumPartitions())
    df.unpersist()
    return out
