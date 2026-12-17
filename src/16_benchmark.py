"""Benchmark RDD vs DataFrame vs SQL (ligne de commande). Resultat : results/benchmark/benchmark.json"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config
from utils import bench
from utils.spark_session import get_spark

if __name__ == "__main__":
    spark = get_spark("FlightInsight_Benchmark")
    res = bench.run(spark)
    (config.RES_BENCH / "benchmark.json").write_text(json.dumps(res, indent=1))
    for t in res["tests"]:
        print(f"{t['name']:<22}{t['seconds']:>8.3f} s")
    print("IO   :", res["io"]); print("Cache:", res["cache"])
    spark.stop()
