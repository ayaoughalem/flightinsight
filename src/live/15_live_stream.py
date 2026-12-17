"""Spark Structured Streaming : traitement continu des positions d'avions deposees par 14_live_ingest.py.

Deux requetes en parallele :
  1) KPI par micro-lot (foreachBatch) : avions suivis, en vol, vitesse/altitude moyennes + ALERTES
     (squawk d'urgence 7500/7600/7700, descente tres rapide a basse altitude) -> Parquet ;
  2) Agregation A ETAT sur fenetres de 30 s avec watermark (nombre d'avions et vitesse moyenne par pays) -> Parquet.

Les sorties (data/stream/output/*) sont lues en direct par la page "Streaming Spark" de l'application.
Usage : python src/live/15_live_stream.py [--trigger 10] [--max-seconds 0]
"""
import argparse
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, StringType, StructField, StructType)

import config
from utils.spark_session import get_spark

SCHEMA = StructType([
    StructField("icao24", StringType()), StructField("callsign", StringType()), StructField("country", StringType()),
    StructField("lon", DoubleType()), StructField("lat", DoubleType()), StructField("alt_ft", DoubleType()),
    StructField("on_ground", BooleanType()), StructField("speed_kmh", DoubleType()), StructField("track", DoubleType()),
    StructField("vrate_ms", DoubleType()), StructField("squawk", StringType()), StructField("airline", StringType()),
    StructField("airline_iata", StringType()), StructField("phase", StringType()), StructField("ingest_ts", StringType()),
    StructField("source", StringType()), StructField("region", StringType()),
])
OUT = config.STREAM_OUT


def append_parquet(pdf: pd.DataFrame, name: str, keep_last: int = 600):
    path = OUT / f"{name}.parquet"
    if path.exists():
        try:
            pdf = pd.concat([pd.read_parquet(path), pdf], ignore_index=True).tail(keep_last)
        except Exception:
            pass
    tmp = OUT / f".{name}.tmp"
    pdf.to_parquet(tmp, index=False)
    tmp.replace(path)


def write_atomic(pdf: pd.DataFrame, name: str):
    tmp = OUT / f".{name}.tmp"
    pdf.to_parquet(tmp, index=False)
    tmp.replace(OUT / f"{name}.parquet")


def process_batch(batch_df, batch_id):
    """Appele par Spark pour chaque micro-lot (DataFrame statique) : KPI + alertes + snapshot courant."""
    if batch_df.isEmpty():
        return
    now = pd.Timestamp.utcnow().tz_localize(None)
    k = batch_df.agg(
        F.count("*").alias("n_records"),
        F.countDistinct("icao24").alias("n_aircraft"),
        F.sum(F.when(~F.col("on_ground"), 1).otherwise(0)).alias("n_airborne"),
        F.avg(F.when(~F.col("on_ground"), F.col("speed_kmh"))).alias("avg_speed_kmh"),
        F.avg(F.when(~F.col("on_ground"), F.col("alt_ft"))).alias("avg_alt_ft"),
        F.max("source").alias("source"), F.max("region").alias("region"),
    ).toPandas()
    alerts = batch_df.filter(
        F.col("squawk").isin("7500", "7600", "7700")
        | ((F.col("vrate_ms") < -15) & (F.col("alt_ft") < 10000) & (~F.col("on_ground")))
    ).withColumn("reason", F.when(F.col("squawk") == "7700", "Urgence générale (squawk 7700)")
                 .when(F.col("squawk") == "7600", "Panne radio (squawk 7600)")
                 .when(F.col("squawk") == "7500", "Détournement (squawk 7500)")
                 .otherwise("Descente très rapide à basse altitude")).select(
        "callsign", "airline", "country", "alt_ft", "speed_kmh", "vrate_ms", "squawk", "reason", "lat", "lon").toPandas()
    k["batch_id"] = int(batch_id); k["ts"] = now; k["n_alerts"] = int(len(alerts))
    append_parquet(k, "kpis")
    if len(alerts):
        alerts["batch_id"] = int(batch_id); alerts["ts"] = now
        append_parquet(alerts, "alerts", keep_last=300)
    # photo du dernier lot : position la plus recente de chaque avion (fonction fenetre)
    from pyspark.sql import Window
    w = Window.partitionBy("icao24").orderBy(F.col("ingest_ts").desc())
    last = batch_df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn").toPandas()
    write_atomic(last, "latest")
    print(f"[stream] lot {batch_id} : {int(k['n_aircraft'][0])} avions, {len(alerts)} alertes", flush=True)


def process_windows(batch_df, batch_id):
    """Les fenetres mises a jour (mode update) sont fusionnees dans un fichier Parquet (upsert)."""
    if batch_df.isEmpty():
        return
    new = batch_df.select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                          "country", "n_aircraft", "avg_speed_kmh").toPandas()
    path = OUT / "windows.parquet"
    if path.exists():
        try:
            old = pd.read_parquet(path)
            key = ["window_start", "country"]
            old = old.merge(new[key], on=key, how="left", indicator=True)
            old = old[old["_merge"] == "left_only"].drop(columns="_merge")
            new = pd.concat([old, new], ignore_index=True)
        except Exception:
            pass
    cutoff = pd.Timestamp.utcnow().tz_localize(None) - pd.Timedelta(minutes=30)
    new = new[new["window_start"] > cutoff]
    write_atomic(new.sort_values(["window_start", "n_aircraft"], ascending=[True, False]), "windows")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", type=int, default=10, help="secondes entre deux micro-lots")
    ap.add_argument("--max-seconds", type=int, default=0, help="0 = jusqu'au fichier STOP")
    args = ap.parse_args()

    spark = get_spark("FlightInsight_LiveStream", shuffle_partitions=4, memory="1g")
    stop = config.STREAM / "STOP"
    stop.unlink(missing_ok=True)
    for f in OUT.glob("*.parquet"):
        f.unlink()
    shutil.rmtree(config.STREAM_CKPT, ignore_errors=True)  # session neuve : pas de reprise d'un ancien etat

    raw = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 3)
           .json(config.p(config.STREAM_IN)))
    events = raw.withColumn("event_time", F.to_timestamp("ingest_ts"))

    q1 = (events.writeStream.foreachBatch(process_batch)
          .option("checkpointLocation", config.p(config.STREAM_CKPT / "kpis"))
          .trigger(processingTime=f"{args.trigger} seconds").start())

    windowed = (events.filter(~F.col("on_ground"))
                .withWatermark("event_time", "30 seconds")
                .groupBy(F.window("event_time", "30 seconds"), "country")
                .agg(F.approx_count_distinct("icao24").alias("n_aircraft"), F.avg("speed_kmh").alias("avg_speed_kmh")))
    q2 = (windowed.writeStream.outputMode("update").foreachBatch(process_windows)
          .option("checkpointLocation", config.p(config.STREAM_CKPT / "windows"))
          .trigger(processingTime=f"{args.trigger} seconds").start())

    print(f"[stream] Structured Streaming demarre (micro-lot toutes les {args.trigger}s) - dossier surveille : "
          f"{config.STREAM_IN}", flush=True)
    t0 = time.time()
    try:
        while not stop.exists() and (not args.max_seconds or time.time() - t0 < args.max_seconds):
            if not (q1.isActive and q2.isActive):
                break
            time.sleep(1)
    finally:
        for q in spark.streams.active:
            q.stop()
        spark.stop()
        print("[stream] arrete", flush=True)


if __name__ == "__main__":
    main()
