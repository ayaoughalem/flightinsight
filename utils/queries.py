"""Requetes Spark (DataFrame API + Spark SQL) qui alimentent le dashboard. Chaque fonction retourne du pandas."""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import config

CAUSES = {
    "AIRLINE_DELAY": "Compagnie", "LATE_AIRCRAFT_DELAY": "Avion arrivé en retard (rotation)",
    "AIR_SYSTEM_DELAY": "Système aérien (trafic, ATC)", "WEATHER_DELAY": "Météo", "SECURITY_DELAY": "Sécurité",
}
CANCEL_REASONS = {"A": "Compagnie", "B": "Météo", "C": "Système aérien", "D": "Sécurité"}


def late_flag():
    """1.0 si le vol arrive avec >= 15 min de retard (cree a l'appel : Spark doit deja etre demarre)."""
    return F.when(F.col("ARRIVAL_DELAY") >= config.DELAY_THRESHOLD, 1.0).otherwise(0.0)


def read_tables(spark: SparkSession):
    flights = spark.read.parquet(config.processed("flights"))
    airlines = spark.read.parquet(config.processed("airlines")).withColumnRenamed("AIRLINE", "AIRLINE_NAME")
    airports = spark.read.parquet(config.processed("airports"))
    return flights, airlines, airports


def filt(flights: DataFrame, months=None, airlines=None) -> DataFrame:
    df = flights
    if months:
        df = df.filter(F.col("MONTH").isin([int(m) for m in months]))
    if airlines:
        df = df.filter(F.col("AIRLINE").isin(list(airlines)))
    return df


def realised(df: DataFrame) -> DataFrame:
    return df.filter((F.col("CANCELLED") == 0) & F.col("ARRIVAL_DELAY").isNotNull())


def kpis(df: DataFrame) -> dict:
    r = df.agg(
        F.count("*").alias("total"),
        F.sum("CANCELLED").alias("cancelled"),
        F.sum("DIVERTED").alias("diverted"),
        F.avg(F.when(F.col("CANCELLED") == 0, F.col("ARRIVAL_DELAY"))).alias("avg_arr"),
        F.avg(F.when(F.col("CANCELLED") == 0, F.col("DEPARTURE_DELAY"))).alias("avg_dep"),
        F.avg(F.when((F.col("CANCELLED") == 0) & F.col("ARRIVAL_DELAY").isNotNull(), late_flag())).alias("late_rate"),
        F.sum(F.when(F.col("ARRIVAL_DELAY") > 60, 1).otherwise(0)).alias("over60"),
        F.sum("DISTANCE").alias("km"),
    ).first()
    return {k: (float(v) if v is not None else 0.0) for k, v in r.asDict().items()}


def by_airline(df: DataFrame, airlines: DataFrame) -> pd.DataFrame:
    v = realised(df)
    agg = df.groupBy("AIRLINE").agg(F.count("*").alias("n_flights"), F.avg("CANCELLED").alias("cancel_rate"))
    q = v.groupBy("AIRLINE").agg(F.avg("ARRIVAL_DELAY").alias("avg_arr_delay"), F.avg("DEPARTURE_DELAY").alias("avg_dep_delay"),
                                 F.avg(late_flag()).alias("late_rate"))
    return (agg.join(q, "AIRLINE").join(airlines, agg["AIRLINE"] == airlines["IATA_CODE"], "left")
            .select("AIRLINE", "AIRLINE_NAME", "n_flights", "cancel_rate", "avg_arr_delay", "avg_dep_delay", "late_rate")
            .orderBy(F.desc("n_flights")).toPandas())


def by_month(df: DataFrame) -> pd.DataFrame:
    v = realised(df)
    return (v.groupBy("MONTH").agg(F.avg("ARRIVAL_DELAY").alias("avg_arr_delay"), F.avg(late_flag()).alias("late_rate"),
                                   F.count("*").alias("n_flights"))
            .join(df.groupBy("MONTH").agg(F.avg("CANCELLED").alias("cancel_rate")), "MONTH").orderBy("MONTH").toPandas())


def by_day(df: DataFrame) -> pd.DataFrame:
    v = realised(df)
    pdf = (v.groupBy("MONTH", "DAY").agg(F.avg("ARRIVAL_DELAY").alias("avg_arr_delay"), F.count("*").alias("n_flights"))
           .toPandas())
    pdf["date"] = pd.to_datetime(dict(year=2015, month=pdf["MONTH"], day=pdf["DAY"]), errors="coerce")
    return pdf.dropna(subset=["date"]).sort_values("date")


def by_airport(df: DataFrame, airports: DataFrame, min_n: int = 100) -> pd.DataFrame:
    d = df.filter(F.length("ORIGIN_AIRPORT") == 3)
    agg = (d.groupBy("ORIGIN_AIRPORT")
           .agg(F.count("*").alias("n_flights"), F.avg("DEPARTURE_DELAY").alias("avg_dep_delay"),
                F.avg(F.when(F.col("ARRIVAL_DELAY").isNotNull(), late_flag())).alias("late_rate"),
                F.avg("CANCELLED").alias("cancel_rate"), F.avg("TAXI_OUT").alias("avg_taxi_out"))
           .filter(F.col("n_flights") >= min_n))
    return (agg.join(airports, agg["ORIGIN_AIRPORT"] == airports["IATA_CODE"], "left")
            .select(F.col("ORIGIN_AIRPORT").alias("code"), "AIRPORT", "CITY", "STATE", "LATITUDE", "LONGITUDE",
                    "n_flights", "avg_dep_delay", "late_rate", "cancel_rate", "avg_taxi_out").toPandas())


def hour_dow(df: DataFrame) -> pd.DataFrame:
    v = (realised(df).withColumn("HOUR", F.least(F.lit(23), F.floor(F.col("SCHEDULED_DEPARTURE") / 100)))
         .filter(F.col("DEPARTURE_DELAY").isNotNull()))
    return (v.groupBy("DAY_OF_WEEK", "HOUR").agg(F.avg(late_flag()).alias("late_rate"), F.avg("DEPARTURE_DELAY").alias("avg_dep_delay"),
                                                 F.count("*").alias("n")).toPandas())


def causes(df: DataFrame) -> pd.DataFrame:
    exprs = [F.sum(c).alias(c) for c in CAUSES]
    r = df.agg(*exprs).first().asDict()
    return pd.DataFrame({"cause": [CAUSES[k] for k in CAUSES], "minutes": [float(r[k] or 0) for k in CAUSES]})


def cancel_reasons(df: DataFrame) -> pd.DataFrame:
    pdf = (df.filter(F.col("CANCELLATION_REASON").isNotNull()).groupBy("CANCELLATION_REASON")
           .agg(F.count("*").alias("n")).toPandas())
    pdf["cause"] = pdf["CANCELLATION_REASON"].map(CANCEL_REASONS)
    return pdf


def top_routes(df: DataFrame, airports: DataFrame, min_n: int = 30, limit: int = 15, by: str = "delay") -> pd.DataFrame:
    spark = df.sparkSession
    df.filter((F.length("ORIGIN_AIRPORT") == 3) & (F.length("DESTINATION_AIRPORT") == 3)) \
        .filter((F.col("CANCELLED") == 0) & F.col("ARRIVAL_DELAY").isNotNull()).createOrReplaceTempView("f_routes")
    airports.createOrReplaceTempView("a_routes")
    order = "avg_delay DESC" if by == "delay" else "n_flights DESC"
    return spark.sql(f"""
        SELECT CONCAT(f.ORIGIN_AIRPORT,' → ',f.DESTINATION_AIRPORT) AS route, o.CITY AS from_city, d.CITY AS to_city,
               COUNT(*) AS n_flights, ROUND(AVG(f.ARRIVAL_DELAY),2) AS avg_delay,
               ROUND(AVG(CASE WHEN f.ARRIVAL_DELAY >= {config.DELAY_THRESHOLD} THEN 1.0 ELSE 0.0 END),3) AS late_rate
        FROM f_routes f
        JOIN a_routes o ON f.ORIGIN_AIRPORT = o.IATA_CODE
        JOIN a_routes d ON f.DESTINATION_AIRPORT = d.IATA_CODE
        GROUP BY f.ORIGIN_AIRPORT, f.DESTINATION_AIRPORT, o.CITY, d.CITY
        HAVING COUNT(*) >= {int(min_n)}
        ORDER BY {order} LIMIT {int(limit)}""").toPandas()
