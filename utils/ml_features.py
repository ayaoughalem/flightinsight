"""Ingenierie de variables et pipelines MLlib partages par l'entrainement (src/ml) et l'app (pages/4).

Principe : on predit si un vol arrivera avec >= 15 min de retard.
Deux scenarios :
  - "pre"  : avant le depart (on ne connait que l'horaire, la route, la compagnie, la saison) ;
  - "post" : apres le decollage (on ajoute le retard constate au depart -> bien plus precis).

Les "encodages" sont des statistiques de retard par modalite (aeroport, compagnie, heure, route...),
calculees sur le jeu d'ENTRAINEMENT uniquement (pas de fuite de donnees) puis lissees vers la moyenne globale.
"""
from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

import config

ENC_KEYS = ["ORIGIN", "DEST", "AIRLINE", "DEP_HOUR", "MONTH", "DAY_OF_WEEK", "ROUTE", "ORIGIN_HOUR", "AIRLINE_ORIGIN"]
SMOOTH_M = 30  # poids de la moyenne globale dans le lissage
NUMERIC = ["MONTH", "DAY_OF_WEEK", "DEP_HOUR", "IS_WEEKEND", "DISTANCE", "SCHEDULED_TIME"]
ENC_FEATURES = [f"{k}_{s}" for k in ENC_KEYS for s in ("RATE", "AVG")]
BASE_FEATURES = NUMERIC + ENC_FEATURES
ENC_DIR = config.MODELS / "encodings"


def feature_columns(scenario: str) -> list[str]:
    return BASE_FEATURES + (["DEP_DELAY"] if scenario == "post" else [])


# ----------------------------------------------------------------------------- donnees
def load_ml_dataframe(spark: SparkSession) -> DataFrame:
    """Vols effectivement realises, avec codes aeroports IATA valides (3 lettres)."""
    df = spark.read.parquet(config.processed("flights"))
    df = df.filter(
        (F.col("CANCELLED") == 0) & (F.col("DIVERTED") == 0)
        & F.col("ARRIVAL_DELAY").isNotNull() & F.col("DEPARTURE_DELAY").isNotNull()
        & (F.length("ORIGIN_AIRPORT") == 3) & (F.length("DESTINATION_AIRPORT") == 3)
        & F.col("SCHEDULED_TIME").isNotNull() & F.col("DISTANCE").isNotNull()
    )
    df = df.select(
        F.col("MONTH").cast("int"), F.col("DAY_OF_WEEK").cast("int"), "AIRLINE",
        F.col("ORIGIN_AIRPORT").alias("ORIGIN"), F.col("DESTINATION_AIRPORT").alias("DEST"),
        F.col("SCHEDULED_DEPARTURE").cast("int"), F.col("SCHEDULED_TIME").cast("double"),
        F.col("DISTANCE").cast("double"), F.col("DEPARTURE_DELAY").cast("double").alias("DEP_DELAY"),
        F.col("ARRIVAL_DELAY").cast("double"),
    )
    return add_basic_features(df).withColumn(
        "LABEL", (F.col("ARRIVAL_DELAY") >= config.DELAY_THRESHOLD).cast("double")
    ).withColumn(
        "DELAY_CLIP", F.greatest(F.lit(-30.0), F.least(F.lit(180.0), F.col("ARRIVAL_DELAY")))
    )


def add_basic_features(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("DEP_HOUR", F.least(F.lit(23), F.floor(F.col("SCHEDULED_DEPARTURE") / 100)).cast("int"))
        .withColumn("IS_WEEKEND", F.when(F.col("DAY_OF_WEEK").isin(6, 7), 1).otherwise(0).cast("int"))
        .withColumn("ROUTE", F.concat_ws("-", "ORIGIN", "DEST"))
        .withColumn("ORIGIN_HOUR", F.concat_ws("-", F.col("ORIGIN"), F.col("DEP_HOUR").cast("string")))
        .withColumn("AIRLINE_ORIGIN", F.concat_ws("-", "AIRLINE", "ORIGIN"))
    )


# ----------------------------------------------------------------------------- encodages
def fit_encodings(train: DataFrame) -> dict:
    """Calcule, pour chaque cle, la proportion de retards et le retard moyen (lisses). Retourne des DataFrames pandas."""
    g = train.agg(F.avg("LABEL").alias("rate"), F.avg("DELAY_CLIP").alias("avg")).first()
    g_rate, g_avg = float(g["rate"]), float(g["avg"])
    out = {"__global__": {"rate": g_rate, "avg": g_avg}}
    for k in ENC_KEYS:
        agg = train.groupBy(k).agg(F.count("*").alias("n"), F.avg("LABEL").alias("r"), F.avg("DELAY_CLIP").alias("a"))
        agg = agg.select(
            F.col(k).cast("string").alias("key"),
            ((F.col("n") * F.col("r") + SMOOTH_M * g_rate) / (F.col("n") + SMOOTH_M)).alias(f"{k}_RATE"),
            ((F.col("n") * F.col("a") + SMOOTH_M * g_avg) / (F.col("n") + SMOOTH_M)).alias(f"{k}_AVG"),
        )
        out[k] = agg.toPandas()
    return out


def save_encodings(enc: dict) -> None:
    ENC_DIR.mkdir(parents=True, exist_ok=True)
    (ENC_DIR / "global.json").write_text(json.dumps(enc["__global__"]))
    for k in ENC_KEYS:
        enc[k].to_parquet(ENC_DIR / f"{k}.parquet", index=False)


def load_encodings() -> dict:
    import pandas as pd
    enc = {"__global__": json.loads((ENC_DIR / "global.json").read_text())}
    for k in ENC_KEYS:
        enc[k] = pd.read_parquet(ENC_DIR / f"{k}.parquet")
    return enc


def apply_encodings(spark: SparkSession, df: DataFrame, enc: dict) -> DataFrame:
    """Jointure (broadcast) des statistiques ; modalites inconnues -> moyenne globale."""
    g = enc["__global__"]
    out = df
    for k in ENC_KEYS:
        lk = spark.createDataFrame(enc[k]).withColumnRenamed("key", "_key")
        out = out.join(F.broadcast(lk), out[k].cast("string") == lk["_key"], "left").drop("_key")
        out = out.fillna({f"{k}_RATE": g["rate"], f"{k}_AVG": g["avg"]})
    return out


def encode_row(row: dict, enc: dict) -> dict:
    """Meme transformation pour une seule observation (formulaire de l'app)."""
    g = enc["__global__"]
    feats = dict(row)
    feats["DEP_HOUR"] = int(row["DEP_HOUR"])
    feats["IS_WEEKEND"] = 1 if int(row["DAY_OF_WEEK"]) in (6, 7) else 0
    feats["ROUTE"] = f"{row['ORIGIN']}-{row['DEST']}"
    feats["ORIGIN_HOUR"] = f"{row['ORIGIN']}-{feats['DEP_HOUR']}"
    feats["AIRLINE_ORIGIN"] = f"{row['AIRLINE']}-{row['ORIGIN']}"
    for k in ENC_KEYS:
        df = enc[k]
        hit = df[df["key"] == str(feats[k])]
        feats[f"{k}_RATE"] = float(hit[f"{k}_RATE"].iloc[0]) if len(hit) else g["rate"]
        feats[f"{k}_AVG"] = float(hit[f"{k}_AVG"].iloc[0]) if len(hit) else g["avg"]
    return feats


def row_schema(scenario: str) -> StructType:
    fields = [StructField(c, DoubleType(), False) for c in feature_columns(scenario)]
    fields.append(StructField("AIRLINE", StringType(), False))
    return StructType(fields)


# ----------------------------------------------------------------------------- pipelines
def build_pipeline(kind: str, scenario: str, task: str = "classification"):
    """Pipeline MLlib : StringIndexer + OneHotEncoder (compagnie) -> VectorAssembler -> [scaler] -> modele."""
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
    from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
    from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor

    cols = feature_columns(scenario)
    stages = [
        StringIndexer(inputCol="AIRLINE", outputCol="AIRLINE_IDX", handleInvalid="keep"),
        OneHotEncoder(inputCols=["AIRLINE_IDX"], outputCols=["AIRLINE_OHE"], dropLast=False, handleInvalid="keep"),
        VectorAssembler(inputCols=cols + ["AIRLINE_OHE"], outputCol="raw_features", handleInvalid="keep"),
    ]
    feat = "raw_features"
    if kind in ("lr", "lin"):
        stages.append(StandardScaler(inputCol="raw_features", outputCol="features", withMean=False, withStd=True))
        feat = "features"
    if task == "classification":
        label = "LABEL"
        model = {
            "lr": lambda: LogisticRegression(featuresCol=feat, labelCol=label, maxIter=80, regParam=0.01),
            "rf": lambda: RandomForestClassifier(featuresCol=feat, labelCol=label, numTrees=60, maxDepth=9,
                                                 subsamplingRate=0.8, seed=42),
            "gbt": lambda: GBTClassifier(featuresCol=feat, labelCol=label, maxIter=50, maxDepth=5,
                                         stepSize=0.1, subsamplingRate=0.8, seed=42),
        }[kind]()
    else:
        label = "DELAY_CLIP"
        model = {
            "lin": lambda: LinearRegression(featuresCol=feat, labelCol=label, maxIter=80, regParam=0.01),
            "rf": lambda: RandomForestRegressor(featuresCol=feat, labelCol=label, numTrees=60, maxDepth=9,
                                                subsamplingRate=0.8, seed=42),
            "gbt": lambda: GBTRegressor(featuresCol=feat, labelCol=label, maxIter=50, maxDepth=5,
                                        stepSize=0.1, subsamplingRate=0.8, seed=42),
        }[kind]()
    stages.append(model)
    return Pipeline(stages=stages)


def feature_names(fitted_pipeline, scenario: str) -> list[str]:
    labels = list(fitted_pipeline.stages[0].labelsArray[0])
    labels.append("__unknown__")  # handleInvalid="keep" ajoute un slot supplementaire
    return feature_columns(scenario) + [f"AIRLINE={l}" for l in labels]
