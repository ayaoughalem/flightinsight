"""Inference : charge les PipelineModel MLlib sauvegardes et predit un vol (utilise par pages/4)."""
from __future__ import annotations

import json
import math

import pandas as pd

import config
from utils import ml_features as mf


def models_ready() -> bool:
    return all((config.MODELS / n / "meta.json").exists() for n in ("classif_pre", "classif_post", "regr_pre", "regr_post")) \
        and (mf.ENC_DIR / "global.json").exists()


def load_models() -> dict:
    from pyspark.ml import PipelineModel
    out = {}
    for n in ("classif_pre", "classif_post", "regr_pre", "regr_post"):
        meta = json.loads((config.MODELS / n / "meta.json").read_text())
        out[n] = {"model": PipelineModel.load(config.p(config.MODELS / n)), **meta}
    return out


def route_table() -> pd.DataFrame:
    """Distance et duree programmee mediane par route (depuis les donnees historiques)."""
    f = pd.read_parquet(config.PROCESSED / "flights", columns=["ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "DISTANCE", "SCHEDULED_TIME"])
    f = f[(f["ORIGIN_AIRPORT"].str.len() == 3) & (f["DESTINATION_AIRPORT"].str.len() == 3)]
    return (f.groupby(["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"])
            .agg(DISTANCE=("DISTANCE", "median"), SCHEDULED_TIME=("SCHEDULED_TIME", "median"), n=("DISTANCE", "size")).reset_index())


def estimate_route(origin: str, dest: str, routes: pd.DataFrame, airports: pd.DataFrame):
    """(distance miles, duree min, source) : historique si la route existe, sinon estimation geometrique."""
    hit = routes[(routes["ORIGIN_AIRPORT"] == origin) & (routes["DESTINATION_AIRPORT"] == dest)]
    if len(hit):
        return float(hit["DISTANCE"].iloc[0]), float(hit["SCHEDULED_TIME"].iloc[0]), f"historique ({int(hit['n'].iloc[0])} vols)"
    a = airports.set_index("IATA_CODE")
    try:
        la1, lo1, la2, lo2 = map(math.radians, (a.loc[origin, "LATITUDE"], a.loc[origin, "LONGITUDE"], a.loc[dest, "LATITUDE"], a.loc[dest, "LONGITUDE"]))
        h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
        miles = 2 * 3958.8 * math.asin(math.sqrt(h))
        return miles, miles / 7.6 + 35, "estimation géométrique"
    except Exception:
        return 800.0, 140.0, "valeur par défaut"


def predict(spark, models: dict, enc: dict, row: dict, dep_delay: float | None = None) -> dict:
    scenario = "post" if dep_delay is not None else "pre"
    feats = mf.encode_row({**row, "MONTH": int(row["MONTH"]), "DAY_OF_WEEK": int(row["DAY_OF_WEEK"])}, enc)
    if dep_delay is not None:
        feats["DEP_DELAY"] = float(dep_delay)
    cols = mf.feature_columns(scenario)
    values = [float(feats[c]) for c in cols] + [str(row["AIRLINE"])]
    df = spark.createDataFrame([tuple(values)], mf.row_schema(scenario))
    c = models[f"classif_{scenario}"]
    p = float(c["model"].transform(df).select("probability").first()[0][1])
    r = models[f"regr_{scenario}"]
    minutes = float(r["model"].transform(df).select("prediction").first()[0])
    return {"scenario": scenario, "prob": p, "threshold": c["threshold"], "minutes": minutes, "features": feats,
            "classifier": c["kind"], "regressor": r["kind"]}
