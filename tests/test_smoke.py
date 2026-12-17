"""Tests de fumee : python -m pytest -q   (demarre Spark, compter ~1 min)"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))



def test_simulator_schema_and_phases():
    from utils import opensky
    df, meta = opensky.get_states(opensky.PRESETS["Europe"], "simulation")
    assert not meta["live"] and len(df) > 50
    assert {"callsign", "alt_ft", "speed_kmh", "phase", "airline"} <= set(df.columns)
    assert df["lat"].between(35, 60).all() and df["lon"].between(-12, 30).all()


def test_encode_row_unknown_values_fall_back_to_global_mean():
    from utils import ml_features as mf
    enc = mf.load_encodings()
    row = dict(MONTH=6, DAY_OF_WEEK=5, DEP_HOUR=17, DISTANCE=2475.0, SCHEDULED_TIME=330.0, AIRLINE="ZZ", ORIGIN="ZZZ", DEST="LAX")
    f = mf.encode_row(row, enc)
    assert f["ORIGIN_RATE"] == pytest.approx(enc["__global__"]["rate"])
    assert 0 < f["DEST_RATE"] < 1


def test_prediction_is_probability_and_departure_delay_raises_risk():
    from utils import ml_features as mf, ml_infer
    from utils.spark_session import get_spark
    spark = get_spark("tests")
    models, enc = ml_infer.load_models(), mf.load_encodings()
    row = dict(MONTH=6, DAY_OF_WEEK=5, DEP_HOUR=17, DISTANCE=2475.0, SCHEDULED_TIME=330.0, AIRLINE="DL", ORIGIN="JFK", DEST="LAX")
    pre = ml_infer.predict(spark, models, enc, row)
    late = ml_infer.predict(spark, models, enc, row, dep_delay=90)
    ontime = ml_infer.predict(spark, models, enc, row, dep_delay=-5)
    assert 0 <= pre["prob"] <= 1 and late["prob"] > ontime["prob"]
    assert late["minutes"] > ontime["minutes"]


ENDPOINTS = ["/api/overview", "/api/dataframes", "/api/schema", "/api/rdd", "/api/sql/examples", "/api/ml/metrics",
             "/api/ml/options", "/api/ml/clusters", "/api/graph", "/api/live/regions", "/api/stream/status"]


@pytest.fixture(scope="module")
def client():
    from fastapi.testclient import TestClient
    import time
    import api
    with TestClient(api.app) as c:          # declenche le demarrage de Spark
        for _ in range(180):
            if c.get("/api/status").json().get("ready"):
                break
            time.sleep(1)
        yield c


@pytest.mark.parametrize("path", ENDPOINTS)
def test_endpoint_returns_json(client, path):
    r = client.get(path)
    assert r.status_code == 200, r.text[:300]


def test_sql_console_is_read_only(client):
    assert client.post("/api/sql", json={"sql": "DROP TABLE flights"}).status_code >= 400
