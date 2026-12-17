"""FlightInsight - serveur API (FastAPI) : expose les resultats Spark en JSON et sert l'interface React (web/dist).

    python api.py                # http://localhost:8000
    python api.py --port 8080
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import math
import os
import re
import subprocess
import sys
import threading
import time
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
os.chdir(ROOT)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from fastapi import FastAPI, HTTPException  # noqa: E402
from fastapi.responses import FileResponse, JSONResponse  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel  # noqa: E402

import config  # noqa: E402

app = FastAPI(title="FlightInsight API")

# ============================================================================= utilitaires
_cache: dict = {}
_cache_lock = threading.Lock()
_key_locks: dict = {}


def cached(key, fn, ttl: float | None = None):
    """Memoise un calcul (un seul calcul simultane par cle)."""
    with _cache_lock:
        lock = _key_locks.setdefault(key, threading.Lock())
    with lock:
        hit = _cache.get(key)
        if hit and (ttl is None or time.time() - hit[0] < ttl):
            return hit[1]
        val = fn()
        _cache[key] = (time.time(), val)
        return val


def clean(o):
    """Rend n'importe quel objet (pandas / numpy / dates) serialisable en JSON."""
    if isinstance(o, pd.DataFrame):
        return [clean(r) for r in o.to_dict("records")]
    if isinstance(o, dict):
        return {str(k): clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [clean(v) for v in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating, float)):
        return None if (math.isnan(o) or math.isinf(o)) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (pd.Timestamp, dt.datetime, dt.date)):
        return o.isoformat()
    if o is pd.NaT:
        return None
    return o


# ============================================================================= Spark (demarrage en arriere-plan)
SP: dict = {"ready": False, "error": None, "spark": None, "tables": None, "stage": "démarrage de la JVM"}


def _boot():
    try:
        from pyspark import StorageLevel

        from utils import queries
        from utils.spark_session import get_spark
        SP["stage"] = "démarrage d'Apache Spark"
        s = get_spark("FlightInsight_API")
        SP["spark"] = s
        SP["stage"] = "chargement et mise en cache des vols"
        fl, al, ap = queries.read_tables(s)
        fl = fl.persist(StorageLevel.MEMORY_AND_DISK)
        fl.count()
        SP["tables"] = (fl, al, ap)
        SP["ready"] = True
        SP["stage"] = "prêt"
    except Exception as e:  # noqa: BLE001
        SP["error"] = f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
        SP["stage"] = "erreur"


@app.on_event("startup")
def _startup():
    threading.Thread(target=_boot, daemon=True).start()


def need_spark():
    if SP["error"]:
        raise HTTPException(500, SP["error"])
    if not SP["ready"]:
        raise HTTPException(503, SP["stage"])
    return SP["spark"], SP["tables"]


@app.get("/api/status")
def status():
    ver = None
    try:
        import pyspark
        ver = pyspark.__version__
    except Exception:  # noqa: BLE001
        pass
    return {"ready": SP["ready"], "error": SP["error"], "stage": SP["stage"], "spark_version": ver,
            "java_home": os.environ.get("JAVA_HOME")}


# ============================================================================= donnees de reference JSON
def _read_json(path: Path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def metrics():
    return _read_json(config.RES_ML / "metrics.json", {})


# ============================================================================= vue d'ensemble
@app.get("/api/overview")
def overview():
    spark, (fl, al, ap) = need_spark()
    from utils import queries

    def go():
        k = queries.kpis(fl)
        m = metrics()
        cl, rg = m.get("classification", {}), m.get("regression", {})

        def best(scn):
            b = cl[scn]["best"]
            return {"model": b, "auc": cl[scn]["models"][b]["auc"], "f1": cl[scn]["models"][b]["f1"]}

        out = {"kpis": k, "airlines": al.count(), "airports": ap.count(), "dataset": m.get("dataset", {}),
               "ml": {"pre": best("pre"), "post": best("post")} if cl else None,
               "reg_post": (lambda r: {"model": r["best"], "mae": r["models"][r["best"]]["mae"], "r2": r["models"][r["best"]]["r2"]})(rg["post"]) if rg else None,
               "graph": _read_json(config.RES_GRAPH / "summary.json"),
               "bench": _read_json(config.RES_BENCH / "benchmark.json")}
        return clean(out)
    return cached("overview", go)


# ============================================================================= DataFrames : tableau de bord
@app.get("/api/dataframes")
def dataframes(months: str = "", airlines: str = ""):
    spark, (fl, al, ap) = need_spark()
    from utils import queries
    ms = [int(x) for x in months.split(",") if x]
    ars = [x for x in airlines.split(",") if x]

    def go():
        df = queries.filt(fl, ms or None, ars or None)
        out = {
            "kpis": queries.kpis(df),
            "by_airline": queries.by_airline(df, al),
            "by_month": queries.by_month(df),
            "by_day": queries.by_day(df),
            "hour_dow": queries.hour_dow(df),
            "causes": queries.causes(df),
            "cancel_reasons": queries.cancel_reasons(df),
            "top_airports": queries.by_airport(df, ap).head(25),
            "worst_routes": queries.top_routes(df, ap, by="delay"),
            "busiest_routes": queries.top_routes(df, ap, by="volume"),
        }
        return clean(out)
    return cached(("df", tuple(ms), tuple(ars)), go)


@app.get("/api/schema")
def schema():
    spark, (fl, al, ap) = need_spark()

    def go():
        return {"flights": [{"name": f.name, "type": f.dataType.simpleString()} for f in fl.schema.fields],
                "airlines": [{"name": f.name, "type": f.dataType.simpleString()} for f in al.schema.fields],
                "airports": [{"name": f.name, "type": f.dataType.simpleString()} for f in ap.schema.fields],
                "rows": fl.count()}
    return cached("schema", go)


# ============================================================================= RDD
@app.get("/api/rdd")
def rdd_demo():
    """Meme calcul (retard moyen par compagnie) en RDD puis en DataFrame, avec chronometrage en direct."""
    spark, (fl, al, ap) = need_spark()
    from pyspark.sql import functions as F

    def go():
        base = fl.filter((F.col("CANCELLED") == 0) & F.col("ARRIVAL_DELAY").isNotNull()).select("AIRLINE", "ARRIVAL_DELAY")
        names = {r["IATA_CODE"]: r["AIRLINE_NAME"] for r in al.collect()}
        t0 = time.perf_counter()
        r = (base.rdd.map(lambda x: (x["AIRLINE"], (float(x["ARRIVAL_DELAY"]), 1)))
             .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
             .mapValues(lambda v: (v[0] / v[1], v[1])).collect())
        t_rdd = time.perf_counter() - t0
        t0 = time.perf_counter()
        d = base.groupBy("AIRLINE").agg(F.avg("ARRIVAL_DELAY").alias("m"), F.count("*").alias("n")).collect()
        t_df = time.perf_counter() - t0
        rows = sorted([{"airline": k, "name": names.get(k, k), "avg_delay": v[0], "flights": v[1]} for k, v in r], key=lambda z: -z["avg_delay"])
        same = all(abs(x["m"] - dict(r)[x["AIRLINE"]][0]) < 1e-6 for x in d)
        # lineage / plan : montre ce que fait Spark
        lineage = "\n".join((ln if len(ln) <= 150 else ln[:147] + "…") for ln in base.rdd.map(lambda x: (x["AIRLINE"], 1)).reduceByKey(lambda a, b: a + b).toDebugString().decode().splitlines())
        stats = {"partitions": base.rdd.getNumPartitions(), "default_parallelism": spark.sparkContext.defaultParallelism}
        return clean({"rows": rows, "t_rdd": t_rdd, "t_df": t_df, "same_result": same, "lineage": lineage, "stats": stats,
                      "bench": _read_json(config.RES_BENCH / "benchmark.json")})
    return cached("rdd", go)


@app.post("/api/rdd/bench")
def rdd_bench():
    spark, _ = need_spark()
    from utils import bench
    res = bench.run(spark, repeat=3)
    config.RES_BENCH.mkdir(parents=True, exist_ok=True)
    (config.RES_BENCH / "benchmark.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    _cache.pop(("rdd",), None)
    _cache.pop("rdd", None)
    _cache.pop("overview", None)
    return clean(res)


# ============================================================================= Spark SQL
SQL_EXAMPLES = {
    "Retard moyen par compagnie": "SELECT f.AIRLINE, a.AIRLINE_NAME, COUNT(*) vols, ROUND(AVG(f.ARRIVAL_DELAY),2) retard_moyen\nFROM flights f JOIN airlines a ON f.AIRLINE = a.IATA_CODE\nWHERE f.CANCELLED = 0 GROUP BY f.AIRLINE, a.AIRLINE_NAME ORDER BY retard_moyen DESC",
    "Retard par mois": "SELECT MONTH, COUNT(*) vols, ROUND(AVG(ARRIVAL_DELAY),2) retard_moyen,\n       SUM(CANCELLED) annules, ROUND(100*AVG(CASE WHEN ARRIVAL_DELAY>=15 THEN 1 ELSE 0 END),1) pct_en_retard\nFROM flights GROUP BY MONTH ORDER BY MONTH",
    "Routes les plus en retard (HAVING)": "SELECT ORIGIN_AIRPORT, DESTINATION_AIRPORT, COUNT(*) vols, ROUND(AVG(ARRIVAL_DELAY),2) retard_moyen\nFROM flights WHERE CANCELLED = 0 AND LENGTH(ORIGIN_AIRPORT)=3\nGROUP BY ORIGIN_AIRPORT, DESTINATION_AIRPORT HAVING COUNT(*) >= 30\nORDER BY retard_moyen DESC LIMIT 15",
    "Fonction fenêtre : classement des compagnies par mois": "SELECT MONTH, AIRLINE, ROUND(AVG(ARRIVAL_DELAY),2) retard,\n       RANK() OVER (PARTITION BY MONTH ORDER BY AVG(ARRIVAL_DELAY)) rang\nFROM flights WHERE CANCELLED = 0 GROUP BY MONTH, AIRLINE ORDER BY MONTH, rang",
    "Top 10 aéroports les plus chargés": "SELECT ORIGIN_AIRPORT, COUNT(*) departs FROM flights WHERE LENGTH(ORIGIN_AIRPORT)=3 GROUP BY ORIGIN_AIRPORT ORDER BY departs DESC LIMIT 10",
    "Vols de plus de 3 h de retard": "SELECT MONTH, DAY, AIRLINE, ORIGIN_AIRPORT, DESTINATION_AIRPORT, ARRIVAL_DELAY FROM flights WHERE ARRIVAL_DELAY > 180 ORDER BY ARRIVAL_DELAY DESC LIMIT 20",
}


class SqlIn(BaseModel):
    sql: str


def _register_views():
    spark, (fl, al, ap) = need_spark()
    fl.createOrReplaceTempView("flights")
    al.createOrReplaceTempView("airlines")
    ap.createOrReplaceTempView("airports")
    return spark


@app.get("/api/sql/examples")
def sql_examples():
    return SQL_EXAMPLES


@app.post("/api/sql")
def sql_run(body: SqlIn):
    sql = body.sql.strip().rstrip(";")
    if not re.match(r"^\s*(select|with)\b", sql, re.I) or re.search(r"\b(insert|update|delete|drop|create|alter|truncate|merge|write|load|set)\b", sql, re.I):
        raise HTTPException(400, "Seules les requêtes de lecture (SELECT / WITH) sont autorisées.")
    spark = _register_views()
    try:
        t0 = time.perf_counter()
        res = spark.sql(sql).limit(2000).toPandas()
        return clean({"columns": list(res.columns), "rows": res.values.tolist(), "seconds": time.perf_counter() - t0})
    except Exception as e:  # noqa: BLE001
        raise HTTPException(400, str(e).split("\n")[0][:400])


@app.get("/api/sql/explain")
def sql_explain(mode: str = "formatted"):
    from pyspark.sql import functions as F
    spark, (fl, al, ap) = need_spark()
    if mode not in ("formatted", "extended", "cost"):
        mode = "formatted"
    df = (fl.filter((F.col("CANCELLED") == 0) & (F.col("MONTH") == 7)).groupBy("AIRLINE")
          .agg(F.avg("ARRIVAL_DELAY").alias("retard_moyen"), F.count("*").alias("vols")).orderBy(F.desc("retard_moyen")))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return {"plan": buf.getvalue()}


# ============================================================================= MLlib
def _enc_and_models():
    from utils import ml_features as mf, ml_infer

    def go():
        spark, _ = need_spark()
        return ml_infer.load_models(), mf.load_encodings()
    return cached("models", go)


@app.get("/api/ml/metrics")
def ml_metrics():
    m = metrics()
    if not m:
        raise HTTPException(404, "Modèles non entraînés : python src/ml/11_ml_train.py")
    clus = _read_json(config.RES_ML / "clustering.json", {})
    return clean({"metrics": m, "clustering": clus})


@app.get("/api/ml/options")
def ml_options():
    spark, (fl, al, ap) = need_spark()
    models, enc = _enc_and_models()
    airports = ap.toPandas().set_index("IATA_CODE")
    known = sorted(enc["ORIGIN"]["key"].tolist())
    names = {r["IATA_CODE"]: r["AIRLINE_NAME"] for r in al.collect()}
    return clean({"airports": [{"code": c, "city": airports.loc[c, "CITY"] if c in airports.index else "", "name": airports.loc[c, "AIRPORT"] if c in airports.index else ""} for c in known],
                  "airlines": [{"code": c, "name": names.get(c, c)} for c in sorted(enc["AIRLINE"]["key"].tolist())]})


class PredIn(BaseModel):
    origin: str
    dest: str
    airline: str
    month: int
    dow: int
    hour: int
    dep_delay: float | None = None
    distance: float | None = None
    scheduled: float | None = None


@app.post("/api/ml/predict")
def ml_predict(p: PredIn):
    from utils import ml_infer
    spark, (fl, al, ap) = need_spark()
    models, enc = _enc_and_models()
    routes = cached("routes", ml_infer.route_table)
    airports = cached("ap_pd", lambda: ap.toPandas())
    miles, mins, src = ml_infer.estimate_route(p.origin, p.dest, routes, airports)
    if p.distance:
        miles = p.distance
    if p.scheduled:
        mins = p.scheduled
    row = dict(MONTH=p.month, DAY_OF_WEEK=p.dow, DEP_HOUR=p.hour, DISTANCE=miles, SCHEDULED_TIME=mins, AIRLINE=p.airline, ORIGIN=p.origin, DEST=p.dest)
    res = ml_infer.predict(spark, models, enc, row, p.dep_delay)
    m = metrics()
    base = m["dataset"]["positive_rate"]
    f = res["features"]
    prob, thr = res["prob"], res["threshold"]
    if prob < 0.6 * base * 1.2:
        lvl = "faible"
    elif prob < base * 1.35:
        lvl = "modéré"
    elif prob < base * 2.3:
        lvl = "élevé"
    else:
        lvl = "très élevé"
    mon = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]
    dow = ["lun.", "mar.", "mer.", "jeu.", "ven.", "sam.", "dim."]
    factors = [("Aéroport de départ", p.origin, f["ORIGIN_RATE"]), ("Aéroport d'arrivée", p.dest, f["DEST_RATE"]), ("Compagnie", p.airline, f["AIRLINE_RATE"]),
               ("Heure de départ", f"{p.hour} h", f["DEP_HOUR_RATE"]), ("Mois", mon[p.month - 1], f["MONTH_RATE"]), ("Jour", dow[p.dow - 1], f["DAY_OF_WEEK_RATE"]),
               ("Route", f"{p.origin}→{p.dest}", f["ROUTE_RATE"]), ("Départ à cette heure", f"{p.origin} {p.hour} h", f["ORIGIN_HOUR_RATE"])]
    return clean({"prob": prob, "threshold": thr, "minutes": max(-15.0, min(res["minutes"], 180.0)), "scenario": res["scenario"], "level": lvl, "base": base,
                  "classifier": res["classifier"], "regressor": res["regressor"], "distance": miles, "scheduled": mins, "route_source": src,
                  "factors": [{"label": a, "value": b, "rate": c, "delta": c - base} for a, b, c in factors],
                  "auc": m["classification"][res["scenario"]]["models"][m["classification"][res["scenario"]]["best"]]["auc"]})


@app.get("/api/ml/clusters")
def ml_clusters():
    p = config.RES_ML / "airport_clusters.parquet"
    if not p.exists():
        raise HTTPException(404, "Clustering non calculé : python src/ml/12_ml_clustering.py")
    return clean({"airports": pd.read_parquet(p), "info": _read_json(config.RES_ML / "clustering.json", {})})


# ============================================================================= GraphX (equivalent PySpark)
def _graph():
    def go():
        nodes = pd.read_parquet(config.RES_GRAPH / "nodes.parquet").reset_index(drop=True)
        edges = pd.read_parquet(config.RES_GRAPH / "edges.parquet")
        import networkx as nx
        g = nx.DiGraph()
        for r in edges.itertuples():
            g.add_edge(r.src, r.dst, hops=1.0, cost=30.0 + max(float(r.avg_arr_delay or 0), 0.0), delay=float(r.avg_arr_delay or 0), dist=float(r.distance))
        return nodes, edges, g
    if not (config.RES_GRAPH / "nodes.parquet").exists():
        raise HTTPException(404, "Graphe non calculé : python src/graph/13_graph_network.py")
    return cached("graph", go)


@app.get("/api/graph")
def graph(routes: int = 400):
    nodes, edges, _ = _graph()
    n = nodes.copy()
    n["pagerank"] = n["pagerank"].astype(float)
    arcs = edges.nlargest(routes, "n_flights")
    return clean({"summary": {"vertices": len(nodes), "edges": len(edges), "components": int(nodes["component"].nunique())},
                  "nodes": n[["IATA_CODE", "CITY", "STATE", "AIRPORT", "LATITUDE", "LONGITUDE", "out_degree", "in_degree", "out_flights", "avg_delay_out", "pagerank"]],
                  "arcs": arcs[["src", "dst", "n_flights", "avg_arr_delay", "distance", "src_lat", "src_lon", "dst_lat", "dst_lon"]]})


@app.get("/api/graph/path")
def graph_path(o: str, d: str, crit: str = "hops"):
    import networkx as nx
    nodes, _, g = _graph()
    lab = nodes.set_index("IATA_CODE")
    if o not in g or d not in g or o == d:
        raise HTTPException(400, "Aéroports invalides.")
    try:
        path = nx.shortest_path(g, o, d, weight="hops" if crit == "hops" else "cost")
    except nx.NetworkXNoPath:
        return {"path": None}
    legs = [g[a][b] for a, b in zip(path[:-1], path[1:])]
    return clean({"path": [{"code": c, "city": lab.loc[c, "CITY"], "lat": lab.loc[c, "LATITUDE"], "lon": lab.loc[c, "LONGITUDE"]} for c in path],
                  "stops": len(path) - 2, "distance": sum(x["dist"] for x in legs), "delay": sum(x["delay"] for x in legs)})


@app.get("/api/graph/closure")
def graph_closure(hub: str):
    import networkx as nx
    nodes, _, g = _graph()
    if hub not in g:
        raise HTTPException(400, "Aéroport inconnu.")
    base = nx.average_shortest_path_length(g.subgraph(max(nx.weakly_connected_components(g), key=len)).to_undirected())
    g2 = g.copy()
    lost = g2.degree(hub)
    g2.remove_node(hub)
    comp = max(nx.weakly_connected_components(g2), key=len)
    new = nx.average_shortest_path_length(g2.subgraph(comp).to_undirected())
    return {"lost_routes": lost, "connected": len(comp), "total": len(g2), "avg_stops": new, "avg_stops_before": base}


# ============================================================================= vols en direct (API OpenSky)
@app.get("/api/live/regions")
def live_regions():
    from utils import opensky
    return {"regions": [{"name": k, "bbox": v, "center": opensky.PRESET_CENTER.get(k, [36, -3, 4])} for k, v in opensky.PRESETS.items()]}


@app.get("/api/live")
def live(region: str = "", mode: str = "auto"):
    from utils import opensky
    region = region or next(iter(opensky.PRESETS))
    if region not in opensky.PRESETS:
        raise HTTPException(400, "Zone inconnue")

    def go():
        try:
            return opensky.get_states(opensky.PRESETS[region], mode)
        except opensky.OpenSkyError as e:
            return None, {"source": "OpenSky Network", "live": False, "message": str(e), "time": time.time(), "error": True}
    df, meta = cached(("live", region, mode), go, ttl=8)
    if df is None:
        return {"error": meta["message"], "meta": meta}
    d = df.copy()
    em = {"7500": "Détournement (7500)", "7600": "Panne radio (7600)", "7700": "Urgence générale (7700)"}
    d["emergency"] = d["squawk"].map(em).fillna("")
    cols = [c for c in ["icao24", "callsign", "airline", "airline_iata", "country", "lat", "lon", "alt_ft", "speed_kmh", "heading", "vrate_ms", "on_ground", "phase", "squawk", "emergency"] if c in d.columns]
    d = d[cols]
    # analyse Spark SQL sur l'instantane (le flux devient un DataFrame)
    stats = None
    if SP["ready"]:
        try:
            spark = SP["spark"]
            sdf = spark.createDataFrame(d[["country", "phase", "alt_ft", "speed_kmh"]].fillna({"country": "?", "alt_ft": 0.0, "speed_kmh": 0.0}).astype({"alt_ft": float, "speed_kmh": float}))
            sdf.createOrReplaceTempView("live_snapshot")
            by_phase = spark.sql("SELECT phase, COUNT(*) n, ROUND(AVG(alt_ft)) alt, ROUND(AVG(speed_kmh)) speed FROM live_snapshot GROUP BY phase ORDER BY n DESC").toPandas()
            by_country = spark.sql("SELECT country, COUNT(*) n FROM live_snapshot GROUP BY country ORDER BY n DESC LIMIT 8").toPandas()
            stats = {"by_phase": by_phase, "by_country": by_country}
        except Exception:  # noqa: BLE001
            stats = None
    return clean({"meta": meta, "planes": d, "stats": stats, "n": len(d),
                  "n_air": int((~d["on_ground"]).sum()) if "on_ground" in d else None,
                  "n_alerts": int((d["emergency"] != "").sum())})


# ============================================================================= Structured Streaming
_proc: dict = {"ingest": None, "stream": None}


def _alive(n):
    p = _proc.get(n)
    return p is not None and p.poll() is None


def _launch(script, args, log):
    config.STREAM_LOGS.mkdir(parents=True, exist_ok=True)
    flags = 0x08000000 if sys.platform == "win32" else 0
    lf = open(config.STREAM_LOGS / log, "w", encoding="utf-8")
    return subprocess.Popen([sys.executable, "-W", "ignore", str(ROOT / "src" / "live" / script), *args], cwd=str(ROOT),
                            stdout=lf, stderr=subprocess.STDOUT, creationflags=flags)


class StreamIn(BaseModel):
    region: str = ""
    every: int = 10
    mode: str = "auto"
    trigger: int = 10


@app.post("/api/stream/start")
def stream_start(b: StreamIn):
    from utils import opensky
    if _alive("stream") or _alive("ingest"):
        return {"started": False, "message": "déjà en cours"}
    region = b.region if b.region in opensky.PRESETS else next(iter(opensky.PRESETS))
    for d in (config.STREAM_IN, config.STREAM_OUT, config.STREAM_LOGS, config.STREAM_CKPT):
        d.mkdir(parents=True, exist_ok=True)
    (config.STREAM / "STOP").unlink(missing_ok=True)
    for f in config.STREAM_IN.glob("*.json"):
        f.unlink(missing_ok=True)
    _proc["stream"] = _launch("15_live_stream.py", ["--trigger", str(b.trigger)], "stream.log")
    time.sleep(1.0)
    _proc["ingest"] = _launch("14_live_ingest.py", ["--region", region, "--every", str(b.every), "--mode", b.mode], "ingest.log")
    return {"started": True}


@app.post("/api/stream/stop")
def stream_stop():
    (config.STREAM / "STOP").write_text("stop")

    def wait():
        for n in ("ingest", "stream"):
            p = _proc.get(n)
            if p is not None:
                try:
                    p.wait(timeout=30)
                except Exception:  # noqa: BLE001
                    p.terminate()
    threading.Thread(target=wait, daemon=True).start()
    return {"stopping": True}


def _tail(name, n=12):
    p = config.STREAM_LOGS / name
    return "\n".join(p.read_text(encoding="utf-8", errors="ignore").splitlines()[-n:]) if p.exists() else ""


@app.get("/api/stream/status")
def stream_status():
    out = config.STREAM_OUT
    res = {"ingest": _alive("ingest"), "stream": _alive("stream"), "files": len(list(config.STREAM_IN.glob("states_*.json"))) if config.STREAM_IN.exists() else 0,
           "log_ingest": _tail("ingest.log"), "log_stream": _tail("stream.log"), "kpis": None, "windows": None, "latest": None, "alerts": None}
    try:
        if (out / "kpis.parquet").exists():
            k = pd.read_parquet(out / "kpis.parquet")
            res["kpis"] = k.tail(60)
        if (out / "windows.parquet").exists():
            w = pd.read_parquet(out / "windows.parquet")
            if len(w):
                cur = w[w["window_start"] == w["window_start"].max()].nlargest(10, "n_aircraft")
                res["windows"] = cur
        if (out / "latest.parquet").exists():
            d = pd.read_parquet(out / "latest.parquet")
            res["latest"] = d[[c for c in ["callsign", "airline", "country", "lat", "lon", "alt_ft", "speed_kmh", "heading", "phase", "squawk", "on_ground"] if c in d.columns]]
        if (out / "alerts.parquet").exists():
            res["alerts"] = pd.read_parquet(out / "alerts.parquet").sort_values("ts", ascending=False).head(15)
    except Exception:  # noqa: BLE001 - un fichier en cours d'ecriture : on reessaie au prochain appel
        pass
    return clean(res)


# ============================================================================= interface React (fichiers statiques)
DIST = ROOT / "web" / "dist"
if DIST.exists():
    app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

    @app.get("/{path:path}")
    def spa(path: str):
        f = DIST / path
        if path and f.is_file():
            return FileResponse(f)
        return FileResponse(DIST / "index.html")
else:
    @app.get("/")
    def no_front():
        return JSONResponse({"message": "Interface non construite : cd web && npm install && npm run build (ou utilisez le dossier web/dist fourni)."})


def main():
    import uvicorn
    ap_ = argparse.ArgumentParser()
    ap_.add_argument("--port", type=int, default=8000)
    ap_.add_argument("--host", default="127.0.0.1")
    ap_.add_argument("--no-browser", action="store_true")
    a = ap_.parse_args()
    if not a.no_browser:
        threading.Timer(2.0, lambda: __import__("webbrowser").open(f"http://localhost:{a.port}")).start()
    print(f"\n  FlightInsight  ->  http://localhost:{a.port}\n  (Spark démarre en arrière-plan : 20 à 60 s au premier lancement)\n", flush=True)
    uvicorn.run(app, host=a.host, port=a.port, log_level="warning")


if __name__ == "__main__":
    main()
