"""Ingestion : interroge OpenSky (ou le simulateur) toutes les N secondes et depose un fichier JSON-lines
dans data/stream/incoming/. C'est le DOSSIER SURVEILLE par Spark Structured Streaming (15_live_stream.py).

Usage : python src/live/14_live_ingest.py --region "Europe" --every 10 --mode auto
Arret propre : creer le fichier data/stream/STOP (le bouton 'Arreter' de l'app le fait) ou Ctrl+C.
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import config
from utils import opensky


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="Maroc & Méditerranée occidentale", choices=list(opensky.PRESETS))
    ap.add_argument("--every", type=float, default=10.0, help="secondes entre deux interrogations (>=10 pour OpenSky)")
    ap.add_argument("--mode", default="auto", choices=["auto", "opensky", "simulation"])
    ap.add_argument("--max-files", type=int, default=0, help="0 = illimite")
    args = ap.parse_args()

    stop = config.STREAM / "STOP"
    stop.unlink(missing_ok=True)
    for old in config.STREAM_IN.glob("*.json"):  # nouvelle session : on repart d'un dossier propre
        old.unlink(missing_ok=True)
    n = 0
    print(f"[ingest] region={args.region} toutes les {args.every}s mode={args.mode}", flush=True)
    while not stop.exists():
        t0 = time.time()
        try:
            df, meta = opensky.get_states(opensky.PRESETS[args.region], args.mode)
        except opensky.OpenSkyError as e:
            print(f"[ingest] erreur : {e}", flush=True)
            time.sleep(args.every)
            continue
        df = df.copy()
        df["ingest_ts"] = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
        df["source"] = meta["source"]
        df["region"] = args.region
        keep = ["icao24", "callsign", "country", "lon", "lat", "alt_ft", "on_ground", "speed_kmh", "track", "vrate_ms",
                "squawk", "airline", "airline_iata", "phase", "ingest_ts", "source", "region"]
        tmp = config.STREAM_IN / f".tmp_{int(t0 * 1000)}.json"
        final = config.STREAM_IN / f"states_{int(t0 * 1000)}.json"
        tmp.write_text(df[keep].to_json(orient="records", lines=True, force_ascii=False), encoding="utf-8")
        tmp.rename(final)  # ecriture atomique : Spark ne voit jamais un fichier a moitie ecrit
        n += 1
        for old in config.STREAM_IN.glob("states_*.json"):  # retention : 15 min max
            if time.time() - old.stat().st_mtime > 900:
                old.unlink(missing_ok=True)
        print(f"[ingest] #{n} {len(df)} avions ({meta['source']}) -> {final.name}", flush=True)
        if args.max_files and n >= args.max_files:
            break
        time.sleep(max(0.0, args.every - (time.time() - t0)))
    print("[ingest] arret", flush=True)


if __name__ == "__main__":
    main()
