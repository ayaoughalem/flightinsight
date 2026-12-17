"""Orchestrateur : relance les etapes d'analyse / ML / graphe dans le bon ordre.

    python run_pipeline.py            # ML + clustering + graphe + benchmark (~8 min)
    python run_pipeline.py --ml       # seulement l'entrainement MLlib et le K-Means
    python run_pipeline.py --graph    # seulement le graphe (PageRank)
    python run_pipeline.py --clean    # re-genere les Parquet depuis l'echantillon CSV (03) avant le reste
    python run_pipeline.py --fast     # entrainement ML sur 40 % des donnees (test rapide)

Les resultats sont deja fournis dans le projet : ce script ne sert qu'a les recalculer.
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STEPS = {
    "clean": [("Nettoyage de l'echantillon -> Parquet", "src/03_data_cleaning.py", [])],
    "ml": [("MLlib : classification + regression", "src/ml/11_ml_train.py", ["--fast"]),
           ("MLlib : K-Means des aeroports", "src/ml/12_ml_clustering.py", [])],
    "graph": [("Graphe : PageRank, degres, composantes", "src/graph/13_graph_network.py", [])],
    "bench": [("Benchmark RDD / DataFrame / SQL", "src/16_benchmark.py", [])],
}


def main():
    ap = argparse.ArgumentParser()
    for k in STEPS:
        ap.add_argument(f"--{k}", action="store_true")
    ap.add_argument("--fast", action="store_true")
    a = ap.parse_args()
    chosen = [k for k in STEPS if getattr(a, k)] or ["ml", "graph", "bench"]
    t_all = time.time()
    for k in chosen:
        for title, script, opt in STEPS[k]:
            extra = opt if (opt == ["--fast"] and a.fast) else ([] if opt == ["--fast"] else opt)
            print(f"\n=== {title}  ({script})", flush=True)
            t0 = time.time()
            r = subprocess.run([sys.executable, "-W", "ignore", str(ROOT / script), *extra], cwd=ROOT)
            if r.returncode != 0:
                sys.exit(f"Echec de l'etape : {script}")
            print(f"    termine en {time.time() - t0:.0f} s", flush=True)
    print(f"\nTout est termine en {time.time() - t_all:.0f} s. Lance maintenant : python api.py")


if __name__ == "__main__":
    main()
