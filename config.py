"""Configuration centrale de FlightInsight : tous les chemins sont relatifs au projet
(plus aucun chemin Windows en dur -> le projet tourne sur Windows, Linux et macOS)."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent

DATA = ROOT / "data"
RAW = DATA / "raw"
PROCESSED = DATA / "processed"
STREAM = DATA / "stream"
STREAM_IN = STREAM / "incoming"
STREAM_OUT = STREAM / "output"
STREAM_LOGS = STREAM / "logs"
STREAM_CKPT = STREAM / "checkpoints"

MODELS = ROOT / "models"
RESULTS = ROOT / "results"
RES_ML = RESULTS / "ml"
RES_GRAPH = RESULTS / "graph"
RES_BENCH = RESULTS / "benchmark"

# Retard "officiel" (norme DOT / FAA) : un vol est en retard s'il arrive avec >= 15 min.
DELAY_THRESHOLD = 15


def p(path: Path) -> str:
    """Chemin sous forme de chaine acceptee par Spark (slashs, y compris sous Windows)."""
    return Path(path).as_posix()


def processed(name: str) -> str:
    return p(PROCESSED / name)


KAGGLE = RAW / "kaggle"  # emplacement des CSV Kaggle d'origine (facultatif : seulement pour regenerer l'echantillon)


def kaggle(name: str) -> str:
    f = KAGGLE / name
    if not f.exists():
        raise SystemExit(
            f"Fichier introuvable : {f}\n"
            "Ce script part des CSV Kaggle d'origine ('Flight Delays and Cancellations 2015').\n"
            "Place flights.csv, airlines.csv et airports.csv dans data/raw/kaggle/ puis relance.\n"
            "(Les donnees nettoyees sont deja fournies dans data/processed : l'application n'en a pas besoin.)")
    return p(f)


for _d in (STREAM_IN, STREAM_OUT, STREAM_LOGS, MODELS, RES_ML, RES_GRAPH, RES_BENCH):
    _d.mkdir(parents=True, exist_ok=True)
