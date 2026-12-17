#!/usr/bin/env bash
# Lance FlightInsight sous Linux / macOS. Cree l'environnement virtuel au premier lancement.
cd "$(dirname "$0")"
unset SPARK_HOME PYSPARK_PYTHON PYSPARK_DRIVER_PYTHON
if [ ! -d .venv ]; then
  echo "Premiere installation : creation de l'environnement Python..."
  python3 -m venv .venv && source .venv/bin/activate
  pip install --upgrade pip && pip install -r requirements.txt
else
  source .venv/bin/activate
fi
python api.py
