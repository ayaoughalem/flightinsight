@echo off
REM Lance FlightInsight sous Windows (double-clic). Cree l'environnement virtuel au premier lancement.
cd /d %~dp0
REM Un ancien SPARK_HOME (ex. Spark 3.x) casserait PySpark : on l'ignore pour cette session.
set SPARK_HOME=
set PYSPARK_PYTHON=
set PYSPARK_DRIVER_PYTHON=
if not exist .venv (
  echo Premiere installation : creation de l'environnement Python...
  python -m venv .venv
  call .venv\Scripts\activate.bat
  python -m pip install --upgrade pip
  pip install -r requirements.txt
) else (
  call .venv\Scripts\activate.bat
)
echo Demarrage de FlightInsight - le navigateur s'ouvre tout seul (http://localhost:8000)
python api.py
pause
