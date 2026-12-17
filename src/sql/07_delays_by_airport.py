import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FlightInsight_DelaysByAirport") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Charger les données
flights = spark.read.parquet(
    config.processed("flights")
)

airports = spark.read.parquet(
    config.processed("airports")
)

# Créer les vues SQL
flights.createOrReplaceTempView("flights")
airports.createOrReplaceTempView("airports")

# Analyse des retards par aéroport de départ
query = """
SELECT
    a.AIRPORT AS nom_aeroport,
    a.CITY AS ville,
    f.ORIGIN_AIRPORT AS code_aeroport,
    COUNT(*) AS nombre_vols,
    ROUND(AVG(f.DEPARTURE_DELAY), 2) AS retard_moyen
FROM flights f
INNER JOIN airports a
    ON f.ORIGIN_AIRPORT = a.IATA_CODE
WHERE f.CANCELLED = 0
    AND f.DEPARTURE_DELAY IS NOT NULL
GROUP BY
    a.AIRPORT,
    a.CITY,
    f.ORIGIN_AIRPORT
HAVING COUNT(*) >= 50
ORDER BY retard_moyen DESC
LIMIT 15
"""

result = spark.sql(query)

print("\n===== TOP 15 AEROPORTS PAR RETARD MOYEN AU DEPART =====")
result.show(15, truncate=False)

spark.stop()
