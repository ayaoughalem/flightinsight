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
    .appName("FlightInsight_DelaysByRoute") \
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

# Identifier les routes les plus touchées
query = """
SELECT
    CONCAT(f.ORIGIN_AIRPORT, ' -> ', f.DESTINATION_AIRPORT) AS route,
    origin.CITY AS ville_depart,
    destination.CITY AS ville_arrivee,
    COUNT(*) AS nombre_vols,
    ROUND(AVG(f.ARRIVAL_DELAY), 2) AS retard_moyen
FROM flights f

INNER JOIN airports origin
    ON f.ORIGIN_AIRPORT = origin.IATA_CODE

INNER JOIN airports destination
    ON f.DESTINATION_AIRPORT = destination.IATA_CODE

WHERE f.CANCELLED = 0
    AND f.ARRIVAL_DELAY IS NOT NULL

GROUP BY
    f.ORIGIN_AIRPORT,
    f.DESTINATION_AIRPORT,
    origin.CITY,
    destination.CITY

HAVING COUNT(*) >= 30

ORDER BY retard_moyen DESC

LIMIT 15
"""

result = spark.sql(query)

print("\n===== TOP 15 ROUTES PAR RETARD MOYEN =====")
result.show(15, truncate=False)

spark.stop()
