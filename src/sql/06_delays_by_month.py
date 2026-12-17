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
    .appName("FlightInsight_DelaysByMonth") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Charger les vols nettoyés
flights = spark.read.parquet(
    config.processed("flights")
)

# Créer une vue SQL
flights.createOrReplaceTempView("flights")

# Calculer les retards par mois
query = """
SELECT
    MONTH AS mois,
    COUNT(*) AS nombre_vols,
    ROUND(AVG(ARRIVAL_DELAY), 2) AS retard_moyen,
    ROUND(MAX(ARRIVAL_DELAY), 2) AS retard_maximum,
    ROUND(AVG(DEPARTURE_DELAY), 2) AS retard_depart_moyen
FROM flights
WHERE CANCELLED = 0
    AND ARRIVAL_DELAY IS NOT NULL
GROUP BY MONTH
ORDER BY MONTH
"""

result = spark.sql(query)

print("\n===== ANALYSE DES RETARDS PAR MOIS =====")
result.show(12, truncate=False)

spark.stop()
