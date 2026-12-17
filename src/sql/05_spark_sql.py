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
    .appName("FlightInsight_SparkSQL") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Charger les tables Parquet
flights = spark.read.parquet(
    config.processed("flights")
)

airlines = spark.read.parquet(
    config.processed("airlines")
)

# Créer les vues SQL
flights.createOrReplaceTempView("flights")
airlines.createOrReplaceTempView("airlines")

# Analyse : retard moyen par compagnie
query = """
SELECT
    a.AIRLINE AS compagnie,
    f.AIRLINE AS code_compagnie,
    COUNT(*) AS nombre_vols,
    ROUND(AVG(f.ARRIVAL_DELAY), 2) AS retard_moyen
FROM flights f
INNER JOIN airlines a
    ON f.AIRLINE = a.IATA_CODE
WHERE f.CANCELLED = 0
    AND f.ARRIVAL_DELAY IS NOT NULL
GROUP BY a.AIRLINE, f.AIRLINE
ORDER BY retard_moyen DESC
"""

result = spark.sql(query)

print("\n===== RETARD MOYEN PAR COMPAGNIE =====")
result.show(20, truncate=False)

spark.stop()
