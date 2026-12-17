import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when

# 1. Initialisation de Spark
spark = SparkSession.builder \
    .appName("FlightInsight_DataQuality") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Chargement des données
flights_path = config.kaggle("flights.csv")

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(flights_path)

# 3. Nombre total de vols
total = df.count()

print("\n========== QUALITE DES DONNEES ==========")
print("Nombre total de vols :", total)

# 4. Vérification des valeurs NULL
print("\n========== VALEURS MANQUANTES ==========")

null_counts = df.select([
    sum(when(col(c).isNull(), 1).otherwise(0))
    .alias(c)
    for c in df.columns
])

null_counts.show(truncate=False)

# 5. Nombre de vols annulés
print("\n========== VOLS ANNULES ==========")

df.filter(col("CANCELLED") == 1).count()
cancelled = df.filter(col("CANCELLED") == 1).count()

print("Nombre de vols annulés :", cancelled)
print("Pourcentage :",
      round(cancelled / total * 100, 2), "%")

# 6. Retards d'arrivée manquants
print("\n========== RETARDS D'ARRIVEE ==========")

missing_delay = df.filter(
    col("ARRIVAL_DELAY").isNull()
).count()

print("Retards d'arrivée NULL :", missing_delay)

# 7. Vols non annulés avec retard disponible
valid_delay = df.filter(
    (col("CANCELLED") == 0) &
    col("ARRIVAL_DELAY").isNotNull()
).count()

print("Vols avec retard d'arrivée disponible :", valid_delay)

spark.stop()
