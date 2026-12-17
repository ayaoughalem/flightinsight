import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

# 1. Initialiser Spark
spark = SparkSession.builder \
    .appName("FlightInsight_DataCleaning") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Définir les chemins
flights_path = config.p(config.RAW / "flights_sample")
output_path = config.processed("flights")

# 3. Charger l'échantillon
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(flights_path)

print("========== AVANT NETTOYAGE ==========")
print("Nombre de lignes :", df.count())

# 4. Supprimer les espaces inutiles dans les codes
df = df.withColumn("AIRLINE", trim(col("AIRLINE"))) \
       .withColumn("ORIGIN_AIRPORT", trim(col("ORIGIN_AIRPORT"))) \
       .withColumn("DESTINATION_AIRPORT", trim(col("DESTINATION_AIRPORT")))

# 5. Supprimer les lignes où les informations essentielles manquent
df_clean = df.dropna(
    subset=[
        "YEAR",
        "MONTH",
        "DAY",
        "AIRLINE",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "CANCELLED"
    ]
)

# 6. Vérifier les valeurs des dates et des indicateurs
df_clean = df_clean.filter(
    (col("MONTH").between(1, 12)) &
    (col("DAY").between(1, 31)) &
    (col("CANCELLED").isin(0, 1)) &
    (col("DIVERTED").isin(0, 1))
)

# 7. Supprimer les doublons exacts
df_clean = df_clean.dropDuplicates()

print("\n========== APRES NETTOYAGE ==========")
print("Nombre de lignes :", df_clean.count())

# 8. Vérifier les vols annulés
cancelled = df_clean.filter(col("CANCELLED") == 1).count()
print("Vols annulés conservés :", cancelled)

# 9. Enregistrer au format Parquet
df_clean.write \
    .mode("overwrite") \
    .parquet(output_path)

print("\nDonnées nettoyées enregistrées en Parquet !")
print("Chemin :", output_path)

spark.stop()
