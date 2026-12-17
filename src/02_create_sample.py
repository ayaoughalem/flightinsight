import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FlightInsight_Sampling") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Chemin du dataset original
flights_path = config.kaggle("flights.csv")

# Charger les vols
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(flights_path)

print("Nombre de lignes initial :", df.count())

# Sélectionner 300 000 vols aléatoirement
sample = df.sample(
    withReplacement=False,
    fraction=300000 / 5819079,
    seed=42
)

# Limiter exactement à 300 000 lignes
sample = sample.limit(300000)

print("Nombre de lignes échantillon :", sample.count())

# Enregistrer en CSV
output_path = config.p(config.RAW / "flights_sample")

sample.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(output_path)

print("Echantillon créé avec succès !")

spark.stop()
