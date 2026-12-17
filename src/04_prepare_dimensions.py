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
    .appName("FlightInsight_Dimensions") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Chemins des fichiers originaux
airlines_path = config.kaggle("airlines.csv")
airports_path = config.kaggle("airports.csv")

# Chemins de sortie
airlines_output = config.processed("airlines")
airports_output = config.processed("airports")

# Charger les compagnies
airlines = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(airlines_path)

# Charger les aéroports
airports = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(airports_path)

# Afficher les dimensions
print("Nombre de compagnies :", airlines.count())
print("Nombre d'aéroports :", airports.count())

# Enregistrer en Parquet
airlines.write.mode("overwrite").parquet(airlines_output)
airports.write.mode("overwrite").parquet(airports_output)

print("Tables de référence enregistrées en Parquet !")

spark.stop()
