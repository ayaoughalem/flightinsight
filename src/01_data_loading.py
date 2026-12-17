import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


from pyspark.sql import SparkSession

# 1. Creation de SparkSession
spark = SparkSession.builder \
    .appName("FlightInsight") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

flights_path = config.kaggle("flights.csv")
airlines_path = config.kaggle("airlines.csv")
airports_path = config.kaggle("airports.csv")
# 3. Chargement des trois datasets
flights_df = spark.read.option("header", True) \
    .option("inferSchema", True).csv(flights_path)

airlines_df = spark.read.option("header", True) \
    .option("inferSchema", True).csv(airlines_path)

airports_df = spark.read.option("header", True) \
    .option("inferSchema", True).csv(airports_path)

# 4. Affichage des schemas
print("\n========== FLIGHTS ==========")
flights_df.printSchema()

print("\n========== AIRLINES ==========")
airlines_df.printSchema()

print("\n========== AIRPORTS ==========")
airports_df.printSchema()

# 5. Affichage des premieres lignes
print("\n========== EXEMPLES FLIGHTS ==========")
flights_df.show(5, truncate=False)

print("\n========== EXEMPLES AIRLINES ==========")
airlines_df.show(5, truncate=False)

print("\n========== EXEMPLES AIRPORTS ==========")
airports_df.show(5, truncate=False)

# 6. Dimensions
print("\n========== DIMENSIONS ==========")
print("Flights :", flights_df.count(), "lignes")
print("Airlines :", airlines_df.count(), "lignes")
print("Airports :", airports_df.count(), "lignes")

# 7. Arret de Spark
spark.stop()
