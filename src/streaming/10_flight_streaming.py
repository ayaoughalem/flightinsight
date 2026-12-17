import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import config  # noqa: E402  (chemins portables)


import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    pmod,
    lit,
    window,
    avg,
    concat
)

# ==========================================
# 1. CONFIGURATION DE PYTHON ET SPARK
# ==========================================

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .appName("FlightInsight_Structured_Streaming")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n===== FLIGHTINSIGHT - SPARK STREAMING =====")
print("Simulation du flux de vols en temps réel...")


# ==========================================
# 2. CREATION DU FLUX DE VOLS
# ==========================================

# Le générateur rate produit des événements en continu.
# Chaque événement possède une date et une valeur numérique.

stream = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 5)
    .load()
)

# Création de données fictives à partir de la valeur du flux.
# Le retard varie entre 0 et 120 minutes.

flights_stream = (
    stream
    .withColumn(
        "flight_id",
        concat(lit("FL"), col("value").cast("string"))
    )
    .withColumn(
        "airline",
        when(pmod(col("value"), lit(4)) == 0, "AA")
        .when(pmod(col("value"), lit(4)) == 1, "DL")
        .when(pmod(col("value"), lit(4)) == 2, "UA")
        .otherwise("WN")
    )
    .withColumn(
        "arrival_delay",
        pmod(col("value") * lit(17), lit(121))
    )
)

# Affichage de quelques informations du flux
print("\nColonnes du flux :")
flights_stream.printSchema()


# ==========================================
# 3. DETECTION DES RETARDS > 60 MINUTES
# ==========================================

print("\n===== ALERTES : RETARD SUPERIEUR A 60 MINUTES =====")

delayed_flights = flights_stream.filter(
    col("arrival_delay") > 60
)

query_alerts = (
    delayed_flights
    .select(
        "flight_id",
        "airline",
        "arrival_delay",
        "timestamp"
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)


# ==========================================
# 4. RETARD MOYEN PAR COMPAGNIE ET FENETRE
# ==========================================

print("\n===== RETARD MOYEN PAR COMPAGNIE =====")

average_delays = (
    flights_stream
    .withWatermark("timestamp", "10 seconds")
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("airline")
    )
    .agg(
        avg("arrival_delay").alias("average_delay")
    )
)

query_average = (
    average_delays
    .writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)


# ==========================================
# 5. EXECUTION DU STREAMING
# ==========================================

print("\nLe streaming fonctionne pendant 60 secondes...")
print("Les résultats apparaîtront dans la console.")

try:
    spark.streams.awaitAnyTermination(60)

except Exception as e:
    print("Erreur pendant le streaming :", e)

finally:
    print("\nArrêt du streaming...")

    for query in spark.streams.active:
        query.stop()

    spark.stop()

    print("Streaming arrêté correctement.")
