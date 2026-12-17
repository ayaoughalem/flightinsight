import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import config  # noqa: E402  (chemins portables)
import os  # noqa: E402

# meme interpreteur Python pour le driver et les workers (evite 'Python worker failed to connect back' sous Windows)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg


# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("FlightInsight_RDD_vs_DataFrame")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

flights_path = (
    config.processed("flights")
)

# Chargement des données
df = spark.read.parquet(flights_path)

# Conservation des vols non annulés avec un retard connu
df = df.filter(
    (col("CANCELLED") == 0) &
    (col("ARRIVAL_DELAY").isNotNull())
)

# Mise en cache pour utiliser les mêmes données dans les deux méthodes
df.cache()
df.count()

print("\nNombre de vols analysés :", df.count())


# ==========================================
# 2. METHODE RDD
# ==========================================

print("\n===== ANALYSE AVEC RDD =====")

start_rdd = time.time()

# Conversion du DataFrame en RDD
rdd = df.select(
    "AIRLINE",
    "ARRIVAL_DELAY"
).rdd

# Chaque ligne devient :
# (compagnie, (1, retard))
rdd_prepared = rdd.map(
    lambda row: (
        row["AIRLINE"],
        (1, float(row["ARRIVAL_DELAY"]))
    )
)

# Calcul du nombre de vols et de la somme des retards
rdd_result = rdd_prepared.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)

# Calcul du retard moyen
rdd_final = rdd_result.map(
    lambda x: (
        x[0],
        x[1][0],
        round(x[1][1] / x[1][0], 2)
    )
)

# Collecte des résultats
rdd_output = sorted(
    rdd_final.collect(),
    key=lambda x: x[2],
    reverse=True
)

end_rdd = time.time()

for airline, number_flights, average_delay in rdd_output:
    print(
        airline,
        "| Nombre de vols :", number_flights,
        "| Retard moyen :", average_delay
    )

rdd_time = end_rdd - start_rdd


# ==========================================
# 3. METHODE DATAFRAME
# ==========================================

print("\n===== ANALYSE AVEC DATAFRAME =====")

start_df = time.time()

df_result = (
    df.groupBy("AIRLINE")
    .agg(
        count("*").alias("nombre_vols"),
        avg("ARRIVAL_DELAY").alias("retard_moyen")
    )
    .orderBy(col("retard_moyen").desc())
)

df_output = df_result.collect()

end_df = time.time()

for row in df_output:
    print(
        row["AIRLINE"],
        "| Nombre de vols :", row["nombre_vols"],
        "| Retard moyen :", round(row["retard_moyen"], 2)
    )

df_time = end_df - start_df


# ==========================================
# 4. COMPARAISON DES PERFORMANCES
# ==========================================

print("\n===== COMPARAISON DES TEMPS =====")

print("Temps RDD       :", round(rdd_time, 3), "secondes")
print("Temps DataFrame :", round(df_time, 3), "secondes")

if rdd_time < df_time:
    print("RDD est plus rapide sur cette exécution.")
elif df_time < rdd_time:
    print("DataFrame est plus rapide sur cette exécution.")
else:
    print("Les deux méthodes ont des temps similaires.")

# Libération des ressources
df.unpersist()
spark.stop()
