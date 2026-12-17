"""Analyse de graphe du reseau aerien (equivalent GraphX en PySpark).

GraphX n'existe qu'en Scala/Java ; en Python on utilise le meme modele (sommets + aretes) avec :
  - PageRank PONDERE implemente a la main sur des RDD (algorithme classique de Spark : join / flatMap / reduceByKey) ;
  - degres entrants / sortants avec les DataFrames ;
  - composantes connexes par propagation d'etiquettes (esprit Pregel).
Sommets = aeroports, aretes orientees = routes (poids = nombre de vols, retard moyen a l'arrivee).
"""
import json
import sys
from operator import add
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

import config
from utils.spark_session import get_spark


P = 4  # partitions explicites : le graphe agrege est petit (quelques milliers d'aretes), inutile d'en avoir 200


def pagerank(spark, edge_rows, vertices_list, iters=20, d=0.85):
    """PageRank pondere par le nombre de vols, avec redistribution de la masse des puits (dangling nodes).

    Algorithme classique de Spark sur RDD : join(links, ranks) -> flatMap(contributions) -> reduceByKey(add).
    `links` et `ranks` partagent le meme partitionneur : le join ne provoque aucun shuffle supplementaire.
    """
    sc = spark.sparkContext
    n = len(vertices_list)
    total_out = {}
    for src, dst, w in edge_rows:
        total_out[src] = total_out.get(src, 0) + w
    links = (sc.parallelize([(src, (dst, w / total_out[src])) for src, dst, w in edge_rows], P)
             .groupByKey(P).mapValues(list).cache())
    sinks = sc.broadcast(set(vertices_list) - set(total_out))
    ranks = sc.parallelize([(v, 1.0 / n) for v in vertices_list], P).partitionBy(P).cache()
    for _ in range(iters):
        dangling = ranks.filter(lambda kv: kv[0] in sinks.value).values().sum()
        contribs = links.join(ranks).flatMap(lambda kv: [(dst, kv[1][1] * w) for dst, w in kv[1][0]])
        summed = contribs.reduceByKey(add, P)
        ranks = ranks.leftOuterJoin(summed).mapValues(
            lambda t: (1 - d) / n + d * ((t[1] or 0.0) + dangling / n)).cache()
        ranks.count()  # materialise l'iteration : evite de recalculer toute la lignee
    return ranks.collectAsMap()


def connected_components(spark, edge_rows, vertices_list):
    """Propagation d'etiquettes : chaque sommet adopte la plus petite etiquette de ses voisins jusqu'a convergence."""
    sc = spark.sparkContext
    und = sc.parallelize([(a, b) for a, b, _ in edge_rows], P).flatMap(lambda t: [t, (t[1], t[0])]).distinct(P).cache()
    labels = sc.parallelize([(v, v) for v in vertices_list], P).partitionBy(P).cache()
    for _ in range(15):
        msgs = und.join(labels).map(lambda kv: (kv[1][0], kv[1][1])).reduceByKey(min, P)
        new = labels.leftOuterJoin(msgs).mapValues(lambda t: t[0] if t[1] is None else min(t[0], t[1])).cache()
        changed = new.join(labels).filter(lambda kv: kv[1][0] != kv[1][1]).count()
        labels = new
        if changed == 0:
            break
    return labels.collectAsMap()


def main():
    spark = get_spark("FlightInsight_Graph", shuffle_partitions=4)
    flights = (spark.read.parquet(config.processed("flights"))
               .filter((F.length("ORIGIN_AIRPORT") == 3) & (F.length("DESTINATION_AIRPORT") == 3)))
    airports = spark.read.parquet(config.processed("airports"))

    edges = (flights.groupBy(F.col("ORIGIN_AIRPORT").alias("src"), F.col("DESTINATION_AIRPORT").alias("dst"))
             .agg(F.count("*").alias("n_flights"),
                  F.avg("ARRIVAL_DELAY").alias("avg_arr_delay"),
                  F.avg("DISTANCE").alias("distance"),
                  F.avg(F.col("CANCELLED").cast("double")).alias("cancel_rate"))
             .cache())
    # le graphe agrege (routes) est minuscule face aux 300 000 vols : on le ramene au driver pour construire les RDD
    edge_rows = [(r["src"], r["dst"], float(r["n_flights"])) for r in edges.select("src", "dst", "n_flights").collect()]
    vertices_list = sorted({e[0] for e in edge_rows} | {e[1] for e in edge_rows})
    print(f"Graphe : {len(vertices_list)} sommets, {len(edge_rows)} aretes (routes)")

    ranks = pagerank(spark, edge_rows, vertices_list)
    comps = connected_components(spark, edge_rows, vertices_list)
    n_comp = len(set(comps.values()))
    print(f"Composantes connexes : {n_comp}")

    deg_out = edges.groupBy("src").agg(F.count("*").alias("out_degree"), F.sum("n_flights").alias("out_flights"),
                                       F.avg("avg_arr_delay").alias("avg_delay_out")).withColumnRenamed("src", "IATA_CODE")
    deg_in = edges.groupBy("dst").agg(F.count("*").alias("in_degree"), F.sum("n_flights").alias("in_flights")).withColumnRenamed("dst", "IATA_CODE")
    nodes = (airports.select("IATA_CODE", "AIRPORT", "CITY", "STATE", "LATITUDE", "LONGITUDE")
             .join(deg_out, "IATA_CODE", "inner").join(deg_in, "IATA_CODE", "left").fillna(0).toPandas())
    nodes["pagerank"] = nodes["IATA_CODE"].map(ranks)
    nodes["component"] = nodes["IATA_CODE"].map(comps)
    nodes = nodes.dropna(subset=["LATITUDE", "LONGITUDE"]).sort_values("pagerank", ascending=False)
    nodes.to_parquet(config.RES_GRAPH / "nodes.parquet", index=False)

    epdf = edges.toPandas()
    coords = nodes.set_index("IATA_CODE")[["LATITUDE", "LONGITUDE"]]
    epdf = epdf[epdf["src"].isin(coords.index) & epdf["dst"].isin(coords.index)].copy()
    epdf["src_lat"] = epdf["src"].map(coords["LATITUDE"]); epdf["src_lon"] = epdf["src"].map(coords["LONGITUDE"])
    epdf["dst_lat"] = epdf["dst"].map(coords["LATITUDE"]); epdf["dst_lon"] = epdf["dst"].map(coords["LONGITUDE"])
    epdf.to_parquet(config.RES_GRAPH / "edges.parquet", index=False)

    (config.RES_GRAPH / "summary.json").write_text(json.dumps({
        "vertices": int(len(nodes)), "edges": int(len(epdf)), "components": int(n_comp),
        "top_pagerank": nodes.head(10)[["IATA_CODE", "pagerank"]].round(5).to_dict("records")}, indent=1))
    print(nodes.head(10)[["IATA_CODE", "CITY", "pagerank", "out_degree", "in_degree"]].to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
