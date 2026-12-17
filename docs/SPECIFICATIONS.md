# FlightInsight — Document descriptif et spécifications fonctionnelles

**Module** : Processus décisionnel Big Data — Pr. BENHADDI Meriem — EMSI, année universitaire 2026/2027
**Livrables demandés** : (1) une application implémentant RDD, DataFrames, Spark SQL, Spark Streaming, MLlib, GraphX ; (2) un rapport (objectif, spécifications, étapes d'implémentation).

## 1. Objectif
Concevoir, développer et optimiser une plateforme de traitement de données distribuées avec Spark autour d'un cas d'usage concret : **comprendre et anticiper les retards aériens**.
Le projet part des vols américains 2015 (Kaggle « Flight Delays and Cancellations », échantillon aléatoire de 299 481 vols, 14 compagnies, 322 aéroports) et ajoute une dimension **temps réel** (positions ADS-B d'OpenSky Network).

## 2. Utilisateurs cibles
- **Analyste exploitation** : repère les aéroports, routes, créneaux et causes de retard.
- **Passager / agent de voyage** : estime le risque de retard d'un vol et compare les compagnies.
- **Étudiant / enseignant** : observe chaque brique Spark à l'œuvre (benchmark, plan d'exécution, streaming).

## 3. Spécifications fonctionnelles

| Réf. | Fonctionnalité | Technologie Spark | Où |
|---|---|---|---|
| F1 | Charger, contrôler la qualité, échantillonner et nettoyer les données brutes (types, doublons, valeurs invalides) | DataFrames | `src/01-04` |
| F2 | Stocker les tables nettoyées en Parquet (vols, compagnies, aéroports) | Parquet | `data/processed` |
| F3 | Indicateurs : volume, retard moyen, % ≥ 15 min, annulations, déroutements, filtres mois/compagnies | DataFrames | Dashboard |
| F4 | Analyses SQL : compagnies, mois, aéroports, routes (jointures, `HAVING`, fonctions fenêtre) | Spark SQL | `src/sql`, Dashboard, Spark Lab |
| F5 | Causes de retard et d'annulation, carte de chaleur heure × jour, retard quotidien | DataFrames | Dashboard |
| F6 | Comparer RDD (`reduceByKey`, `groupByKey`), DataFrame et SQL ; Parquet vs CSV ; effet du cache | RDD / Catalyst | `src/rdd/09`, Spark Lab |
| F7 | Modéliser le réseau en graphe : degrés, PageRank pondéré, composantes connexes | RDD (équivalent GraphX) | `src/graph/13`, Réseau |
| F8 | Itinéraires (moins d'escales / moins de retard) et simulation de fermeture d'un hub | graphe | Réseau |
| F9 | Classer un vol « en retard ≥ 15 min » : régression logistique, Random Forest, GBT ; scénarios avant départ / après décollage | MLlib Pipeline | `src/ml/11`, Prédiction IA |
| F10 | Prédire les minutes de retard (régression linéaire, GBT) | MLlib | idem |
| F11 | Segmenter les aéroports (K-Means, k choisi par silhouette) | MLlib | `src/ml/12` |
| F12 | Formulaire de prédiction avec explication des facteurs de risque | MLlib (inférence) | Prédiction IA |
| F13 | Suivi des avions en direct (position, cap, altitude, vitesse, phase, urgences) avec bascule simulation | API REST | Vols en direct |
| F14 | Ingestion continue → traitement par micro-lots, fenêtres 30 s, watermark, alertes ; démarrage/arrêt depuis l'interface | Structured Streaming | `src/live/14-15`, Streaming |
| F15 | Console SQL en lecture seule et plan d'exécution Catalyst | Spark SQL | Spark Lab |

## 4. Exigences non fonctionnelles
- **Portabilité** : chemins relatifs (`config.py`), même interpréteur Python pour driver et workers, aucun chemin Windows en dur.
- **Performance** : Parquet colonnaire, `persist()` du DataFrame des vols, `st.cache_data` des requêtes, partitions explicites sur le graphe (4).
- **Robustesse** : repli automatique sur la simulation si l'API est indisponible ; arrêt propre du streaming (fichier `STOP`) ; écriture atomique des fichiers d'échange.
- **Reproductibilité** : graines fixes (split 70/15/15 : seed 42), `run_pipeline.py`, tests de fumée.
- **Sécurité** : console SQL limitée à `SELECT`/`WITH` ; aucun secret en dur (jeton OpenSky par variables d'environnement).

## 5. Architecture
```
 Kaggle CSV ─► Spark (nettoyage, DataFrames) ─► Parquet ─┬─► Spark SQL / DataFrames ─► Dashboard
                                                         ├─► RDD (PageRank, composantes) ─► Réseau
                                                         └─► MLlib (Pipeline, K-Means) ─► models/ ─► Prédiction IA
 OpenSky API ─► 14_live_ingest (JSON) ─► Structured Streaming (15) ─► Parquet (kpis, windows, alerts, latest) ─► Streaming Spark
                └► client direct + simulateur ─► Vols en direct
```

## 6. Méthodologie ML
- **Cible** : `ARRIVAL_DELAY ≥ 15` (norme DOT/FAA) — 19,3 % de vols en retard (classe minoritaire).
- **Découpage** : 70 % entraînement (188 644) / 15 % validation (40 259) / 15 % test (40 485), graine 42.
- **Variables** (24 + compagnie one-hot) : mois, jour, heure, week-end, distance, durée programmée + **encodages cibles lissés** (taux de retard et retard moyen par aéroport, compagnie, heure, mois, jour, route, aéroport×heure, compagnie×aéroport), **calculés sur l'entraînement uniquement** (pas de fuite) ; scénario « après décollage » : + retard au départ.
- **Évaluation** : AUC, AUC-PR, F1, précision, rappel ; seuil choisi sur la validation (maximise le F1) ; régression : RMSE, MAE, R² face à une référence « prédire la moyenne ».
- **Résultats (test)** : avant départ AUC ≈ 0,64 (3 modèles équivalents) ; après décollage **AUC 0,93, F1 0,79** ; minutes : MAE ≈ 9,3 min, R² 0,83 (avant départ R² ≈ 0,03).
- **Lecture honnête** : avant le départ, les causes dominantes (météo, rotation de l'avion) ne sont pas dans les données ; le résultat modeste est réaliste et documenté dans l'application.

## 7. Étapes d'implémentation (rapport)
1. Choix du cas d'usage et du jeu de données ; chargement, schéma, qualité (valeurs manquantes, doublons).
2. Échantillonnage (300 000 vols) et nettoyage ; export Parquet ; tables de référence.
3. Analyses Spark SQL et DataFrames ; comparaison RDD / DataFrame.
4. Prototype de Structured Streaming (source `rate`) puis flux réel (OpenSky) avec fenêtres et watermark.
5. Modélisation MLlib (pipelines, comparaison, sauvegarde), K-Means.
6. Graphe du réseau aérien (PageRank sur RDD, composantes).
7. Application web : API FastAPI (Spark) + plateforme React (tableau de bord, analyses, prédiction, réseau, vols en direct, Spark Lab, projet), mise en cache, tests de fumée de l'API.
8. Documentation, guide d'utilisation, scénario de démonstration.

## 8. Limites et perspectives
Échantillon de 5 % ; codes d'aéroport numériques en octobre (exclus des analyses par aéroport) ; GraphX remplacé par une implémentation PySpark ; absence de météo ; exécution locale (`local[*]`).
Perspectives : jeu complet 5,8 M de vols, météo en entrée du modèle, rotation d'appareil, Kafka, cluster, GraphFrames.
