<div align="center">

# ✈️ FlightInsight

### Plateforme Big Data d'analyse et de prédiction des retards aériens avec Apache Spark

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-4.3-E25A1C?logo=apachespark&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![React](https://img.shields.io/badge/React-18-61DAFB?logo=react&logoColor=black)
![Java](https://img.shields.io/badge/Java-17%20%7C%2021-ED8B00?logo=openjdk&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

</div>

> **Projet de module :** Processus décisionnel Big Data · EMSI Marrakech · 2026/2027
> **Encadrante :** Pr. Benhaddi Meriem
> **Auteure :** TON NOM COMPLET
<!-- Ajoute ici les autres membres du groupe -->

---

## 📌 En bref

FlightInsight analyse **299 481 vols américains** (Kaggle « Flight Delays 2015 ») avec **les six briques Spark du cours** : RDD, DataFrames, Spark SQL, Structured Streaming, MLlib et un graphe (GraphX n'existant qu'en Scala, il est réalisé avec des RDD). Les calculs sont exécutés **en direct par Spark** et affichés dans une plateforme web sombre de type « cockpit ».

**Ce que la plateforme répond :**

| Question métier | Où la trouver | Technologie |
|---|---|---|
| Quelle compagnie a le plus de retards ? | Analyses des vols → *Compagnies* | DataFrames |
| Quels aéroports sont les plus perturbés ? | Analyses des vols → *Aéroports & routes* | DataFrames, SQL |
| Quels mois sont les plus touchés ? | Tableau de bord, Analyses → *Temps* | DataFrames |
| Quelles routes ont les retards les plus élevés ? | Analyses, Spark Lab (requête `HAVING`) | Spark SQL |
| Mon vol risque-t-il d'être en retard ? | Prédiction des retards | MLlib |
| Quels aéroports structurent le réseau ? | Réseau aérien | RDD (PageRank) |
| Où sont les avions en ce moment ? | Vols en direct | Structured Streaming |

**Résultats principaux (jeu de test : 40 485 vols jamais vus à l'entraînement) :**

- Prédiction **avant le départ** : AUC **0,64** — limite réelle des données (météo et rotation de l'avion inconnues).
- Prédiction **après le décollage** : AUC **0,93**, F1 **0,79**.
- Minutes de retard après décollage : MAE **≈ 9,3 min**, R² **0,83** (référence sans modèle : RMSE 33 min).
- Réseau : **322 aéroports, 4 461 routes**, hub n°1 **ATL** (puis ORD, DFW, DEN).

---

## 📑 Sommaire

1. [Aperçu](#-aperçu)
2. [Architecture](#-architecture)
3. [Données](#-données)
4. [Les six briques Spark](#-les-six-briques-spark)
5. [Résultats](#-résultats)
6. [Limites](#-limites)
7. [Installation et lancement](#-installation-et-lancement)
8. [Structure du dépôt](#-structure-du-dépôt)
9. [API et tests](#-api-et-tests)
10. [Perspectives](#-perspectives)
11. [Licence](#-licence)

---

## 🖼️ Aperçu

**Tableau de bord** — indicateurs globaux, retard par mois, classement des compagnies, hubs du réseau.

![Tableau de bord](docs/img/dashboard.jpg)

**Analyses des vols** — filtres par mois et par compagnie, carte de chaleur heure × jour, aéroports et routes, causes de retard.

![Analyses des vols](docs/img/analyses.jpg)

**Prédiction des retards** — probabilité et minutes de retard, avec l'explication du score par facteur.

![Prédiction](docs/img/prediction.jpg)

**Réseau aérien** — 322 aéroports, 4 461 routes, hubs PageRank, itinéraires, simulation de fermeture d'un hub.

![Réseau aérien](docs/img/network.jpg)

**Vols en direct** — avions sur la carte (OpenSky ou simulation signalée) analysés en Spark SQL, et pipeline Structured Streaming.

![Vols en direct](docs/img/live.jpg)

**Spark Lab** — console SQL en lecture seule, plans d'exécution Catalyst, RDD contre DataFrame, benchmark.

![Spark Lab](docs/img/lab.jpg)

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Kaggle Flight Delays 2015<br/>échantillon 5 %] --> B[Nettoyage PySpark<br/>Parquet]
    B --> C[SparkSession<br/>RDD · DataFrames · SQL<br/>MLlib · graphe]
    O[API OpenSky<br/>ADS-B temps réel] --> S[Structured Streaming<br/>fenêtres · watermark]
    S --> C
    C --> D[API FastAPI<br/>api.py]
    D --> E[Plateforme React<br/>web/]
```

- **Spark** démarre en arrière-plan au lancement de `api.py` (20 à 40 s) ; les résultats sont mis en cache.
- **FastAPI** expose chaque calcul Spark en JSON et sert l'interface React déjà compilée (`web/dist`) : **aucun Node.js n'est nécessaire** pour utiliser le projet.
- **React + Vite** (recharts pour les graphiques, Leaflet pour les cartes) affiche les résultats.

---

## 🗂️ Données

| Élément | Valeur |
|---|---|
| Source | Kaggle « Flight Delays 2015 » (vols intérieurs US) |
| Échantillon utilisé | 299 481 vols (5 % de l'année) |
| Dimensions | 14 compagnies, 322 aéroports |
| Format de travail | Parquet (`data/processed/`) |
| Étiquette de classification | retard à l'arrivée **≥ 15 minutes** (19,3 % des vols) |
| Découpage ML | 188 644 entraînement · 40 259 validation · 40 485 test |
| Variables | 24 (horaire, route, compagnie, saison, taux historiques…) |

Les taux historiques par compagnie, aéroport et route sont **calculés sur l'entraînement uniquement**, pour éviter toute fuite de données vers le test.
Les CSV Kaggle d'origine (lourds) ne sont pas versionnés ; les données nettoyées, les modèles entraînés et les résultats sont **fournis** : l'application démarre immédiatement.

---

## ⚡ Les six briques Spark

| Technologie | Ce qui est démontré | Où dans le code |
|---|---|---|
| **RDD** | `map`, `filter`, `reduceByKey`, lignage (`toDebugString`), comparaison RDD vs DataFrame | `src/rdd/09_*`, `utils/bench.py` |
| **DataFrames** | nettoyage, agrégations, jointures, Parquet, tableau de bord filtrable | `src/03_*`, `utils/queries.py` |
| **Spark SQL** | jointures, `HAVING`, fonctions fenêtre, plans Catalyst, console | `src/sql/05-08_*`, `api.py` |
| **Structured Streaming** | source fichier, fenêtres de 30 s, watermark, alertes squawk, `foreachBatch` | `src/live/14-15_*`, `src/streaming/10_*` |
| **MLlib** | `Pipeline`, régression logistique / Random Forest / GBT, régressions, K-Means | `src/ml/11-12_*`, `utils/ml_*.py` |
| **Graphe (équivalent GraphX)** | PageRank pondéré en RDD, composantes connexes, plus court chemin, fermeture d'un hub | `src/graph/13_*` |

---

## 📊 Résultats

### Classification : un vol arrivera-t-il avec ≥ 15 min de retard ?

| Scénario | Modèle | AUC | F1 |
|---|---|---:|---:|
| **Avant le départ** | Régression logistique | 0,643 | 0,367 |
| | **Random Forest** (retenu) | 0,643 | 0,370 |
| | GBT | 0,643 | 0,366 |
| **Après le décollage** | **GBT** (retenu) | **0,928** | **0,791** |

### Régression : combien de minutes de retard ?

| Scénario | Modèle | RMSE (min) | MAE (min) | R² |
|---|---|---:|---:|---:|
| Référence (sans modèle) | moyenne | 33,0 | — | — |
| Avant le départ | GBT | 32,5 | 20,2 | 0,03 |
| Après le décollage | Régression linéaire | 16,3 | 10,1 | 0,76 |
| Après le décollage | **GBT** (retenu) | **13,5** | **9,3** | **0,83** |

### Profils d'aéroports et réseau

- **K-Means (k = 5)** sur les indicateurs de retard, trafic et annulations, avec silhouette pour choisir k.
- **Réseau** : 322 sommets, 4 461 arêtes, **1 seule composante connexe** ; hubs PageRank : ATL, ORD, DFW, DEN, LAX, IAH.

### Benchmark Spark (294 138 lignes, 2 partitions, moyenne de 3 essais)

| Test | Temps (s) |
|---|---:|
| RDD `reduceByKey` | 1,08 |
| RDD `groupByKey` | 0,90 |
| DataFrame | 0,32 |
| Spark SQL | 0,26 |
| Lecture Parquet | 0,22 |
| Lecture CSV (`inferSchema`) | 1,29 |

Les DataFrames et Spark SQL sont environ **3 à 4 fois plus rapides** que les RDD, car l'optimiseur Catalyst et l'exécution Tungsten travaillent sur des colonnes typées. À cette petite taille, `groupByKey` n'est pas plus lent que `reduceByKey` : l'écart n'apparaît que sur de gros volumes.

---

## ⚠️ Limites

- **Avant le départ, la prédiction est modeste (AUC 0,64).** Les trois modèles font quasiment jeu égal : le facteur limitant est l'information disponible (la météo et la rotation de l'avion sont absentes), pas l'algorithme. Après décollage, le retard au départ rend la prédiction fiable (AUC 0,93).
- **Échantillon de 5 %** des vols 2015 ; exécution locale (`local[*]`), pas sur un cluster.
- **Vols d'octobre** : la source Kaggle contient des codes d'aéroport numériques ; ces vols sont exclus des analyses par aéroport et du ML (conservés pour les statistiques par compagnie).
- **GraphX est Scala-only** : le graphe est réalisé en PySpark avec des RDD, selon les mêmes concepts.
- **Vols en direct** : l'API OpenSky anonyme est limitée en débit. Sans accès, la page bascule sur une **simulation clairement signalée** par un badge « SIMULATION ». Le test en conditions réelles dépend de l'accès réseau de la machine.
- Les fonds de carte (CARTO / OpenStreetMap) nécessitent une connexion internet.

---

## 🚀 Installation et lancement

**Prérequis :** Python 3.10+, **Java 17 ou 21** (Spark 4 ne fonctionne pas avec Java 8, 11 ou 25), Git.

> ⚠️ **Windows :** clone le projet dans un chemin **sans espace ni parenthèses** (par exemple `C:\FlightInsight`). Un chemin comme `Mes Documents (1)` fait échouer le lanceur de Spark.

```bash
git clone https://github.com/ayaoughalem/flightinsight.git
cd flightinsight

python -m venv .venv
# Windows (cmd)
.venv\Scripts\activate
# Linux / macOS
# source .venv/bin/activate

pip install -r requirements.txt
python api.py          # ouvre http://localhost:8000
```

Sous Windows, un double-clic sur `start.bat` fait les mêmes étapes.
Si une ancienne installation de Spark existe sur la machine, neutralise-la pour la session : `set SPARK_HOME=` (cmd) — `start.bat` le fait automatiquement.

**Options :**

```bash
python api.py --port 8001        # autre port
python api.py --no-browser       # ne pas ouvrir le navigateur
```

**Dépannage rapide :**

| Message | Cause | Solution |
|---|---|---|
| `JavaPackage object is not callable` | mauvaise version de Java ou ancien `SPARK_HOME` | Java 21 + `set SPARK_HOME=` |
| `getSubject is not supported` | Java 25 | installer Java 21, pointer `JAVA_HOME` dessus |
| `JAVA_GATEWAY_EXITED` | Java introuvable ou mémoire insuffisante | vérifier `java -version`, essayer `set FLIGHTINSIGHT_SPARK_MEMORY=1g` |
| `... était inattendu` | chemin du projet avec espace ou parenthèses | déplacer le projet dans un chemin simple |

Guide complet : [`docs/GUIDE_UTILISATION.md`](docs/GUIDE_UTILISATION.md) · Spécifications : [`docs/SPECIFICATIONS.md`](docs/SPECIFICATIONS.md).

**Développer l'interface (facultatif, nécessite Node.js) :**

```bash
cd web
npm install
npm run dev      # http://localhost:5173, proxy vers l'API (lancer python api.py avant)
npm run build    # régénère web/dist
```

---

## 📁 Structure du dépôt

```text
flightinsight/
├── README.md
├── LICENSE
├── api.py                    # serveur FastAPI : exécute Spark, sert l'interface
├── config.py                 # chemins et paramètres
├── requirements.txt
├── start.bat / start.sh      # lancement en un clic
├── run_pipeline.py           # rejoue toute la chaîne Spark (optionnel)
├── web/                      # interface React
│   ├── src/                  #   sources (pages, graphiques, cartes)
│   └── dist/                 #   version compilée (aucun Node requis)
├── utils/                    # session Spark, requêtes, client OpenSky, MLlib, benchmark
├── src/                      # scripts Spark en ligne de commande
│   ├── 01-04_*.py            #   chargement, qualité, échantillon, nettoyage
│   ├── sql/05-08_*.py        #   analyses Spark SQL
│   ├── rdd/09_*.py           #   RDD vs DataFrame
│   ├── streaming/10_*.py     #   démo Structured Streaming
│   ├── ml/11-12_*.py         #   MLlib : classification, régression, K-Means
│   ├── graph/13_*.py         #   graphe : PageRank, composantes
│   ├── live/14-15_*.py       #   ingestion OpenSky + streaming
│   └── 16_benchmark.py
├── data/processed/           # Parquet nettoyés (vols, compagnies, aéroports)
├── models/                   # PipelineModel MLlib et encodages
├── results/                  # métriques, clusters, graphe, benchmark
├── docs/                     # guide d'utilisation, spécifications, captures
└── tests/                    # tests de fumée de l'API (pytest)
```

---

## 🔌 API et tests

Principaux points d'accès (tous en `GET` sauf mention) :

| Route | Rôle |
|---|---|
| `/api/status` | état de Spark (prêt, version, Java) |
| `/api/overview` | indicateurs du tableau de bord |
| `/api/dataframes?months=&airlines=` | agrégations filtrables |
| `POST /api/sql` | requête SQL en lecture seule (`SELECT` / `WITH`) |
| `/api/sql/explain` | plan d'exécution Catalyst |
| `/api/rdd` · `POST /api/rdd/bench` | RDD vs DataFrame, benchmark |
| `POST /api/ml/predict` | probabilité et minutes de retard d'un vol |
| `/api/graph` · `/api/graph/path` · `/api/graph/closure` | réseau, itinéraires, fermeture d'un hub |
| `/api/live` | avions en direct analysés en Spark SQL |
| `POST /api/stream/start` · `/stop` | pipeline Structured Streaming |

```bash
pip install -r requirements-dev.txt
python -m pytest -q tests
```

---

## 🔭 Perspectives

- Jeu complet de 5,8 millions de vols, et exécution sur un vrai cluster (YARN ou Kubernetes).
- Ajout de la **météo** et de la **rotation d'un même appareil** (`TAIL_NUMBER`) comme variables : ce sont les informations qui manquent à la prédiction avant départ.
- Kafka comme source de streaming à la place des fichiers JSON.
- Implémentation avec GraphFrames pour comparer avec la version RDD.

---

## 📜 Licence

Code publié sous licence [MIT](LICENSE). Les données proviennent du jeu public Kaggle « Flight Delays 2015 » (U.S. Department of Transportation) ; les positions d'avions en direct proviennent de l'[OpenSky Network](https://opensky-network.org/).
