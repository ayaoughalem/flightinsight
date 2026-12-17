# Guide d'utilisation — FlightInsight

## 1. Prérequis

| Élément | Version | Remarque |
|---|---|---|
| Python | 3.10 → 3.13 recommandé (testé en 3.13) | cochez « Add to PATH » sous Windows |
| Java (JDK) | **17 ou 21** | indispensable à Spark ; vérifier avec `java -version` |
| RAM | 4 Go libres minimum | Spark est limité à 3 Go (`FLIGHTINSIGHT_SPARK_MEMORY=2g` pour réduire) |
| Windows uniquement | `winutils.exe` / `HADOOP_HOME` | déjà nécessaire pour écrire du Parquet avec Spark ; si votre projet actuel écrit déjà du Parquet, rien à faire |
| Internet | facultatif | uniquement pour les vols en direct (sinon simulation) et les fonds de carte |

## 2. Installation et lancement

```bash
cd FlightInsight
python -m venv .venv
source .venv/bin/activate            # Windows : .venv\Scripts\activate
pip install -r requirements.txt
python api.py                         # ouvre http://localhost:8000 dans le navigateur
```
L'interface est une application **React** (déjà compilée dans `web/dist`, aucun Node requis). Elle se présente comme une plateforme d'analyse : un module par besoin métier (analyses, prédiction, réseau, vols en direct), les six technologies Spark (RDD, DataFrames, SQL, Streaming, MLlib, GraphX) tournant en arrière-plan.
Raccourcis : `start.bat` (Windows, double-clic) ou `./start.sh` (Linux/macOS).
Au lancement, Spark démarre en **20 à 40 s** (un écran l'indique) ; ensuite tout est mis en cache.

> Les données nettoyées (`data/processed`), les modèles (`models/`) et les résultats (`results/`) sont **fournis** :
> aucune étape de préparation n'est nécessaire pour utiliser l'application.

## 3. Les modules de la plateforme

Menu de gauche, groupe **Plateforme** :

- **Tableau de bord** — indicateurs globaux, retard par mois, classement des compagnies, hubs du réseau, accès rapide aux modules.
- **Analyses des vols** — filtres *Mois* et *Compagnies* ; onglets *Temps* (mois, jours, carte de chaleur heure × jour), *Compagnies* (classement, ponctualité vs annulations), *Aéroports & routes* (aéroports perturbés, routes les plus en retard / fréquentées), *Causes*. Calculé par DataFrames et Spark SQL.
- **Prédiction des retards** — *Prédire un vol* (probabilité de retard ≥ 15 min, minutes attendues, explication par facteur ; case « le vol a décollé » pour le modèle après décollage), *Performance des modèles* (AUC, F1, ROC, matrice de confusion), *Profils d'aéroports* (K-Means). MLlib.
- **Réseau aérien** — carte du réseau, hubs PageRank, plus court chemin (moins d'escales / moins de retard) et simulation « et si ce hub fermait ? ». GraphX est Scala-only : l'algorithme est écrit avec des RDD.
- **Vols en direct** — avions orientés sur la carte (API OpenSky, sinon simulation signalée par un badge « SIMULATION »), analyse Spark SQL de l'instantané, et pipeline Structured Streaming (fenêtres 30 s, watermark, alertes squawk) démarrable / arrêtable depuis la page.

Groupe **Outils** :

- **Spark Lab** — console SQL en lecture seule (tables `flights`, `airlines`, `airports`), plans Catalyst (*formatted / extended / cost*), comparaison RDD vs DataFrame et benchmark.
- **Projet & architecture** — couverture du cahier des charges, questions métier, architecture technique, résultats et limites.

Chaque page affiche les technologies Spark qui la propulsent ; le bloc repliable « ⚙️ Comment ça marche » montre le code Spark réel du projet.

## 4. Recalculer les résultats (facultatif)

```bash
python run_pipeline.py              # ML + K-Means + graphe + benchmark (~8 min)
python run_pipeline.py --ml --fast  # test rapide du ML (40 % des données)
python src/ml/11_ml_train.py        # ou chaque script séparément
python src/ml/12_ml_clustering.py
python src/graph/13_graph_network.py
python src/16_benchmark.py
```
Scripts de la première phase du projet (inchangés dans leur logique, chemins rendus portables) :
`src/01_data_loading.py`, `02_data_quality.py`, `02_create_sample.py`, `03_data_cleaning.py`, `04_prepare_dimensions.py` (ces quatre nécessitent les CSV Kaggle d'origine dans `data/raw/kaggle/`, sauf `03` qui part de l'échantillon fourni),
`src/sql/05→08`, `src/rdd/09`, `src/streaming/10`.

## 5. Vols en direct : API OpenSky

- Source : <https://opensky-network.org> — positions ADS-B, accès anonyme gratuit mais **limité** (quelques centaines de requêtes par jour ; ne descendez pas sous 10 s d'intervalle).
- Pour un quota plus élevé, créez un compte OpenSky puis définissez `OPENSKY_CLIENT_ID` et `OPENSKY_CLIENT_SECRET` (variables d'environnement) avant `python api.py`.
- En cas d'échec (pas d'internet, quota, pare-feu) : en mode **Auto** l'application bascule seule sur la **simulation** (avions fictifs sur de vraies routes entre de vrais aéroports) et l'affiche.
- ⚠️ Les urgences affichées en simulation sont fictives ; en mode EN DIRECT elles proviennent des vrais codes transpondeur.

## 6. Streaming en ligne de commande (2 terminaux)

```bash
# terminal 1 : le moteur Spark (surveille data/stream/incoming/)
python src/live/15_live_stream.py --trigger 10
# terminal 2 : l'ingestion (OpenSky ou simulation)
python src/live/14_live_ingest.py --region "Europe" --every 10 --mode auto
# arrêt propre : créer le fichier data/stream/STOP  (ou Ctrl+C)
```
Sorties dans `data/stream/output/` : `kpis`, `windows`, `alerts`, `latest` (Parquet).

## 7. Scénario de démonstration (≈ 7 min)

1. **Tableau de bord** (30 s) : indicateurs, architecture, technologies.
2. **Analyses des vols** (1 min 30) : filtrer sur *Juillet*, carte de chaleur, compagnies, routes, causes.
3. **Prédiction** (1 min 30) : JFK→LAX en juin 17 h, activer « le vol a décollé » ; onglet *Performance* : pourquoi l'AUC avant départ est modeste (0,64).
4. **Réseau aérien** (1 min) : PageRank (ATL en tête), simuler la fermeture d'ATL.
5. **Vols en direct** (1 min) : carte, analyse Spark SQL, démarrer le pipeline Structured Streaming.
6. **Spark Lab** (1 min 30) : une requête SQL, le plan Catalyst, RDD vs DataFrame.

## 8. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Java introuvable` | JDK absent du PATH | installer Temurin 17/21 ; définir `JAVA_HOME` |
| `Python worker failed to connect back` | interpréteur Python différent pour driver/workers | déjà corrigé (`utils/spark_session.py` impose `sys.executable`) ; relancer depuis le venv |
| Erreur `winutils` / `HADOOP_HOME` (Windows) | Hadoop natif manquant pour écrire | installer winutils et définir `HADOOP_HOME` (nécessaire uniquement pour **écrire** : entraînement, nettoyage) |
| Page « modèles non entraînés » | dossier `models/` supprimé | `python src/ml/11_ml_train.py` |
| Carte vide / fond noir | pas d'internet (fonds de carte Carto) | les avions et les points restent affichés ; reconnecter |
| Streaming : « en attente du premier micro-lot » | Spark démarre (~15–20 s) | patienter ; consulter l'expander *Journaux* |
| Port 8000 occupé | autre programme actif | `python api.py --port 8001` |
| `JavaPackage object is not callable` | mauvaise version de Java, ou ancien `SPARK_HOME` (Spark 3.x) | Java **17 ou 21** ; `set SPARK_HOME=` (déjà géré par `start.bat`) |
| `getSubject is not supported` | Java 25 | installer Java 21 et pointer `JAVA_HOME` dessus |
| Page blanche / « Démarrage d'Apache Spark… » long | la JVM démarre (~20–40 s) | patienter, l'écran se met à jour tout seul |
| Manque de mémoire | JVM trop gourmande | `set FLIGHTINSIGHT_SPARK_MEMORY=2g` (Windows) / `export …` |

## 9. Pour aller plus loin
Jeu complet de 5,8 M de vols (`02_create_sample.py` avec `fraction=1`), météo (API) pour améliorer la prédiction avant départ,
chaîne de rotation d'un même appareil (`TAIL_NUMBER`), Kafka comme source de streaming, déploiement sur un cluster (YARN / Kubernetes), GraphFrames.


## 10. Développeurs (modifier l'interface)
```bash
cd web && npm install
npm run dev      # http://localhost:5173 (proxy vers l'API sur le port 8000, lancer python api.py avant)
npm run build    # régénère web/dist
```
