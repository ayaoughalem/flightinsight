import React from 'react'
import { useApi, nf, pct } from '../api.js'
import { Chapter, Card, Table, Callout, Async, Kpis, Kpi } from '../ui.jsx'

const MAP = [
  ['Spark RDD', 'Comparaison RDD / DataFrame, benchmark, PageRank en RDD', 'Spark Lab · src/rdd/09 · src/graph/13'],
  ['Spark DataFrames', 'Nettoyage, agrégations, jointures, Parquet, tableau de bord', 'Analyses des vols · src/03 · utils/queries.py'],
  ['Spark SQL', 'Jointures, HAVING, fonctions fenêtre, plan Catalyst, console SQL', 'Spark Lab (console SQL) · src/sql/05-08'],
  ['Spark Streaming', 'API OpenSky temps réel, Structured Streaming, fenêtres, watermark, alertes', 'Vols en direct · src/live/14-15'],
  ['Spark MLlib', 'Pipelines, 3 classifieurs, 2 régressions, K-Means, modèle sauvegardé', 'Prédiction des retards · src/ml/11-12'],
  ['Spark GraphX (équivalent)', 'Sommets/arêtes, PageRank, composantes, résilience du réseau', 'Réseau aérien · src/graph/13'],
]
const Q = [
  ['Quelle compagnie a le plus de retards ?', 'Analyses · onglet Compagnies'],
  ['Quels aéroports sont les plus perturbés ?', 'Analyses · onglet Aéroports & routes'],
  ['Quels mois présentent le plus de retards ?', 'Analyses · onglet Temps (juin, juillet, décembre)'],
  ['Quelles routes ont les retards moyens les plus élevés ?', 'Analyses et console SQL (requête HAVING)'],
  ['Un vol risque-t-il d’être en retard ?', 'Prédiction · Prédire un vol'],
  ['Quels aéroports sont les plus importants du réseau ?', 'Réseau · Hubs & centralité'],
]

export default function Synthese({ onDone }) {
  const ov = useApi('/overview')
  return (
    <Chapter title="Projet & architecture" tagline="Couverture du cahier des charges, architecture technique, résultats chiffrés et limites." tech={["RDD", "DataFrames", "SQL", "Streaming", "MLlib", "GraphX"]}>
      <Async state={ov}>{(d) => (
        <Kpis>
          <Kpi icon="🧪" label="Classification avant départ" value={`AUC ${nf(d.ml.pre.auc, 2)}`} sub={`F1 ${nf(d.ml.pre.f1, 2)} · limite des données`} color="amber" />
          <Kpi icon="🚀" label="Classification après décollage" value={`AUC ${nf(d.ml.post.auc, 2)}`} sub={`F1 ${nf(d.ml.post.f1, 2)}`} color="green" />
          <Kpi icon="📏" label="Minutes de retard" value={`MAE ${nf(d.reg_post.mae, 1)} min`} sub={`R² ${nf(d.reg_post.r2, 2)}`} color="sky" />
          <Kpi icon="🕸️" label="Réseau" value={`${d.graph.vertices} / ${nf(d.graph.edges)}`} sub={`hub n°1 : ${d.graph.top_pagerank[0].IATA_CODE}`} color="violet" />
        </Kpis>
      )}</Async>
      <Card title="Couverture du cahier des charges"><Table columns={[{ key: 'a', label: 'Technologie' }, { key: 'b', label: 'Ce qui est démontré' }, { key: 'c', label: 'Où' }]} rows={MAP.map(([a, b, c]) => ({ a, b, c }))} max={10} /></Card>
      <Card title="Questions métier du projet"><Table columns={[{ key: 'q', label: 'Question' }, { key: 'r', label: 'Réponse dans le projet' }]} rows={Q.map(([q, r]) => ({ q, r }))} max={10} /></Card>
      <div className="grid2">
        <Callout kind="ok" title="Points forts.">Pipeline complet de la donnée brute à la prédiction · six briques Spark · temps réel avec repli automatique · évaluation sur jeu de test jamais vu · taux historiques calculés sans fuite de données.</Callout>
        <Callout kind="warn" title="Limites assumées.">Échantillon de 5 % des vols 2015 · prédiction avant départ modeste (météo et rotation d’avion absentes) · GraphX remplacé par une implémentation RDD · exécution locale (local[*]) et non sur un cluster.</Callout>
      </div>
      <Card title="Architecture technique">
        <div className="arch">
          <div className="box"><h4>1 · Données</h4><p>Kaggle Flight Delays 2015 → échantillon 300 k vols → nettoyage → <b>Parquet</b></p></div><div className="arrow">➜</div>
          <div className="box"><h4>2 · Moteur Spark</h4><p>RDD · DataFrames · SQL · Streaming · MLlib · graphe, une SparkSession</p></div><div className="arrow">➜</div>
          <div className="box"><h4>3 · API FastAPI</h4><p>Expose chaque calcul Spark en JSON (<code>api.py</code>)</p></div><div className="arrow">➜</div>
          <div className="box"><h4>4 · Plateforme React</h4><p>Tableaux de bord, cartes, prédiction, temps réel</p></div>
        </div>
        <div className="arch" style={{ marginTop: 10 }}><div className="box"><h4>📡 Temps réel</h4><p>API <b>OpenSky Network</b> (ADS-B) → JSON → <b>Structured Streaming</b> → Parquet → plateforme</p></div></div>
      </Card>
      <Callout kind="info" title="Pour aller plus loin.">Jeu complet de 5,8 M de vols · météo en entrée du modèle · rotation d’un même appareil (TAIL_NUMBER) · Kafka comme source de streaming · déploiement YARN / Kubernetes · GraphFrames.</Callout>
    </Chapter>
  )
}
