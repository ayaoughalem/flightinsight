import React, { useState } from 'react'
import { useApi, post, nf } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Kpis, Kpi, Loading } from '../ui.jsx'
import { Box, BarChart, Bar, XAxis, YAxis, Tooltip, Cell, Grid, C, tip, ax } from '../charts.jsx'

export default function Rdd({ onDone }) {
  const rdd = useApi('/rdd')
  const [busy, setBusy] = useState(false)
  const [bench, setBench] = useState(null)
  const run = async () => { setBusy(true); try { setBench(await post('/rdd/bench')) } finally { setBusy(false) } }
  return (
    <Chapter title="RDD vs DataFrame" tagline="Le même calcul exécuté avec un RDD et avec un DataFrame, chronométré en direct, plus le benchmark complet." tech={["RDD"]}>
      <Step n="1.1" title="Comment ça marche">
        <p>Un <b>RDD</b> est une collection répartie en partitions, traitée en parallèle. Les <b>transformations</b> (<code>map</code>, <code>filter</code>, <code>reduceByKey</code>) ne calculent rien : elles construisent un plan (le <i>lineage</i>).
          Seule une <b>action</b> (<code>collect</code>, <code>count</code>) déclenche l’exécution.</p>
        <Code title="Retard moyen par compagnie — RDD (src/rdd/09_comparison_rdd_dataframe.py)">{`rdd = (flights.rdd
    .filter(lambda r: r["CANCELLED"] == 0 and r["ARRIVAL_DELAY"] is not None)
    .map(lambda r: (r["AIRLINE"], (float(r["ARRIVAL_DELAY"]), 1)))      # (clé, (somme, 1))
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))                # combine par clé
    .mapValues(lambda v: v[0] / v[1]))                                   # moyenne
result = rdd.collect()                                                   # ACTION : tout s'exécute ici`}</Code>
        <Callout kind="info" title="Pourquoi (somme, 1) ?">La moyenne n’est pas associative, mais le couple (somme, nombre) l’est : Spark peut donc pré-agréger dans chaque partition avant le shuffle (c’est ce que fait <code>reduceByKey</code>).</Callout>
      </Step>

      <Step n="1.2" title="Comparaison en direct">
        <Async state={rdd} text="Exécution du calcul en RDD puis en DataFrame…">{(d) => (
          <>
            <Kpis>
              <Kpi icon="🧱" label="Temps RDD" value={`${nf(d.t_rdd, 2)} s`} sub="Python lambdas · sérialisation ligne à ligne" color="amber" />
              <Kpi icon="⚡" label="Temps DataFrame" value={`${nf(d.t_df, 2)} s`} sub="Catalyst + Tungsten (JVM)" color="sky" />
              <Kpi icon="⚖️" label="Rapport" value={`× ${nf(d.t_rdd / d.t_df, 1)}`} sub={d.same_result ? 'résultats identiques ✓' : 'résultats différents !'} color="green" />
              <Kpi icon="🧩" label="Partitions" value={d.stats.partitions} sub={`parallélisme : ${d.stats.default_parallelism}`} color="violet" />
            </Kpis>
            <div className="grid2">
              <Card title="Retard moyen à l’arrivée par compagnie" sub="Résultat du calcul RDD (min)">
                <Box h={340}><BarChart data={[...d.rows].reverse()} layout="vertical" margin={{ left: 40 }}>
                  <Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="airline" {...ax} width={34} interval={0} /><Tooltip {...tip} formatter={(v) => `${nf(v, 2)} min`} labelFormatter={(l) => d.rows.find((r) => r.airline === l)?.name} />
                  <Bar dataKey="avg_delay" radius={[0, 6, 6, 0]}>{[...d.rows].reverse().map((r, i) => <Cell key={i} fill={r.avg_delay > 5 ? C.rose : r.avg_delay > 0 ? C.amber : C.green} />)}</Bar>
                </BarChart></Box>
              </Card>
              <Card title="Lignée (lineage) du RDD" sub="Ce que Spark a enregistré avant l’action — chaque ligne est une étape ; l’indentation marque un shuffle.">
                <pre className="pre">{d.lineage}</pre>
              </Card>
            </div>
            <Callout kind="key" title="À retenir.">Les deux méthodes donnent le même résultat. Le DataFrame est ici bien plus rapide car l’optimiseur Catalyst travaille sur des colonnes typées, sans repasser par des fonctions Python. Les RDD restent indispensables pour des algorithmes sur mesure (voir le PageRank dans Réseau aérien).</Callout>
          </>
        )}</Async>
      </Step>

      <Step n="1.3" title="Benchmark complet">
        <p>Quatre façons de faire le même calcul, plus l’effet du format (Parquet / CSV) et du cache. Relance-le pour mesurer sur ta machine.</p>
        <button className="primary" onClick={run} disabled={busy}>{busy ? 'Mesure en cours…' : '▶ Relancer le benchmark'}</button>
        <Async state={{ data: bench || rdd.data?.bench, error: null }}>{(b) => (b && b.tests ? (
          <div className="grid3" style={{ marginTop: 12 }}>
            <Card title="Moteurs" sub={`${nf(b.rows)} lignes · médiane de ${b.repeat} essais`}>
              <Box h={230}><BarChart data={b.tests}><Grid /><XAxis dataKey="name" {...ax} tick={{ fill: C.axis, fontSize: 10 }} /><YAxis {...ax} unit=" s" /><Tooltip {...tip} /><Bar dataKey="seconds" fill={C.sky} radius={[6, 6, 0, 0]} /></BarChart></Box>
            </Card>
            <Card title="Format de stockage" sub="Lecture + agrégation"><Box h={230}><BarChart data={b.io}><Grid /><XAxis dataKey="name" {...ax} tick={{ fill: C.axis, fontSize: 11 }} /><YAxis {...ax} unit=" s" /><Tooltip {...tip} /><Bar dataKey="seconds" fill={C.violet} radius={[6, 6, 0, 0]} /></BarChart></Box></Card>
            <Card title="Cache" sub="Même requête répétée"><Box h={230}><BarChart data={b.cache}><Grid /><XAxis dataKey="name" {...ax} tick={{ fill: C.axis, fontSize: 11 }} /><YAxis {...ax} unit=" s" /><Tooltip {...tip} /><Bar dataKey="seconds" fill={C.green} radius={[6, 6, 0, 0]} /></BarChart></Box></Card>
          </div>
        ) : <Loading />)}</Async>
      </Step>
    </Chapter>
  )
}
