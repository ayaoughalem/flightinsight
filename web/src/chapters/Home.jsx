import React from 'react'
import { useApi, nf, pct, MONTHS } from '../api.js'
import { Hero, Kpi, Kpis, Card, Async, Table } from '../ui.jsx'
import { Box, BarChart, Bar, XAxis, YAxis, Tooltip, Cell, Grid, ComposedChart, Line, C, tip, ax } from '../charts.jsx'

const MODULES = [
  ['analyses', '📊', 'Analyses des vols', 'Compagnies, aéroports, mois, routes, causes de retard — avec filtres.', 'DataFrames · SQL'],
  ['prediction', '🤖', 'Prédiction des retards', 'Saisissez un vol : probabilité et minutes de retard, comparaison des modèles.', 'MLlib'],
  ['reseau', '🕸️', 'Réseau aérien', 'Hubs PageRank, itinéraires, simulation de fermeture d’un aéroport.', 'GraphX · RDD'],
  ['direct', '📡', 'Vols en direct', 'Avions en temps réel sur la carte et pipeline Structured Streaming.', 'Streaming · SQL'],
  ['lab', '🧪', 'Spark Lab', 'Console SQL, plans Catalyst, RDD vs DataFrame, benchmark.', 'SQL · RDD'],
  ['projet', '📋', 'Projet & architecture', 'Cahier des charges, architecture, résultats et limites.', 'Les 6 briques'],
]
const TECH = [['RDD', 'lab'], ['DataFrames', 'analyses'], ['Spark SQL', 'lab'], ['Streaming', 'direct'], ['MLlib', 'prediction'], ['GraphX', 'reseau']]

export default function Home({ go }) {
  const ov = useApi('/overview')
  const df = useApi('/dataframes')
  return (
    <>
      <Hero kicker="FlightInsight · Processus décisionnel Big Data" title={<>Analyser et <span>prédire les retards aériens</span> avec Apache Spark</>}>
        Une plateforme qui analyse 300 000 vols américains : quelles compagnies, quels aéroports, quels mois et quelles routes posent problème,
        un modèle qui prédit les retards, le réseau des aéroports et les avions en direct.
      </Hero>
      <Async state={ov}>{(d) => (
        <>
          <Kpis>
            <Kpi icon="✈️" label="Vols analysés" value={nf(d.kpis.total)} sub={`${d.airlines} compagnies · ${d.airports} aéroports`} color="sky" />
            <Kpi icon="⏱️" label="Retard moyen à l’arrivée" value={`${nf(d.kpis.avg_arr, 1)} min`} sub={`${pct(d.kpis.late_rate, 1)} des vols ≥ 15 min`} color="amber" />
            <Kpi icon="🚫" label="Vols annulés" value={nf(d.kpis.cancelled)} sub={pct(d.kpis.cancelled / d.kpis.total, 1) + ' du total'} color="rose" />
            <Kpi icon="🤖" label="Modèle après décollage" value={`AUC ${nf(d.ml?.post.auc, 2)}`} sub={`MAE ≈ ${nf(d.reg_post?.mae, 1)} min`} color="green" />
          </Kpis>
          <div className="mods">
            {MODULES.map(([id, ic, t, p, tc]) => (
              <a key={id} className="mod" href={'#/' + id} onClick={() => go(id)}><span className="ic">{ic}</span><h3>{t}</h3><p>{p}</p><span className="tech">{tc}</span></a>
            ))}
          </div>
          <div className="grid2" style={{ marginTop: 18 }}>
            <Card title="Quels mois sont les plus touchés ?" sub="Retard moyen à l’arrivée (min) et % de vols en retard" right={<a className="more" href="#/analyses">Détails →</a>}>
              <Async state={df}>{(x) => (
                <Box h={250}><ComposedChart data={x.by_month.map((r) => ({ ...r, m: MONTHS[r.MONTH - 1], pct: r.late_rate * 100 }))}><Grid /><XAxis dataKey="m" {...ax} /><YAxis yAxisId="l" {...ax} unit=" min" /><YAxis yAxisId="r" orientation="right" {...ax} unit=" %" /><Tooltip {...tip} formatter={(v, n) => [nf(v, 1), n]} />
                  <Bar yAxisId="l" dataKey="avg_arr_delay" name="Retard moyen" fill={C.sky} radius={[5, 5, 0, 0]} /><Line yAxisId="r" dataKey="pct" name="% en retard" stroke={C.amber} strokeWidth={3} dot={{ r: 3 }} /></ComposedChart></Box>
              )}</Async>
            </Card>
            <Card title="Quelles compagnies sont en retard ?" sub="Retard moyen à l’arrivée (min)" right={<a className="more" href="#/analyses">Détails →</a>}>
              <Async state={df}>{(x) => { const rows = [...x.by_airline].sort((a, b) => a.avg_arr_delay - b.avg_arr_delay); return (
                <Box h={250}><BarChart data={rows} layout="vertical" margin={{ left: 6 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="AIRLINE" {...ax} width={30} interval={0} tick={{ fill: C.axis, fontSize: 10 }} />
                  <Tooltip {...tip} formatter={(v) => `${nf(v, 2)} min`} labelFormatter={(l) => rows.find((r) => r.AIRLINE === l)?.AIRLINE_NAME} /><Bar dataKey="avg_arr_delay" radius={[0, 5, 5, 0]}>{rows.map((r, i) => <Cell key={i} fill={r.avg_arr_delay > 5 ? C.rose : r.avg_arr_delay > 0 ? C.amber : C.green} />)}</Bar></BarChart></Box>) }}</Async>
            </Card>
          </div>
          <div className="grid2">
            <Card title="Aéroports les plus importants du réseau" sub="Classement PageRank (GraphX en RDD)" right={<a className="more" href="#/reseau">Réseau →</a>}>
              <Table dense max={6} columns={[{ key: 'r', label: '#', render: (r) => r.i }, { key: 'IATA_CODE', label: 'Aéroport' }, { key: 'pagerank', label: 'PageRank', num: true, render: (r) => nf(r.pagerank * 100, 2) + ' %' }]} rows={d.graph.top_pagerank.map((r, i) => ({ ...r, i: i + 1 }))} />
            </Card>
            <Card title="Technologies Spark mises en œuvre" sub="Cliquez pour ouvrir le module qui l’utilise">
              <div className="techgrid">{TECH.map(([t, id]) => <a key={t} className="tech big" href={'#/' + id} onClick={() => go(id)}>{t}</a>)}</div>
              <p className="muted" style={{ margin: '12px 0 0', fontSize: '.86rem' }}>Toutes les analyses de la plateforme sont calculées par Spark en temps réel ; l’interface ne fait qu’afficher les résultats.</p>
            </Card>
          </div>
        </>
      )}</Async>
    </>
  )
}
