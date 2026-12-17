import React, { useState } from 'react'
import { useApi, nf, pct, MONTHS, DOW } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Kpis, Kpi, Tabs } from '../ui.jsx'
import { Box, BarChart, Bar, LineChart, Line, XAxis, YAxis, Tooltip, Cell, Grid, ComposedChart, Area, C, tip, ax, Legend } from '../charts.jsx'
import { ramp } from '../MapView.jsx'

function Heatmap({ rows }) {
  const cells = {}
  let mx = 0
  rows.forEach((r) => { if (r.n >= 25) { cells[`${r.DAY_OF_WEEK}-${r.HOUR}`] = r.late_rate; mx = Math.max(mx, r.late_rate) } })
  const hours = Array.from({ length: 24 }, (_, h) => h)
  const zmax = Math.min(mx, 0.45)
  return (
    <div className="heat" style={{ gridTemplateColumns: `46px repeat(24,1fr)` }}>
      <div />{hours.map((h) => <div key={h} className="lab" style={{ justifyContent: 'center', padding: 0 }}>{h}</div>)}
      {DOW.map((d, i) => (
        <React.Fragment key={d}><div className="lab">{d}</div>
          {hours.map((h) => { const v = cells[`${i + 1}-${h}`]; return <div key={h} className="cell" title={v != null ? `${d} ${h} h : ${(v * 100).toFixed(0)} % en retard` : 'peu de vols'} style={{ background: v == null ? '#0b1730' : ramp(v / zmax) }}>{v != null && v / zmax > .55 ? Math.round(v * 100) : ''}</div> })}
        </React.Fragment>
      ))}
    </div>
  )
}

export default function DataFrames({ onDone }) {
  const [months, setMonths] = useState([])
  const [air, setAir] = useState([])
  const [tab, setTab] = useState('time')
  const base = useApi('/dataframes')
  const d = useApi(`/dataframes?months=${months.join(',')}&airlines=${air.join(',')}`, [months, air])
  const schema = useApi('/schema')
  const tog = (arr, set, v) => set(arr.includes(v) ? arr.filter((x) => x !== v) : [...arr, v])
  const airlines = base.data?.by_airline || []
  return (
    <Chapter title="Analyses des vols" tagline="Compagnies, aéroports, mois, routes et causes de retard : 300 000 vols agrégés par Spark, filtrables en direct." tech={["DataFrames", "Spark SQL"]}>
      <Step n="2.1" title="Les données et leur schéma">
        <p>Les vols américains 2015 (Kaggle) ont été échantillonnés (≈ 5 %), nettoyés (types, doublons, valeurs invalides) puis stockés en <b>Parquet</b>, un format colonnaire compressé : Spark ne lit que les colonnes utiles.</p>
        <Async state={schema}>{(s) => (
          <div className="grid3">
            <Card title="flights" sub={`${nf(s.rows)} lignes · ${s.flights.length} colonnes`}><Table dense max={9} columns={[{ key: 'name', label: 'Colonne' }, { key: 'type', label: 'Type' }]} rows={s.flights} /></Card>
            <Card title="airlines" sub="table de dimension"><Table dense columns={[{ key: 'name', label: 'Colonne' }, { key: 'type', label: 'Type' }]} rows={s.airlines} /></Card>
            <Card title="airports" sub="table de dimension"><Table dense columns={[{ key: 'name', label: 'Colonne' }, { key: 'type', label: 'Type' }]} rows={s.airports} /></Card>
          </div>
        )}</Async>
        <Code title="Lecture et nettoyage (src/03_data_cleaning.py)">{`flights = spark.read.parquet("data/processed/flights")
flights.printSchema()

clean = (raw.dropDuplicates()
            .withColumn("DEP_HOUR", (col("SCHEDULED_DEPARTURE") / 100).cast("int"))
            .filter(col("MONTH").between(1, 12)))                # valeurs hors plage écartées
clean.write.mode("overwrite").parquet("data/processed/flights")`}</Code>
      </Step>

      <Step n="2.2" title="Tableau de bord interactif">
        <p>Filtre par mois et par compagnie : chaque changement relance une agrégation Spark (<code>groupBy</code> + <code>agg</code>) sur le DataFrame mis en cache.</p>
        <Card>
          <div className="ctrl" style={{ display: 'block' }}>
            <div className="muted" style={{ marginBottom: 6 }}>Mois</div>
            <div className="chips">{MONTHS.map((m, i) => <span key={m} className={`chip ${months.includes(i + 1) ? 'on' : ''}`} onClick={() => tog(months, setMonths, i + 1)}>{m}</span>)}{months.length > 0 && <span className="chip" onClick={() => setMonths([])}>tout effacer</span>}</div>
            <div className="muted" style={{ margin: '10px 0 6px' }}>Compagnies</div>
            <div className="chips">{airlines.map((a) => <span key={a.AIRLINE} title={a.AIRLINE_NAME} className={`chip ${air.includes(a.AIRLINE) ? 'on' : ''}`} onClick={() => tog(air, setAir, a.AIRLINE)}>{a.AIRLINE}</span>)}{air.length > 0 && <span className="chip" onClick={() => setAir([])}>tout effacer</span>}</div>
          </div>
        </Card>
        <Async state={d}>{(x) => (
          <>
            <Kpis>
              <Kpi icon="✈️" label="Vols" value={nf(x.kpis.total)} sub={`${nf(x.kpis.km / 1e6, 1)} M miles parcourus`} />
              <Kpi icon="⏱️" label="Retard moyen arrivée" value={`${nf(x.kpis.avg_arr, 1)} min`} sub={`départ : ${nf(x.kpis.avg_dep, 1)} min`} color="amber" />
              <Kpi icon="⚠️" label="Vols ≥ 15 min de retard" value={pct(x.kpis.late_rate, 1)} sub={`${nf(x.kpis.over60)} vols > 1 h`} color="rose" />
              <Kpi icon="🚫" label="Annulés / déroutés" value={`${nf(x.kpis.cancelled)} / ${nf(x.kpis.diverted)}`} sub={pct(x.kpis.cancelled / x.kpis.total, 1) + ' annulés'} color="violet" />
            </Kpis>
            <Tabs value={tab} onChange={setTab} tabs={[{ id: 'time', label: '📅 Temps' }, { id: 'air', label: '🏢 Compagnies' }, { id: 'ap', label: '🛫 Aéroports & routes' }, { id: 'cause', label: '🔎 Causes' }]} />
            {tab === 'time' && (
              <>
                <div className="grid2">
                  <Card title="Quels mois présentent le plus de retards ?" sub="Retard moyen à l’arrivée (min) et % de vols ≥ 15 min">
                    <Box h={300}><ComposedChart data={x.by_month.map((r) => ({ ...r, m: MONTHS[r.MONTH - 1], pct: r.late_rate * 100 }))}><Grid /><XAxis dataKey="m" {...ax} /><YAxis yAxisId="l" {...ax} unit=" min" /><YAxis yAxisId="r" orientation="right" {...ax} unit=" %" /><Tooltip {...tip} formatter={(v, n) => [nf(v, 1), n]} /><Legend />
                      <Bar yAxisId="l" dataKey="avg_arr_delay" name="Retard moyen" fill={C.sky} radius={[5, 5, 0, 0]} /><Line yAxisId="r" dataKey="pct" name="% en retard" stroke={C.amber} strokeWidth={3} dot={{ r: 3 }} /></ComposedChart></Box>
                  </Card>
                  <Card title="Retard moyen par jour de l’année" sub="Les pics : tempêtes et fêtes">
                    <Box h={300}><ComposedChart data={x.by_day}><Grid /><XAxis dataKey="date" {...ax} tickFormatter={(v) => v.slice(5, 7) + '/' + v.slice(8, 10)} interval={44} /><YAxis {...ax} unit=" min" /><Tooltip {...tip} formatter={(v) => `${nf(v, 1)} min`} /><Area dataKey="avg_arr_delay" stroke={C.violet} fill={C.violet} fillOpacity={0.18} strokeWidth={1.6} /></ComposedChart></Box>
                  </Card>
                </div>
                <Card title="Heure × jour de la semaine" sub="% de vols en retard (≥ 15 min) ; cases à moins de 25 vols masquées. Les départs de fin de journée accumulent le retard."><Heatmap rows={x.hour_dow} />
                  <div className="legend"><span>moins</span><span className="ramp" style={{ background: 'linear-gradient(90deg,#34d399,#fbbf24,#f43f5e)' }} /><span>plus de retards</span></div></Card>
              </>
            )}
            {tab === 'air' && (
              <div className="grid2">
                <Card title="Quelle compagnie a le plus de retards ?" sub="Retard moyen à l’arrivée (min)">
                  <Box h={420}><BarChart data={[...x.by_airline].sort((a, b) => a.avg_arr_delay - b.avg_arr_delay)} layout="vertical" margin={{ left: 20 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="AIRLINE" {...ax} width={34} interval={0} />
                    <Tooltip {...tip} formatter={(v) => `${nf(v, 2)} min`} labelFormatter={(l) => x.by_airline.find((r) => r.AIRLINE === l)?.AIRLINE_NAME} /><Bar dataKey="avg_arr_delay" radius={[0, 6, 6, 0]}>{[...x.by_airline].sort((a, b) => a.avg_arr_delay - b.avg_arr_delay).map((r, i) => <Cell key={i} fill={r.avg_arr_delay > 5 ? C.rose : r.avg_arr_delay > 0 ? C.amber : C.green} />)}</Bar></BarChart></Box>
                </Card>
                <Card title="Ponctualité vs annulations" sub="% de vols en retard et % d’annulations">
                  <Table max={14} columns={[{ key: 'AIRLINE_NAME', label: 'Compagnie' }, { key: 'n_flights', label: 'Vols', num: true, render: (r) => nf(r.n_flights) }, { key: 'late_rate', label: '≥ 15 min', num: true, render: (r) => pct(r.late_rate, 1) }, { key: 'cancel_rate', label: 'Annulés', num: true, render: (r) => pct(r.cancel_rate, 1) }, { key: 'avg_dep_delay', label: 'Dép. moy.', num: true, render: (r) => nf(r.avg_dep_delay, 1) + ' min' }]} rows={[...x.by_airline].sort((a, b) => b.late_rate - a.late_rate)} />
                </Card>
              </div>
            )}
            {tab === 'ap' && (
              <>
                <div className="grid2">
                  <Card title="Aéroports les plus perturbés" sub="Départs retardés (aéroports ≥ 100 vols)"><Table max={12} columns={[{ key: 'code', label: 'Code' }, { key: 'CITY', label: 'Ville' }, { key: 'n_flights', label: 'Vols', num: true, render: (r) => nf(r.n_flights) }, { key: 'late_rate', label: '≥ 15 min', num: true, render: (r) => pct(r.late_rate, 1) }, { key: 'avg_dep_delay', label: 'Retard dép.', num: true, render: (r) => nf(r.avg_dep_delay, 1) }]} rows={[...x.top_airports].sort((a, b) => b.avg_dep_delay - a.avg_dep_delay)} /></Card>
                  <Card title="Routes les plus en retard" sub="Retard moyen à l’arrivée (≥ 30 vols)"><Table max={12} columns={[{ key: 'route', label: 'Route' }, { key: 'from_city', label: 'De' }, { key: 'to_city', label: 'Vers' }, { key: 'n_flights', label: 'Vols', num: true }, { key: 'avg_delay', label: 'Retard', num: true, render: (r) => nf(r.avg_delay, 1) + ' min' }]} rows={x.worst_routes} /></Card>
                </div>
                <Card title="Routes les plus fréquentées"><Table max={10} columns={[{ key: 'route', label: 'Route' }, { key: 'from_city', label: 'De' }, { key: 'to_city', label: 'Vers' }, { key: 'n_flights', label: 'Vols', num: true }, { key: 'avg_delay', label: 'Retard moyen', num: true, render: (r) => nf(r.avg_delay, 1) + ' min' }]} rows={x.busiest_routes} /></Card>
              </>
            )}
            {tab === 'cause' && (
              <div className="grid2">
                <Card title="Pourquoi les vols sont-ils en retard ?" sub="Minutes de retard cumulées par cause (vols ≥ 15 min)"><Box h={300}><BarChart data={x.causes} layout="vertical" margin={{ left: 120 }}><Grid /><XAxis type="number" {...ax} tickFormatter={(v) => nf(v / 1000) + ' k'} /><YAxis type="category" dataKey="cause" {...ax} width={150} tick={{ fill: C.axis, fontSize: 11 }} /><Tooltip {...tip} formatter={(v) => nf(v) + ' min'} /><Bar dataKey="minutes" fill={C.orange} radius={[0, 6, 6, 0]} /></BarChart></Box></Card>
                <Card title="Pourquoi les vols sont-ils annulés ?"><Box h={300}><BarChart data={x.cancel_reasons}><Grid /><XAxis dataKey="cause" {...ax} tick={{ fill: C.axis, fontSize: 11 }} /><YAxis {...ax} /><Tooltip {...tip} /><Bar dataKey="n" fill={C.rose} radius={[6, 6, 0, 0]} /></BarChart></Box></Card>
              </div>
            )}
          </>
        )}</Async>
        <Code title="Ce que Spark exécute (utils/queries.py)">{`late = F.when(F.col("ARRIVAL_DELAY") >= 15, 1.0).otherwise(0.0)

by_month = (flights.filter(col("CANCELLED") == 0)
              .groupBy("MONTH")
              .agg(F.avg("ARRIVAL_DELAY").alias("avg_arr_delay"),
                   F.avg(late).alias("late_rate"),
                   F.count("*").alias("n_flights"))
              .orderBy("MONTH"))

by_airline = flights.join(airlines, flights.AIRLINE == airlines.IATA_CODE).groupBy(...)   # jointure avec la dimension`}</Code>
      </Step>
    </Chapter>
  )
}
