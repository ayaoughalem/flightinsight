import React, { useState } from 'react'
import { useApi, nf } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Tabs, Kpis, Kpi } from '../ui.jsx'
import { NetworkMap } from '../MapView.jsx'
import { Box, BarChart, Bar, ScatterChart, Scatter, XAxis, YAxis, ZAxis, Tooltip, Grid, C, tip, ax } from '../charts.jsx'

function Routes({ nodes }) {
  const [o, setO] = useState('JFK')
  const [d, setD] = useState('LAX')
  const [crit, setCrit] = useState('hops')
  const [hub, setHub] = useState('ATL')
  const path = useApi(`/graph/path?o=${o}&d=${d}&crit=${crit}`, [], { enabled: o !== d })
  const clo = useApi(`/graph/closure?hub=${hub}`)
  const codes = [...nodes].sort((a, b) => a.IATA_CODE.localeCompare(b.IATA_CODE))
  const hubs = [...nodes].sort((a, b) => b.pagerank - a.pagerank).slice(0, 30)
  const g = useApi('/graph?routes=120')
  const p = path.data?.path
  return (
    <>
      <Card title="Plus court chemin" sub="Algorithme de Dijkstra sur le graphe des routes">
        <div className="ctrl">
          <label>Départ<select value={o} onChange={(e) => setO(e.target.value)}>{codes.map((n) => <option key={n.IATA_CODE} value={n.IATA_CODE}>{n.IATA_CODE} · {n.CITY}</option>)}</select></label>
          <label>Arrivée<select value={d} onChange={(e) => setD(e.target.value)}>{codes.map((n) => <option key={n.IATA_CODE} value={n.IATA_CODE}>{n.IATA_CODE} · {n.CITY}</option>)}</select></label>
          <label>Critère<select value={crit} onChange={(e) => setCrit(e.target.value)}><option value="hops">Moins d’escales</option><option value="cost">Moins de retard cumulé</option></select></label>
        </div>
        {o === d && <div className="callout warn">Choisis deux aéroports différents.</div>}
        {path.data && !p && <div className="callout warn">Aucune liaison dans l’échantillon entre ces deux aéroports.</div>}
        {p && (<><Kpis>
          <Kpi icon="🔀" label="Escales" value={path.data.stops} sub={p.map((x) => x.code).join(' → ')} />
          <Kpi icon="📏" label="Distance cumulée" value={`${nf(path.data.distance)} mi`} color="violet" />
          <Kpi icon="⏱️" label="Retard moyen cumulé" value={`${path.data.delay > 0 ? '+' : ''}${nf(path.data.delay)} min`} sub="somme des retards historiques" color="amber" />
        </Kpis>
          {g.data && <NetworkMap nodes={g.data.nodes} arcs={g.data.arcs} path={p} />}</>)}
      </Card>
      <Card title="🛑 Et si un hub fermait ?" sub="On retire un aéroport du graphe et on mesure ce qui reste connecté (tempête, grève, panne informatique…)">
        <div className="ctrl"><label>Aéroport fermé<select value={hub} onChange={(e) => setHub(e.target.value)}>{hubs.map((n) => <option key={n.IATA_CODE} value={n.IATA_CODE}>{n.IATA_CODE} · {n.CITY}</option>)}</select></label></div>
        <Async state={clo}>{(c) => (
          <Kpis>
            <Kpi icon="✂️" label="Routes supprimées" value={c.lost_routes} color="rose" />
            <Kpi icon="🔗" label="Aéroports toujours connectés" value={`${c.connected} / ${c.total}`} color="green" />
            <Kpi icon="🔀" label="Escales moyennes entre 2 aéroports" value={nf(c.avg_stops, 2)} sub={`${c.avg_stops - c.avg_stops_before >= 0 ? '+' : ''}${nf(c.avg_stops - c.avg_stops_before, 3)} vs réseau complet`} color="amber" />
          </Kpis>
        )}</Async>
      </Card>
    </>
  )
}

export default function Graph({ onDone }) {
  const [tab, setTab] = useState('map')
  const [n, setN] = useState(350)
  const [color, setColor] = useState('delay')
  const g = useApi(`/graph?routes=${n}`, [n])
  const all = useApi('/graph?routes=1')
  return (
    <Chapter title="Réseau aérien" tagline="Aéroports = sommets, routes = arêtes : hubs PageRank, itinéraires, résilience du réseau." tech={["GraphX (RDD)", "RDD"]}>
      <Step n="6.1" title="Le graphe et PageRank">
        <p>Chaque aéroport est un <b>sommet</b>, chaque liaison directe une <b>arête</b> pondérée par le nombre de vols. <b>PageRank</b> mesure l’importance : un aéroport est important s’il reçoit beaucoup de vols en provenance d’aéroports eux-mêmes importants.</p>
        <Callout kind="info" title="Et GraphX ?">GraphX est une bibliothèque <b>Scala/Java</b> (non disponible en PySpark). Le projet implémente donc les mêmes algorithmes directement avec des <b>RDD</b> (join, flatMap, reduceByKey), ce qui illustre ce que GraphX fait en interne.</Callout>
        <Code title="src/graph/13_graph_network.py (extrait)">{`ranks = vertices.map(lambda v: (v, 1.0 / N))
for i in range(20):                                    # 20 itérations, amortissement 0,85
    contribs = (links.join(ranks)                      # (src, (liste_dest, rang))
                     .flatMap(lambda kv: [(d, kv[1][1] * w / kv[1][2]) for d, w in kv[1][0]])
    ranks = (contribs.reduceByKey(lambda a, b: a + b)
                     .mapValues(lambda s: 0.15 / N + 0.85 * s))`}</Code>
      </Step>
      <Step n="6.2" title="">
        <Tabs value={tab} onChange={setTab} tabs={[{ id: 'map', label: '🗺️ Carte' }, { id: 'hubs', label: '👑 Hubs & centralité' }, { id: 'route', label: '🧭 Itinéraires & résilience' }]} />
        <Async state={all}>{(a) => (
          <>
            <Kpis>
              <Kpi icon="🛫" label="Aéroports (sommets)" value={a.summary.vertices} />
              <Kpi icon="🔗" label="Routes (arêtes)" value={nf(a.summary.edges)} color="violet" />
              <Kpi icon="🧩" label="Composantes connexes" value={a.summary.components} sub={a.summary.components === 1 ? 'réseau entièrement connecté' : 'îlots isolés'} color="cyan" />
              <Kpi icon="👑" label="Hub n°1 (PageRank)" value={[...a.nodes].sort((x, y) => y.pagerank - x.pagerank)[0].IATA_CODE} sub={[...a.nodes].sort((x, y) => y.pagerank - x.pagerank)[0].CITY} color="amber" />
            </Kpis>
            {tab === 'map' && (
              <>
                <div className="ctrl"><label>Routes affichées : {n}<input type="range" min="50" max="1500" step="50" value={n} onChange={(e) => setN(+e.target.value)} /></label>
                  <label>Couleur des points<select value={color} onChange={(e) => setColor(e.target.value)}><option value="delay">Retard moyen</option><option value="pr">Importance (PageRank)</option></select></label></div>
                {g.data && <NetworkMap nodes={g.data.nodes} arcs={g.data.arcs} colorBy={color} />}
                <div className="legend"><span>Arcs : épaisseur = nombre de vols · couleur = retard moyen (<span className="ramp" style={{ background: 'linear-gradient(90deg,#34d399,#fbbf24,#f43f5e)' }} />)</span><span>Points : taille = PageRank</span></div>
              </>
            )}
            {tab === 'hubs' && (
              <div className="grid2">
                <Card title="Les 15 aéroports les plus centraux" sub="PageRank pondéré par les vols (× 1000)"><Box h={440}><BarChart layout="vertical" data={[...a.nodes].sort((x, y) => y.pagerank - x.pagerank).slice(0, 15).reverse().map((x) => ({ ...x, pr: x.pagerank * 1000 }))} margin={{ left: 10 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="IATA_CODE" {...ax} width={40} /><Tooltip {...tip} formatter={(v) => nf(v, 1)} labelFormatter={(l) => a.nodes.find((x) => x.IATA_CODE === l)?.CITY} /><Bar dataKey="pr" fill={C.sky} radius={[0, 6, 6, 0]} /></BarChart></Box></Card>
                <Card title="Connectivité vs retard" sub="Les hubs sont-ils plus lents ? (taille = PageRank)"><Box h={440}><ScatterChart><Grid /><XAxis type="number" dataKey="out_degree" name="Destinations" {...ax} /><YAxis type="number" dataKey="avg_delay_out" name="Retard moyen (min)" {...ax} /><ZAxis dataKey="pagerank" range={[30, 400]} /><Tooltip {...tip} cursor={{ strokeDasharray: '3 3' }} formatter={(v, n) => [nf(v, 1), n]} /><Scatter data={a.nodes} fill={C.amber} fillOpacity={0.6} /></ScatterChart></Box></Card>
                <div style={{ gridColumn: '1 / -1' }}><Card title="Classement détaillé"><Table max={20} columns={[{ key: 'IATA_CODE', label: 'Code' }, { key: 'CITY', label: 'Ville' }, { key: 'STATE', label: 'État' }, { key: 'pr', label: 'PageRank ×1000', num: true, render: (r) => nf(r.pagerank * 1000, 1) }, { key: 'out_degree', label: 'Destinations', num: true }, { key: 'in_degree', label: 'Origines', num: true }, { key: 'out_flights', label: 'Départs', num: true, render: (r) => nf(r.out_flights) }, { key: 'avg_delay_out', label: 'Retard moy.', num: true, render: (r) => nf(r.avg_delay_out, 1) + ' min' }]} rows={[...a.nodes].sort((x, y) => y.pagerank - x.pagerank)} /></Card></div>
              </div>
            )}
            {tab === 'route' && <Routes nodes={a.nodes} />}
          </>
        )}</Async>
      </Step>
    </Chapter>
  )
}
