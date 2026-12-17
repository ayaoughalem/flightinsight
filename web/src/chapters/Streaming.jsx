import React, { useState } from 'react'
import { useApi, post, nf } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Tabs, Badge, Kpis, Kpi, Loading } from '../ui.jsx'
import { PlanesMap } from '../MapView.jsx'
import { Box, BarChart, Bar, LineChart, Line, ComposedChart, XAxis, YAxis, Tooltip, Grid, C, tip, ax } from '../charts.jsx'

const SRC = [['auto', 'Auto (OpenSky puis simulation)'], ['opensky', 'OpenSky uniquement'], ['simulation', 'Simulation']]

function Live() {
  const regs = useApi('/live/regions')
  const [region, setRegion] = useState('')
  const [mode, setMode] = useState('auto')
  const [color, setColor] = useState('alt')
  const [auto, setAuto] = useState(true)
  const [ground, setGround] = useState(true)
  const reg = region || regs.data?.regions?.[0]?.name
  const live = useApi(`/live?region=${encodeURIComponent(reg || '')}&mode=${mode}`, [reg, mode], { interval: auto ? 12000 : 0, enabled: !!reg })
  const info = regs.data?.regions?.find((r) => r.name === reg)
  const d = live.data
  const planes = d?.planes ? d.planes.filter((p) => ground || !p.on_ground) : []
  return (
    <>
      <Card>
        <div className="ctrl">
          <label>Zone<select value={reg || ''} onChange={(e) => setRegion(e.target.value)}>{regs.data?.regions.map((r) => <option key={r.name}>{r.name}</option>)}</select></label>
          <label>Source<select value={mode} onChange={(e) => setMode(e.target.value)}>{SRC.map(([v, l]) => <option key={v} value={v}>{l}</option>)}</select></label>
          <label>Couleur<select value={color} onChange={(e) => setColor(e.target.value)}><option value="alt">Altitude</option><option value="spd">Vitesse</option></select></label>
          <label className="toggle"><input type="checkbox" checked={auto} onChange={(e) => setAuto(e.target.checked)} />Actualiser (12 s)</label>
          <label className="toggle"><input type="checkbox" checked={ground} onChange={(e) => setGround(e.target.checked)} />Avions au sol</label>
        </div>
      </Card>
      {live.error && !d && <div className="callout bad">{live.error.message}</div>}
      {d?.error && <div className="callout bad">Impossible de joindre OpenSky : {d.error}. Choisis « Auto » ou « Simulation ».</div>}
      {d?.planes && (
        <>
          <div style={{ margin: '4px 0 10px' }}>
            <Badge kind={d.meta.live ? 'live' : 'sim'}>{d.meta.live ? 'EN DIRECT · OpenSky Network' : 'SIMULATION · avions fictifs sur de vraies routes'}</Badge>
            <span className="muted"> &nbsp; mis à jour à {new Date(d.meta.time * 1000).toLocaleTimeString('fr-FR')} · {d.meta.message}</span>
          </div>
          <Kpis>
            <Kpi icon="🛩️" label="Avions suivis" value={d.n} sub={`${d.n_air} en vol`} />
            <Kpi icon="⛰️" label="Altitude moyenne (en vol)" value={`${nf(avg(planes.filter((p) => !p.on_ground).map((p) => p.alt_ft)))} ft`} color="violet" />
            <Kpi icon="💨" label="Vitesse moyenne" value={`${nf(avg(planes.filter((p) => !p.on_ground).map((p) => p.speed_kmh)))} km/h`} color="amber" />
            <Kpi icon="🚨" label="Signaux d’urgence" value={d.n_alerts} sub="squawk 7500 / 7600 / 7700" color={d.n_alerts ? 'rose' : 'green'} />
          </Kpis>
          <PlanesMap key={reg} planes={planes} center={[info.center[0], info.center[1]]} zoom={info.center[2]} colorBy={color} />
          <div className="legend">{color === 'alt'
            ? <><span>0 ft</span><span className="ramp" style={{ background: 'linear-gradient(90deg,#38BDF8,#A78BFA,#FBBF24)' }} /><span>40 000 ft</span></>
            : <><span>0 km/h</span><span className="ramp" style={{ background: 'linear-gradient(90deg,#34D399,#FBBF24,#FB7185)' }} /><span>950 km/h</span></>}
            <span><i style={{ background: '#64748B' }} />au sol</span><span><i style={{ background: '#FB7185' }} />urgence</span></div>
          {d.stats && (
            <div className="grid2">
              <Card title="Analyse Spark SQL de l’instantané" sub="Le flux reçu devient un DataFrame, puis spark.sql(…) GROUP BY phase"><Table dense columns={[{ key: 'phase', label: 'Phase' }, { key: 'n', label: 'Avions', num: true }, { key: 'alt', label: 'Alt. moy. (ft)', num: true, render: (r) => nf(r.alt) }, { key: 'speed', label: 'Vitesse (km/h)', num: true, render: (r) => nf(r.speed) }]} rows={d.stats.by_phase} /></Card>
              <Card title="Pays d’immatriculation" sub="Top 8 de la zone"><Box h={220}><BarChart data={d.stats.by_country} layout="vertical" margin={{ left: 40 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="country" {...ax} width={110} tick={{ fill: C.axis, fontSize: 11 }} /><Tooltip {...tip} /><Bar dataKey="n" fill={C.sky} radius={[0, 6, 6, 0]} /></BarChart></Box></Card>
            </div>
          )}
          {planes.some((p) => p.emergency) && <Card title="🚨 Urgences en cours"><Table dense columns={[{ key: 'callsign', label: 'Indicatif' }, { key: 'airline', label: 'Compagnie' }, { key: 'country', label: 'Pays' }, { key: 'emergency', label: 'Signal' }, { key: 'alt_ft', label: 'Altitude', num: true, render: (r) => nf(r.alt_ft) + ' ft' }]} rows={planes.filter((p) => p.emergency)} /></Card>}
        </>
      )}
      {!d && !live.error && <Loading text="Interrogation de l’API OpenSky…" />}
    </>
  )
}
const avg = (a) => (a.length ? a.reduce((s, v) => s + (v || 0), 0) / a.length : null)

function Pipeline({ regions }) {
  const [region, setRegion] = useState('')
  const [every, setEvery] = useState(10)
  const [mode, setMode] = useState('auto')
  const [trigger, setTrigger] = useState(10)
  const [busy, setBusy] = useState(false)
  const st = useApi('/stream/status', [], { interval: 3000 })
  const s = st.data
  const running = s && (s.ingest || s.stream)
  const reg = region || regions?.[0]?.name
  const act = async (p, b) => { setBusy(true); try { await post(p, b) } finally { setTimeout(() => setBusy(false), 800) } }
  const last = s?.kpis?.[s.kpis.length - 1]
  const info = regions?.find((r) => r.name === reg)
  return (
    <>
      <div className="arch" style={{ margin: '14px 0' }}>
        <div className="box"><h4>1 · Ingestion</h4><p><code>14_live_ingest.py</code><br />OpenSky (ou simulation) → un fichier JSON toutes les N s</p></div><div className="arrow">➜</div>
        <div className="box"><h4>2 · Structured Streaming</h4><p><code>15_live_stream.py</code><br />readStream · fenêtres · watermark · foreachBatch</p></div><div className="arrow">➜</div>
        <div className="box"><h4>3 · Sorties Parquet</h4><p><code>data/stream/output/</code><br />kpis · windows · alerts · latest</p></div><div className="arrow">➜</div>
        <div className="box"><h4>4 · Cette page</h4><p>lit les sorties et se rafraîchit toutes les 3 s</p></div>
      </div>
      <Card>
        <div className="ctrl">
          <label>Zone<select value={reg || ''} onChange={(e) => setRegion(e.target.value)} disabled={running}>{regions?.map((r) => <option key={r.name}>{r.name}</option>)}</select></label>
          <label>Ingestion<select value={every} onChange={(e) => setEvery(+e.target.value)} disabled={running}>{[10, 15, 30].map((v) => <option key={v} value={v}>toutes les {v} s</option>)}</select></label>
          <label>Source<select value={mode} onChange={(e) => setMode(e.target.value)} disabled={running}>{SRC.map(([v, l]) => <option key={v} value={v}>{l}</option>)}</select></label>
          <label>Micro-lot Spark<select value={trigger} onChange={(e) => setTrigger(+e.target.value)} disabled={running}>{[5, 10, 15].map((v) => <option key={v} value={v}>toutes les {v} s</option>)}</select></label>
          <button className="primary" disabled={running || busy} onClick={() => act('/stream/start', { region: reg, every, mode, trigger })}>▶ Démarrer le flux</button>
          <button className="danger" disabled={!running || busy} onClick={() => act('/stream/stop')}>■ Arrêter</button>
        </div>
        <div className="chips"><Badge kind={s?.ingest ? 'live' : 'warn'}>ingestion {s?.ingest ? 'active' : 'arrêtée'}</Badge><Badge kind={s?.stream ? 'live' : 'warn'}>Spark Streaming {s?.stream ? 'actif' : 'arrêté'}</Badge><Badge>{s?.files ?? 0} fichiers dans le dossier surveillé</Badge></div>
      </Card>
      {!s?.kpis && <Callout kind="info">En attente du premier micro-lot… Clique sur « Démarrer » puis patiente ~20 s : Spark démarre dans un second processus.</Callout>}
      {last && (
        <>
          <Kpis>
            <Kpi icon="📦" label="Micro-lots traités" value={last.batch_id + 1} sub={`dernier : ${new Date(last.ts).toLocaleTimeString('fr-FR')}`} />
            <Kpi icon="🛩️" label="Avions dans le dernier lot" value={last.n_aircraft} sub={`${last.n_airborne} en vol`} color="cyan" />
            <Kpi icon="💨" label="Vitesse moyenne" value={`${nf(last.avg_speed_kmh)} km/h`} sub={`altitude ${nf(last.avg_alt_ft)} ft`} color="amber" />
            <Kpi icon="🚨" label="Alertes (dernier lot)" value={last.n_alerts} sub={`source : ${last.source}`} color={last.n_alerts ? 'rose' : 'green'} />
          </Kpis>
          <div className="grid2">
            <Card title="Avions suivis par micro-lot"><Box h={260}><ComposedChart data={s.kpis.map((k) => ({ ...k, t: new Date(k.ts).toLocaleTimeString('fr-FR') }))}><Grid /><XAxis dataKey="t" {...ax} /><YAxis {...ax} /><Tooltip {...tip} /><Line dataKey="n_aircraft" name="Avions" stroke={C.sky} strokeWidth={3} dot={{ r: 3 }} /><Bar dataKey="n_alerts" name="Alertes" fill={C.rose} /></ComposedChart></Box></Card>
            <Card title="Vitesse moyenne en vol (km/h)"><Box h={260}><LineChart data={s.kpis.map((k) => ({ ...k, t: new Date(k.ts).toLocaleTimeString('fr-FR') }))}><Grid /><XAxis dataKey="t" {...ax} /><YAxis {...ax} domain={['auto', 'auto']} /><Tooltip {...tip} /><Line dataKey="avg_speed_kmh" stroke={C.amber} strokeWidth={3} dot={{ r: 3 }} /></LineChart></Box></Card>
          </div>
          {s.windows && <Card title="Fenêtre glissante de 30 s en cours — avions par pays" sub="groupBy(window(event_time, '30 seconds'), country) · withWatermark · mode update · comptage distinct approximatif"><Box h={300}><BarChart data={[...s.windows].reverse()} layout="vertical" margin={{ left: 50 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="country" {...ax} width={120} tick={{ fill: C.axis, fontSize: 11 }} /><Tooltip {...tip} /><Bar dataKey="n_aircraft" fill={C.cyan} radius={[0, 6, 6, 0]} /></BarChart></Box></Card>}
          {s.latest && info && <Card title="Dernière photo du flux" sub="Position la plus récente de chaque avion (fonction fenêtre row_number())"><PlanesMap key={reg + 'p'} planes={s.latest.map((p) => ({ ...p, emergency: ['7500', '7600', '7700'].includes(String(p.squawk)) ? 'urgence' : '' }))} center={[info.center[0], info.center[1]]} zoom={info.center[2]} /></Card>}
          {s.alerts?.length > 0 && <Card title="🚨 Alertes détectées"><Table dense columns={[{ key: 'ts', label: 'Heure (UTC)', render: (r) => new Date(r.ts).toLocaleTimeString('fr-FR') }, { key: 'callsign', label: 'Indicatif' }, { key: 'airline', label: 'Compagnie' }, { key: 'country', label: 'Pays' }, { key: 'reason', label: 'Motif' }, { key: 'alt_ft', label: 'Altitude (ft)', num: true, render: (r) => nf(r.alt_ft) }]} rows={s.alerts} /></Card>}
        </>
      )}
      {s && (s.log_ingest || s.log_stream) && <details><summary className="muted" style={{ cursor: 'pointer' }}>Journaux</summary><pre className="pre">{'— ingestion —\n' + s.log_ingest + '\n\n— streaming —\n' + s.log_stream}</pre></details>}
    </>
  )
}

export default function Streaming({ onDone }) {
  const [tab, setTab] = useState('live')
  const regs = useApi('/live/regions')
  return (
    <Chapter title="Vols en direct" tagline="Avions en temps réel (API OpenSky) et pipeline Structured Streaming : fenêtres, watermark, alertes." tech={["Spark Streaming", "Spark SQL"]}>
      <Step n="4.1" title="Comment ça marche">
        <p><b>Structured Streaming</b> traite un flux comme une table qui grandit sans cesse : on écrit la même requête que pour un DataFrame, et Spark l’exécute par <b>micro-lots</b>. Les <b>fenêtres</b> regroupent les événements par intervalle de temps ; le <b>watermark</b> dit jusqu’à quel retard on accepte une donnée tardive.</p>
        <Code title="src/live/15_live_stream.py (extrait)">{`stream = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1)
          .json("data/stream/incoming"))                       # nouveaux fichiers = nouveaux événements

windows = (stream.withWatermark("event_time", "30 seconds")
           .groupBy(F.window("event_time", "30 seconds"), "country")
           .agg(F.approx_count_distinct("icao24").alias("n_aircraft"),
                F.avg("speed_kmh").alias("avg_speed_kmh")))

(windows.writeStream.outputMode("update")
        .foreachBatch(write_parquet).option("checkpointLocation", "data/stream/checkpoints")
        .trigger(processingTime="10 seconds").start())`}</Code>
        <Callout kind="warn" title="Source des données.">L’API <b>OpenSky Network</b> est interrogée en direct. Si elle est injoignable (pas d’internet, quota anonyme dépassé), le projet bascule automatiquement sur une <b>simulation</b> d’avions sur de vraies routes — toujours signalée par un badge « SIMULATION ».</Callout>
      </Step>
      <Step n="4.2" title="">
        <Tabs value={tab} onChange={setTab} tabs={[{ id: 'live', label: '🛰️ Ciel en direct (API)' }, { id: 'pipe', label: '⚡ Pipeline Structured Streaming' }]} />
        {tab === 'live' ? <Live /> : <Pipeline regions={regs.data?.regions} />}
      </Step>
    </Chapter>
  )
}
