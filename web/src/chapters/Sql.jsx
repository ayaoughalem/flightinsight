import React, { useEffect, useState } from 'react'
import { useApi, post, api, nf } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Tabs } from '../ui.jsx'

export default function Sql({ onDone }) {
  const ex = useApi('/sql/examples')
  const [sel, setSel] = useState('')
  const [sql, setSql] = useState('')
  const [res, setRes] = useState(null)
  const [err, setErr] = useState('')
  const [busy, setBusy] = useState(false)
  const [mode, setMode] = useState('formatted')
  const [plan, setPlan] = useState('')

  useEffect(() => { if (ex.data && !sel) { const k = Object.keys(ex.data)[0]; setSel(k); setSql(ex.data[k]) } }, [ex.data, sel])
  useEffect(() => { api('/sql/explain?mode=' + mode).then((r) => setPlan(r.plan)).catch((e) => setPlan(e.message)) }, [mode])
  const run = async () => {
    setBusy(true); setErr('')
    try { setRes(await post('/sql', { sql })) } catch (e) { setErr(e.message); setRes(null) } finally { setBusy(false) }
  }
  useEffect(() => { if (sql && !res && !err) run() /* première exécution automatique */ }, [sql]) // eslint-disable-line

  return (
    <Chapter title="Console SQL & plans" tagline="Interroge les tables avec du SQL Spark et inspecte les plans d’exécution de l’optimiseur Catalyst." tech={["Spark SQL"]}>
      <Step n="3.1" title="Du DataFrame à la vue SQL">
        <p>Un DataFrame enregistré comme <b>vue temporaire</b> s’interroge en SQL. SQL et API DataFrame produisent <i>le même plan optimisé</i> : c’est une question de confort, pas de performance.</p>
        <Code title="src/sql/05_spark_sql.py">{`flights.createOrReplaceTempView("flights")
airlines.createOrReplaceTempView("airlines")

spark.sql("""
  SELECT a.AIRLINE_NAME, COUNT(*) AS vols, ROUND(AVG(f.ARRIVAL_DELAY), 2) AS retard_moyen
  FROM flights f JOIN airlines a ON f.AIRLINE = a.IATA_CODE
  WHERE f.CANCELLED = 0
  GROUP BY a.AIRLINE_NAME
  ORDER BY retard_moyen DESC""").show()`}</Code>
      </Step>
      <Step n="3.2" title="Console SQL">
        <p>Tables disponibles : <code>flights</code>, <code>airlines</code>, <code>airports</code>. Lecture seule (<code>SELECT</code> / <code>WITH</code>). Choisis un exemple, modifie-le, exécute-le sur Spark.</p>
        <Card>
          <div className="ctrl">
            <label>Exemples<select value={sel} onChange={(e) => { setSel(e.target.value); setSql(ex.data[e.target.value]); setRes(null); setErr('') }}>{ex.data && Object.keys(ex.data).map((k) => <option key={k}>{k}</option>)}</select></label>
            <button className="primary" onClick={run} disabled={busy}>{busy ? 'Exécution…' : '▶ Exécuter sur Spark'}</button>
          </div>
          <textarea value={sql} onChange={(e) => setSql(e.target.value)} spellCheck={false} />
          {err && <div className="callout bad" style={{ marginTop: 10 }}>{err}</div>}
          {res && <><p className="muted" style={{ margin: '12px 0 6px' }}>{res.rows.length} ligne(s) en {nf(res.seconds, 2)} s</p>
            <Table max={60} dense columns={res.columns.map((c, i) => ({ key: i, label: c, num: typeof res.rows[0]?.[i] === 'number' }))} rows={res.rows.map((r) => Object.fromEntries(r.map((v, i) => [i, typeof v === 'number' ? nf(v, Number.isInteger(v) ? 0 : 2) : v])))} /></>}
        </Card>
      </Step>
      <Step n="3.3" title="Plan d’exécution Catalyst">
        <p>Catalyst transforme la requête en <b>plan logique</b>, l’optimise (filtres poussés vers la lecture, colonnes inutiles élaguées), puis choisit le <b>plan physique</b>. Requête étudiée : retard moyen par compagnie en juillet.</p>
        <Code title="DataFrame équivalent">{`flights.filter((col("CANCELLED") == 0) & (col("MONTH") == 7))
       .groupBy("AIRLINE").agg(avg("ARRIVAL_DELAY"), count("*"))
       .orderBy(desc("retard_moyen"))`}</Code>
        <Tabs value={mode} onChange={setMode} tabs={[{ id: 'formatted', label: 'formatted' }, { id: 'extended', label: 'extended' }, { id: 'cost', label: 'cost' }]} />
        <pre className="pre" style={{ maxHeight: 440 }}>{plan || 'chargement…'}</pre>
        <Callout kind="key" title="Que regarder ?"><code>PushedFilters</code> : le filtre est appliqué dès la lecture du Parquet. <code>ReadSchema</code> : seules les colonnes utiles sont lues. <code>HashAggregate</code> deux fois autour d’un <code>Exchange</code> : agrégation partielle, shuffle, agrégation finale.</Callout>
      </Step>
    </Chapter>
  )
}
