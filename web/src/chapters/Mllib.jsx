import React, { useEffect, useState } from 'react'
import { useApi, post, nf, pct, MONTHS, DOW } from '../api.js'
import { Chapter, Step, Card, Code, Callout, Async, Table, Tabs, Kpis, Kpi, Loading } from '../ui.jsx'
import { ClusterMap, CLUSTER_COLORS } from '../MapView.jsx'
import { Box, BarChart, Bar, LineChart, Line, ScatterChart, Scatter, XAxis, YAxis, Tooltip, Grid, Cell, ReferenceLine, Legend, C, tip, ax } from '../charts.jsx'

const NAMES = { lr: 'Régression logistique', rf: 'Random Forest', gbt: 'Gradient-Boosted Trees', lin: 'Régression linéaire' }
const LVL = { faible: C.green, modéré: C.amber, élevé: C.orange, 'très élevé': C.rose }

function Predict() {
  const opt = useApi('/ml/options')
  const [f, setF] = useState({ origin: 'JFK', dest: 'LAX', airline: 'DL', month: 6, dow: 5, hour: 17, took: false, delay: 25 })
  const [res, setRes] = useState(null)
  const [err, setErr] = useState('')
  const [busy, setBusy] = useState(false)
  const set = (k, v) => setF((s) => ({ ...s, [k]: v }))
  useEffect(() => {
    if (!opt.data || f.origin === f.dest) return undefined
    const t = setTimeout(async () => {
      setBusy(true); setErr('')
      try { setRes(await post('/ml/predict', { origin: f.origin, dest: f.dest, airline: f.airline, month: f.month, dow: f.dow, hour: f.hour, dep_delay: f.took ? f.delay : null })) } catch (e) { setErr(e.message) } finally { setBusy(false) }
    }, 350)
    return () => clearTimeout(t)
  }, [f, opt.data])
  return (
    <Async state={opt}>{(o) => (
      <div className="grid2" style={{ alignItems: 'start' }}>
        <Card title="Décris le vol" sub="Les résultats se mettent à jour automatiquement">
          <div className="ctrl">
            <label>Départ<select value={f.origin} onChange={(e) => set('origin', e.target.value)}>{o.airports.map((a) => <option key={a.code} value={a.code}>{a.code} · {a.city}</option>)}</select></label>
            <label>Arrivée<select value={f.dest} onChange={(e) => set('dest', e.target.value)}>{o.airports.map((a) => <option key={a.code} value={a.code}>{a.code} · {a.city}</option>)}</select></label>
            <label>Compagnie<select value={f.airline} onChange={(e) => set('airline', e.target.value)}>{o.airlines.map((a) => <option key={a.code} value={a.code}>{a.code} · {a.name}</option>)}</select></label>
          </div>
          <div className="ctrl">
            <label>Mois<select value={f.month} onChange={(e) => set('month', +e.target.value)}>{MONTHS.map((m, i) => <option key={m} value={i + 1}>{m}</option>)}</select></label>
            <label>Jour<select value={f.dow} onChange={(e) => set('dow', +e.target.value)}>{DOW.map((m, i) => <option key={m} value={i + 1}>{m}</option>)}</select></label>
            <label>Heure de départ : {f.hour} h<input type="range" min="0" max="23" value={f.hour} onChange={(e) => set('hour', +e.target.value)} /></label>
          </div>
          <label className="toggle"><input type="checkbox" checked={f.took} onChange={(e) => set('took', e.target.checked)} />✈️ Le vol a déjà décollé : je connais son retard au départ</label>
          {f.took && <div className="ctrl" style={{ marginTop: 10 }}><label>Retard constaté au départ : {f.delay} min<input type="range" min="-20" max="240" step="5" value={f.delay} onChange={(e) => set('delay', +e.target.value)} /></label></div>}
          {f.origin === f.dest && <div className="callout warn">Départ et arrivée identiques.</div>}
          {err && <div className="callout bad">{err}</div>}
        </Card>
        <div>
          {res && f.origin !== f.dest ? (
            <>
              <div className="risk" style={{ '--c': LVL[res.level] }}>
                <div className="big">{(res.prob * 100).toFixed(0)} %</div>
                <div className="lvl">Risque {res.level}</div>
                <div className="gauge"><div className="bs" style={{ left: `${res.base * 100}%` }} /><div className="mk" style={{ left: `${Math.min(res.prob, 1) * 100}%` }} /></div>
                <div className="gauge-l"><span>0 %</span><span>moyenne historique : {pct(res.base)}</span><span>100 %</span></div>
                <div className="det">Probabilité d’arriver avec <b>≥ 15 min</b> de retard · {res.prob >= res.threshold ? '⚠️ au-dessus' : '✅ sous'} le seuil d’alerte ({pct(res.threshold)})<br />
                  Retard d’arrivée attendu : <b>{res.minutes > 0 ? '+' : ''}{nf(res.minutes)} min</b> · {NAMES[res.classifier]} ({res.scenario === 'post' ? 'après décollage' : 'avant départ'}, AUC {nf(res.auc, 2)})</div>
              </div>
              {res.scenario === 'pre' && <Callout kind="info">Avant le départ, le modèle ne voit que l’horaire, la route, la compagnie et la saison : sa capacité est modeste (AUC {nf(res.auc, 2)}). Coche « le vol a décollé » pour une prédiction beaucoup plus fiable.</Callout>}
            </>
          ) : <Loading text="Prédiction MLlib…" />}
        </div>
        {res && f.origin !== f.dest && (
          <div style={{ gridColumn: '1 / -1' }}><Card title="Pourquoi ce score ?" sub={`Taux de retard historique (lissé) de chaque facteur, comparé à la moyenne de ${pct(res.base)} · distance ${nf(res.distance)} mi, durée ${nf(res.scheduled)} min (${res.route_source})`}>
            <Box h={330}><BarChart layout="vertical" data={[...res.factors].sort((a, b) => a.delta - b.delta).map((x) => ({ ...x, name: `${x.label} (${x.value})`, pts: x.delta * 100, rate: x.rate * 100 }))} margin={{ left: 140 }}>
              <Grid /><XAxis type="number" {...ax} unit=" pts" /><YAxis type="category" dataKey="name" {...ax} width={190} tick={{ fill: C.axis, fontSize: 11 }} /><ReferenceLine x={0} stroke="#fff4" />
              <Tooltip {...tip} formatter={(v, n, p) => [`${nf(p.payload.rate, 1)} % de retards (écart ${nf(v, 1)} pts)`, '']} /><Bar dataKey="pts" radius={4}>{[...res.factors].sort((a, b) => a.delta - b.delta).map((x, i) => <Cell key={i} fill={x.delta > 0.01 ? C.rose : x.delta < -0.01 ? C.green : '#64748B'} />)}</Bar></BarChart></Box></Card></div>
        )}
      </div>
    )}</Async>
  )
}

function Models({ m }) {
  const [scn, setScn] = useState('post')
  const cl = m.metrics.classification[scn]
  const rg = m.metrics.regression[scn]
  const b = cl.models[cl.best]
  const roc = cl.models
  const pts = Object.keys(roc)
  const rocData = (roc[pts[0]].roc || []).map((_, i) => { const o = { x: roc[pts[0]].roc[i][0] }; pts.forEach((k) => { o[k] = (roc[k].roc[Math.min(i, roc[k].roc.length - 1)] || [0, 0])[1] }); return o })
  const imp = (b.importances || []).slice(0, 10).map(([n, v]) => ({ n, v }))
  const sample = (rg.models[rg.best].sample || []).map(([y, p]) => ({ y, p }))
  return (
    <>
      <Tabs value={scn} onChange={setScn} tabs={[{ id: 'pre', label: 'Avant le départ' }, { id: 'post', label: 'Après décollage' }]} />
      <Kpis>
        <Kpi icon="🏆" label="Meilleur classifieur" value={NAMES[cl.best]} sub={`AUC ${nf(b.auc, 3)} · AUC-PR ${nf(b.auc_pr, 3)}`} color="amber" />
        <Kpi icon="🎯" label="F1 / précision / rappel" value={`${nf(b.f1, 2)} / ${nf(b.precision, 2)} / ${nf(b.recall, 2)}`} sub={`seuil optimisé sur la validation : ${pct(b.threshold)}`} color="sky" />
        <Kpi icon="📏" label="Régression (minutes)" value={`MAE ${nf(rg.models[rg.best].mae, 1)} min`} sub={`R² ${nf(rg.models[rg.best].r2, 2)} · référence RMSE ${nf(rg.baseline_rmse, 1)}`} color="green" />
        <Kpi icon="🧪" label="Jeu de test" value={nf(m.metrics.dataset.test)} sub={`vols jamais vus · ${pct(m.metrics.dataset.positive_rate, 1)} en retard`} color="violet" />
      </Kpis>
      <div className="grid2">
        <Card title="Comparaison des classifieurs" sub="Évalués sur le jeu de test"><Table columns={[{ key: 'k', label: 'Modèle', render: (r) => NAMES[r.k] + (r.k === cl.best ? ' ★' : '') }, { key: 'auc', label: 'AUC', num: true, render: (r) => nf(r.auc, 3) }, { key: 'auc_pr', label: 'AUC-PR', num: true, render: (r) => nf(r.auc_pr, 3) }, { key: 'f1', label: 'F1', num: true, render: (r) => nf(r.f1, 3) }, { key: 'recall', label: 'Rappel', num: true, render: (r) => nf(r.recall, 2) }, { key: 't', label: 'Entraînement', num: true, render: (r) => nf(r.train_seconds, 0) + ' s' }]} rows={pts.map((k) => ({ k, ...cl.models[k] }))} /></Card>
        <Card title="Courbes ROC" sub="Plus la courbe s’éloigne de la diagonale, meilleur est le modèle"><Box h={260}><LineChart data={rocData}><Grid /><XAxis dataKey="x" type="number" domain={[0, 1]} {...ax} /><YAxis {...ax} domain={[0, 1]} /><Tooltip {...tip} formatter={(v) => nf(v, 2)} /><Legend />{pts.map((k, i) => <Line key={k} dataKey={k} name={NAMES[k]} dot={false} strokeWidth={2.5} stroke={[C.sky, C.amber, C.green][i]} />)}<Line dataKey="x" name="hasard" stroke="#475569" strokeDasharray="5 5" dot={false} /></LineChart></Box></Card>
        <Card title="Matrice de confusion" sub={NAMES[cl.best]}>
          <div className="heat" style={{ gridTemplateColumns: '120px 1fr 1fr', gap: 6 }}>
            <div /><div className="lab" style={{ justifyContent: 'center' }}>Prédit à l’heure</div><div className="lab" style={{ justifyContent: 'center' }}>Prédit en retard</div>
            <div className="lab">Réel à l’heure</div><div className="cell" style={{ height: 76, background: '#10456b', color: '#fff', fontSize: '1.1rem' }}>{nf(b.tn)}</div><div className="cell" style={{ height: 76, background: '#3b1d2a', color: '#fff', fontSize: '1.1rem' }}>{nf(b.fp)}</div>
            <div className="lab">Réel en retard</div><div className="cell" style={{ height: 76, background: '#3b1d2a', color: '#fff', fontSize: '1.1rem' }}>{nf(b.fn)}</div><div className="cell" style={{ height: 76, background: '#10456b', color: '#fff', fontSize: '1.1rem' }}>{nf(b.tp)}</div>
          </div></Card>
        <Card title="Variables les plus importantes" sub={NAMES[cl.best]}><Box h={260}><BarChart layout="vertical" data={[...imp].reverse()} margin={{ left: 70 }}><Grid /><XAxis type="number" {...ax} /><YAxis type="category" dataKey="n" {...ax} width={140} tick={{ fill: C.axis, fontSize: 10 }} /><Tooltip {...tip} formatter={(v) => nf(v, 3)} /><Bar dataKey="v" fill={C.violet} radius={[0, 5, 5, 0]} /></BarChart></Box></Card>
        {sample.length > 0 && <Card title="Régression : prédit vs réel" sub={`${NAMES[rg.best]} · retard d’arrivée (min) · points proches de la diagonale = bonne prédiction`}><Box h={280}><ScatterChart><Grid /><XAxis type="number" dataKey="y" name="Réel" {...ax} unit=" min" /><YAxis type="number" dataKey="p" name="Prédit" {...ax} unit=" min" /><Tooltip {...tip} /><ReferenceLine segment={[{ x: -30, y: -30 }, { x: 150, y: 150 }]} stroke="#fff5" strokeDasharray="5 5" /><Scatter data={sample} fill={C.sky} fillOpacity={0.55} /></ScatterChart></Box></Card>}
        <Card title="Régression : comparaison" sub="RMSE plus bas = mieux"><Table columns={[{ key: 'k', label: 'Modèle', render: (r) => NAMES[r.k] + (r.k === rg.best ? ' ★' : '') }, { key: 'rmse', label: 'RMSE', num: true, render: (r) => nf(r.rmse, 1) }, { key: 'mae', label: 'MAE', num: true, render: (r) => nf(r.mae, 1) }, { key: 'r2', label: 'R²', num: true, render: (r) => nf(r.r2, 2) }]} rows={Object.keys(rg.models).map((k) => ({ k, ...rg.models[k] }))} />
          <p className="muted" style={{ marginTop: 8 }}>Référence « toujours prédire la moyenne » : RMSE {nf(rg.baseline_rmse, 1)} min.</p></Card>
      </div>
      <Callout kind={scn === 'pre' ? 'warn' : 'ok'} title={scn === 'pre' ? 'Résultat honnête.' : 'Excellent résultat.'}>{scn === 'pre' ? 'Avant le départ, les causes dominantes (météo, avion arrivé en retard) ne sont pas dans les données : les trois modèles plafonnent autour d’AUC 0,64. C’est une limite des données, pas du code.' : 'Une fois le retard au départ connu, la majeure partie de l’incertitude disparaît : le retard à l’arrivée est prédit à ± 9 minutes en moyenne.'}</Callout>
    </>
  )
}

function Clusters() {
  const c = useApi('/ml/clusters')
  return (
    <Async state={c}>{(d) => (
      <>
        <p className="muted" style={{ margin: '12px 0' }}>K-Means (k = {d.info.k}, choisi par le score de silhouette) regroupe les {d.airports.length} aéroports selon volume, retards, annulations, temps de roulage et distance moyenne. Les profils sont nommés automatiquement.</p>
        <ClusterMap airports={d.airports} />
        <div className="legend">{d.info.summary.map((s, i) => <span key={i}><i style={{ background: CLUSTER_COLORS[i % 7] }} />{s.cluster_name} ({s.aeroports})</span>)}</div>
        <Table columns={[{ key: 'cluster_name', label: 'Profil' }, { key: 'aeroports', label: 'Aéroports', num: true }, { key: 'vols_moyens', label: 'Vols moyens', num: true, render: (r) => nf(r.vols_moyens) }, { key: 'retard_depart_moyen', label: 'Retard dép. (min)', num: true, render: (r) => nf(r.retard_depart_moyen, 1) }, { key: 'taux_retard', label: '≥ 15 min', num: true, render: (r) => pct(r.taux_retard, 1) }, { key: 'taux_annulation', label: 'Annulés', num: true, render: (r) => pct(r.taux_annulation, 1) }]} rows={d.info.summary} />
      </>
    )}</Async>
  )
}

export default function Mllib({ onDone }) {
  const [tab, setTab] = useState('predict')
  const met = useApi('/ml/metrics')
  return (
    <Chapter title="Prédiction des retards" tagline="Probabilité qu’un vol arrive avec 15 min de retard ou plus, minutes de retard attendues, comparaison des modèles et profils d’aéroports." tech={["MLlib"]}>
      <Step n="5.1" title="Le pipeline MLlib">
        <p>Un <b>Pipeline</b> enchaîne les étapes de préparation et le modèle : il s’entraîne en une fois et se sauvegarde tel quel. Le projet entraîne deux scénarios : <b>avant le départ</b> (horaire, route, compagnie, saison) et <b>après décollage</b> (en plus : retard au départ).</p>
        <Code title="utils/ml_features.py · src/ml/11_ml_train.py">{`pipeline = Pipeline(stages=[
    StringIndexer(inputCol="AIRLINE", outputCol="AIRLINE_IDX", handleInvalid="keep"),
    OneHotEncoder(inputCols=["AIRLINE_IDX"], outputCols=["AIRLINE_OHE"]),
    VectorAssembler(inputCols=numeric_features + ["AIRLINE_OHE"], outputCol="raw"),
    StandardScaler(inputCol="raw", outputCol="features"),
    RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=120, maxDepth=10),
])
model = pipeline.fit(train)                       # 70 % entraînement
metrics = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(model.transform(test))
model.write().overwrite().save("models/classif_pre")`}</Code>
        <Callout kind="key" title="Pas de fuite de données.">Les taux de retard historiques (par aéroport, compagnie, heure, route…) sont calculés sur l’échantillon d’<b>entraînement uniquement</b>, avec un lissage, puis appliqués au test. Le découpage 70/15/15 est fixe (graine 42).</Callout>
      </Step>
      <Step n="5.2" title="">
        <Tabs value={tab} onChange={setTab} tabs={[{ id: 'predict', label: '🎯 Prédire un vol' }, { id: 'models', label: '📈 Performance des modèles' }, { id: 'clusters', label: '🗺️ Profils d’aéroports (K-Means)' }]} />
        {tab === 'predict' && <Predict />}
        {tab === 'models' && <Async state={met}>{(m) => <Models m={m} />}</Async>}
        {tab === 'clusters' && <Clusters />}
      </Step>
    </Chapter>
  )
}
