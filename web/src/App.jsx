import React, { useEffect, useState } from 'react'
import { useApi } from './api.js'
import Home from './chapters/Home.jsx'
import Lab from './chapters/Lab.jsx'
import DataFrames from './chapters/DataFrames.jsx'
import Streaming from './chapters/Streaming.jsx'
import Mllib from './chapters/Mllib.jsx'
import Graph from './chapters/Graph.jsx'
import Synthese from './chapters/Synthese.jsx'
import { PlaneArt } from './ui.jsx'

export const ROUTES = [
  { id: 'accueil', n: '▦', title: 'Tableau de bord', sub: 'Vue d’ensemble', C: Home, g: 'Plateforme' },
  { id: 'analyses', n: '📊', title: 'Analyses des vols', sub: 'Compagnies · aéroports · mois · routes', C: DataFrames, g: 'Plateforme' },
  { id: 'prediction', n: '🤖', title: 'Prédiction des retards', sub: 'Modèles de machine learning', C: Mllib, g: 'Plateforme' },
  { id: 'reseau', n: '🕸️', title: 'Réseau aérien', sub: 'Hubs, itinéraires, résilience', C: Graph, g: 'Plateforme' },
  { id: 'direct', n: '📡', title: 'Vols en direct', sub: 'Temps réel & streaming', C: Streaming, g: 'Plateforme' },
  { id: 'lab', n: '🧪', title: 'Spark Lab', sub: 'SQL · RDD · benchmark', C: Lab, g: 'Outils' },
  { id: 'projet', n: '📋', title: 'Projet & architecture', sub: 'Cahier des charges & bilan', C: Synthese, g: 'Outils' },
]

const getHash = () => (window.location.hash || '#/accueil').replace('#/', '') || 'accueil'

export default function App() {
  const [route, setRoute] = useState(getHash())
  const status = useApi('/status', [], { interval: 2500 })
  const st = status.data
  const ready = st?.ready

  useEffect(() => {
    const f = () => { setRoute(getHash()); window.scrollTo({ top: 0 }) }
    window.addEventListener('hashchange', f)
    return () => window.removeEventListener('hashchange', f)
  }, [])
  const go = (id) => { window.location.hash = '#/' + id }

  const idx = Math.max(0, ROUTES.findIndex((r) => r.id === route))
  const cur = ROUTES[idx]
  const C = cur.C

  if (st?.error) {
    return (
      <div className="boot"><div className="box"><div style={{ fontSize: 46 }}>⛔</div><h2>Spark n’a pas démarré</h2>
        <p>{st.error}</p>
        <p style={{ fontSize: '.85rem' }}>Vérifie que Java 17 ou 21 est installé (<code>java -version</code>) puis relance <code>python api.py</code>. Détails : docs/GUIDE_UTILISATION.md.</p></div></div>
    )
  }

  return (
    <>
      {!ready && (
        <div className="boot"><div className="box"><div style={{ width: 220, margin: '0 auto' }}><PlaneArt /></div>
          <h2>Démarrage d’Apache Spark…</h2><p>{st ? st.stage : 'connexion au serveur'}<br /><span style={{ fontSize: '.85rem' }}>20 à 60 secondes au premier lancement, puis tout est instantané.</span></p>
          <div className="runway"><i /></div></div></div>
      )}
      <div className="app">
        <aside className="side">
          <div className="brand"><div className="logo">✈️</div><div><b>FlightInsight</b><small>Plateforme d’analyse · Spark</small></div></div>
          <nav className="nav">
            {ROUTES.map((r, i) => (
              <React.Fragment key={r.id}>
                {(i === 0 || ROUTES[i - 1].g !== r.g) && <div className="nav-t">{r.g}</div>}
                <a className={r.id === route ? 'on' : ''} onClick={() => go(r.id)} href={'#/' + r.id}>
                  <span className="n">{r.n}</span><span className="t">{r.title}<small>{r.sub}</small></span>
                </a>
              </React.Fragment>
            ))}
          </nav>
          <div className="side-foot">
            <div className="eng"><span className={`dot ${ready ? '' : 'off'}`} />Moteur Apache Spark {st?.spark_version || ''} {ready ? 'actif' : 'en démarrage'}</div>
            <div style={{ marginTop: 8 }}>Données : vols US 2015 (Kaggle) · 299 481 vols · Streaming : OpenSky Network</div>
          </div>
        </aside>
        <main className="main">
          <C go={go} ready={ready} />
        </main>
      </div>
    </>
  )
}
