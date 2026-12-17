import React, { useState } from 'react'

export function Loading({ text = 'Calcul Spark en cours…' }) {
  return <div className="loading"><span className="spin" />{text}</div>
}
export function ErrorBox({ error }) {
  if (!error) return null
  return <div className="callout bad"><b>Erreur</b> — {error.message}</div>
}
export function Async({ state, children, text }) {
  if (state.error && !state.data) return <ErrorBox error={state.error} />
  if (!state.data) return <Loading text={text} />
  return children(state.data)
}

export function Kpi({ label, value, sub, color = 'sky', icon }) {
  return (
    <div className={`kpi c-${color}`}>
      <div className="kpi-ic">{icon}</div>
      <div><div className="kpi-l">{label}</div><div className="kpi-v">{value}</div>{sub && <div className="kpi-s">{sub}</div>}</div>
    </div>
  )
}
export const Kpis = ({ children }) => <div className="kpis">{children}</div>

export function Card({ title, sub, children, right, className = '' }) {
  return (
    <section className={`card ${className}`}>
      {(title || right) && <header><div><h3>{title}</h3>{sub && <p className="muted">{sub}</p>}</div>{right}</header>}
      {children}
    </section>
  )
}

export function Callout({ kind = 'info', title, children }) {
  const ic = { info: '💡', warn: '⚠️', ok: '✅', bad: '⛔', key: '🎯' }[kind]
  return <div className={`callout ${kind}`}><span className="ci">{ic}</span><div>{title && <b>{title} </b>}{children}</div></div>
}

export function Code({ children, lang = 'python', title }) {
  const [ok, setOk] = useState(false)
  const copy = () => { navigator.clipboard?.writeText(children).then(() => { setOk(true); setTimeout(() => setOk(false), 1200) }) }
  return (
    <div className="code">
      <div className="code-h"><span>{title || lang}</span><button onClick={copy}>{ok ? 'copié ✓' : 'copier'}</button></div>
      <pre><code>{children}</code></pre>
    </div>
  )
}

export function Step({ n = '', title, children }) {
  // Sections « .1 » = explication technique, repliee par defaut (code Spark reel du projet)
  if (String(n).endsWith('.1')) {
    return <details className="how"><summary>⚙️ {title} <small>· code Spark du projet</small></summary><div className="how-b">{children}</div></details>
  }
  return <section className="sec">{title && <h2>{title}</h2>}{children}</section>
}

export function Tabs({ tabs, value, onChange }) {
  return <div className="tabs">{tabs.map((t) => <button key={t.id} className={value === t.id ? 'on' : ''} onClick={() => onChange(t.id)}>{t.label}</button>)}</div>
}

export function Table({ columns, rows, max = 12, dense }) {
  return (
    <div className={`tbl ${dense ? 'dense' : ''}`}>
      <table>
        <thead><tr>{columns.map((c) => <th key={c.key} className={c.num ? 'r' : ''}>{c.label}</th>)}</tr></thead>
        <tbody>{rows.slice(0, max).map((r, i) => <tr key={i}>{columns.map((c) => <td key={c.key} className={c.num ? 'r' : ''}>{c.render ? c.render(r) : r[c.key]}</td>)}</tr>)}</tbody>
      </table>
    </div>
  )
}

export function Badge({ children, kind = '' }) { return <span className={`badge ${kind}`}>{children}</span> }

export function Hero({ kicker, title, children, plane = true }) {
  return (
    <div className="hero">
      <div className="hero-t">
        <div className="kicker">{kicker}</div>
        <h1>{title}</h1>
        <p>{children}</p>
      </div>
      {plane && <PlaneArt />}
    </div>
  )
}

export function PlaneArt() {
  return (
    <svg className="plane-art" viewBox="0 0 420 220" aria-hidden="true">
      <defs>
        <linearGradient id="trail" x1="0" x2="1"><stop offset="0" stopColor="#38BDF8" stopOpacity="0" /><stop offset="1" stopColor="#38BDF8" stopOpacity=".9" /></linearGradient>
        <linearGradient id="body" x1="0" x2="1" y1="0" y2="1"><stop offset="0" stopColor="#F8FAFC" /><stop offset="1" stopColor="#94A3B8" /></linearGradient>
      </defs>
      <circle cx="320" cy="60" r="38" fill="#FBBF24" opacity=".12" />
      <path id="arc" d="M10 200 Q 200 -40 410 170" fill="none" stroke="url(#trail)" strokeWidth="2.5" strokeDasharray="5 7" />
      <g className="flyer">
        <g transform="translate(-22,-22) scale(1.9)">
          <path d="M21 16v-2l-8-5V3.5a1.5 1.5 0 0 0-3 0V9l-8 5v2l8-2.5V19l-2 1.5V22l3.5-1 3.5 1v-1.5L13 19v-5.5z" fill="url(#body)" transform="rotate(90 12 12)" />
        </g>
      </g>
      <circle cx="10" cy="200" r="5" fill="#38BDF8" /><circle cx="410" cy="170" r="5" fill="#FBBF24" />
      <g fill="#334155"><circle cx="60" cy="40" r="1.4" /><circle cx="130" cy="22" r="1.2" /><circle cx="250" cy="30" r="1.4" /><circle cx="380" cy="24" r="1.2" /><circle cx="350" cy="110" r="1.2" /></g>
    </svg>
  )
}

export const EmbedCtx = React.createContext(false)

/** Page de la plateforme : en-tete compact + technologies Spark mises en oeuvre. */
export function Chapter({ title, tagline, tech = [], children }) {
  const embedded = React.useContext(EmbedCtx)
  if (embedded) return <div className="embedded">{children}</div>
  return (
    <article className="chapter">
      <header className="pg-h">
        <div>
          <h1>{title}</h1>
          <p className="tag">{tagline}</p>
        </div>
        {tech.length > 0 && <div className="techs"><small>Propulsé par</small>{tech.map((t) => <span key={t} className="tech">{t}</span>)}</div>}
      </header>
      {children}
    </article>
  )
}
