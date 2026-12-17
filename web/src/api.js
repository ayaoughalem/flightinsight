import { useEffect, useRef, useState } from 'react'

export async function api(path, opts) {
  const r = await fetch('/api' + path, opts)
  if (!r.ok) {
    let m
    try { m = (await r.json()).detail } catch { /* pas de JSON */ }
    const e = new Error(m || r.statusText)
    e.status = r.status
    throw e
  }
  return r.json()
}

export const post = (path, body) => api(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body ?? {}) })

/** Charge une ressource ; se relance si `deps` change ; `interval` (ms) pour rafraichir. */
export function useApi(path, deps = [], { interval = 0, enabled = true } = {}) {
  const [state, setState] = useState({ data: null, error: null, loading: true })
  const seq = useRef(0)
  useEffect(() => {
    if (!enabled || !path) return undefined
    let stop = false
    const run = async (first) => {
      const n = ++seq.current
      if (first) setState((s) => ({ ...s, loading: true, error: null }))
      try {
        const data = await api(path)
        if (!stop && n === seq.current) setState({ data, error: null, loading: false })
      } catch (error) {
        if (!stop && n === seq.current) setState((s) => ({ data: first ? null : s.data, error, loading: false }))
      }
    }
    run(true)
    const t = interval ? setInterval(() => run(false), interval) : null
    return () => { stop = true; if (t) clearInterval(t) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [path, enabled, interval, ...deps])
  return state
}

export const nf = (v, d = 0) => (v == null || Number.isNaN(v) ? '–' : Number(v).toLocaleString('fr-FR', { minimumFractionDigits: d, maximumFractionDigits: d }))
export const pct = (v, d = 0) => (v == null ? '–' : `${(v * 100).toFixed(d)} %`)
export const MONTHS = ['janv.', 'févr.', 'mars', 'avr.', 'mai', 'juin', 'juil.', 'août', 'sept.', 'oct.', 'nov.', 'déc.']
export const DOW = ['lun.', 'mar.', 'mer.', 'jeu.', 'ven.', 'sam.', 'dim.']
