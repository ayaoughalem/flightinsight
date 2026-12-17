import React, { useEffect, useRef } from 'react'
import L from 'leaflet'
import { nf } from './api.js'

const TILES = 'https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png'

function useMap(center, zoom, deps = []) {
  const el = useRef(null)
  const map = useRef(null)
  const layer = useRef(null)
  useEffect(() => {
    const m = L.map(el.current, { center: [center[0], center[1]], zoom, zoomControl: true, attributionControl: true, worldCopyJump: true, preferCanvas: true })
    L.tileLayer(TILES, { attribution: '© OpenStreetMap · © CARTO', maxZoom: 12, subdomains: 'abcd' }).addTo(m)
    layer.current = L.layerGroup().addTo(m)
    map.current = m
    setTimeout(() => m.invalidateSize(), 60)
    return () => { m.remove(); map.current = null }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps)
  return { el, map, layer }
}

// ---- couleurs ----
export const lerp = (a, b, t) => a.map((v, i) => Math.round(v + (b[i] - v) * t))
export function ramp(t, stops = [[52, 211, 153], [251, 191, 36], [244, 63, 94]]) {
  t = Math.max(0, Math.min(1, t))
  const n = stops.length - 1
  const i = Math.min(n - 1, Math.floor(t * n))
  const c = lerp(stops[i], stops[i + 1], t * n - i)
  return `rgb(${c[0]},${c[1]},${c[2]})`
}
const altColor = (ft) => ramp(Math.min(ft / 40000, 1), [[56, 189, 248], [167, 139, 250], [251, 191, 36]])
const spdColor = (kmh) => ramp(Math.min(kmh / 950, 1), [[52, 211, 153], [251, 191, 36], [251, 113, 133]])

const PLANE = 'M21 16v-2l-8-5V3.5a1.5 1.5 0 0 0-3 0V9l-8 5v2l8-2.5V19l-2 1.5V22l3.5-1 3.5 1v-1.5L13 19v-5.5z'
const planeIcon = (color, heading, size, alert) => L.divIcon({
  className: 'plane-ic', iconSize: [size, size], iconAnchor: [size / 2, size / 2],
  html: `<svg width="${size}" height="${size}" viewBox="0 0 24 24" style="transform:rotate(${heading || 0}deg)">${alert ? '<circle cx="12" cy="12" r="11" fill="#f43f5e" opacity=".35"/>' : ''}<path d="${PLANE}" fill="${color}" stroke="#04101e" stroke-width=".8"/></svg>`,
})

/** Avions orientes selon le cap, colores par altitude ou vitesse. */
export function PlanesMap({ planes, center, zoom, colorBy = 'alt', height }) {
  const { el, map, layer } = useMap(center, zoom, [center[0], center[1], zoom])
  useEffect(() => {
    if (!map.current) return
    layer.current.clearLayers()
    planes.forEach((p) => {
      if (p.lat == null || p.lon == null) return
      const alert = !!p.emergency
      const c = alert ? '#FB7185' : p.on_ground ? '#64748B' : colorBy === 'alt' ? altColor(p.alt_ft || 0) : spdColor(p.speed_kmh || 0)
      const m = L.marker([p.lat, p.lon], { icon: planeIcon(c, p.heading, alert ? 26 : 20, alert), zIndexOffset: alert ? 1000 : 0 })
      m.bindTooltip(`<b>${p.callsign || p.icao24}</b> ${p.airline ? '· ' + p.airline : ''}<br/>${p.country || ''}<br/>${nf(p.alt_ft)} ft · ${nf(p.speed_kmh)} km/h · cap ${nf(p.heading)}°<br/>${p.phase || ''}${p.emergency ? '<br/><b style="color:#FB7185">🚨 ' + p.emergency + '</b>' : ''}`, { direction: 'top', offset: [0, -8] })
      m.addTo(layer.current)
    })
  }, [planes, colorBy, map, layer])
  return <div className="map" style={height ? { height } : null} ref={el} />
}

/** Reseau d'aeroports : arcs (epaisseur = vols, couleur = retard), noeuds (taille = PageRank). */
export function NetworkMap({ nodes, arcs, colorBy = 'delay', path, height }) {
  const { el, map, layer } = useMap([39, -96], 4, [])
  useEffect(() => {
    if (!map.current) return
    layer.current.clearLayers()
    const maxF = Math.max(...arcs.map((a) => a.n_flights), 1)
    const delays = nodes.map((n) => n.avg_delay_out).filter((v) => v != null).sort((a, b) => a - b)
    const lo = delays[Math.floor(delays.length * 0.05)] ?? 0
    const hi = delays[Math.floor(delays.length * 0.95)] ?? 1
    const maxPr = Math.max(...nodes.map((n) => n.pagerank), 1e-9)
    arcs.forEach((a) => {
      const t = ((a.avg_arr_delay ?? 0) - lo) / (hi - lo || 1)
      L.polyline(curve([a.src_lat, a.src_lon], [a.dst_lat, a.dst_lon]), { color: ramp(t), weight: 0.6 + (a.n_flights / maxF) * 3.2, opacity: path ? 0.14 : 0.42 })
        .bindTooltip(`${a.src} → ${a.dst}<br/>${nf(a.n_flights)} vols · retard ${nf(a.avg_arr_delay, 1)} min`, { sticky: true }).addTo(layer.current)
    })
    nodes.forEach((n) => {
      const t = colorBy === 'delay' ? ((n.avg_delay_out ?? 0) - lo) / (hi - lo || 1) : Math.sqrt(n.pagerank / maxPr)
      const col = colorBy === 'delay' ? ramp(t) : ramp(t, [[30, 64, 110], [56, 189, 248], [251, 191, 36]])
      L.circleMarker([n.LATITUDE, n.LONGITUDE], { radius: 2.5 + Math.sqrt(n.pagerank / maxPr) * 10, color: '#04101e', weight: 1, fillColor: col, fillOpacity: 0.92 })
        .bindTooltip(`<b>${n.CITY}</b> (${n.IATA_CODE})<br/>PageRank ×1000 : <b>${nf(n.pagerank * 1000, 1)}</b><br/>${n.out_degree} destinations · ${nf(n.out_flights)} départs<br/>Retard moyen : ${nf(n.avg_delay_out, 1)} min`).addTo(layer.current)
    })
    if (path && path.length > 1) {
      const pts = path.map((p) => [p.lat, p.lon])
      for (let i = 0; i < pts.length - 1; i++) L.polyline(curve(pts[i], pts[i + 1]), { color: '#38BDF8', weight: 4.5, opacity: 0.95 }).addTo(layer.current)
      path.forEach((p, i) => L.circleMarker([p.lat, p.lon], { radius: 8, color: '#fff', weight: 2, fillColor: i === 0 ? '#34D399' : i === path.length - 1 ? '#FBBF24' : '#38BDF8', fillOpacity: 1 })
        .bindTooltip(`<b>${p.code}</b> ${p.city}`, { permanent: true, direction: 'top', offset: [0, -8] }).addTo(layer.current))
      map.current.fitBounds(L.latLngBounds(pts).pad(0.35))
    }
  }, [nodes, arcs, colorBy, path, map, layer])
  return <div className="map tall" style={height ? { height } : null} ref={el} />
}

/** Segment courbe (arc de cercle approche) entre deux points [lat,lon]. */
function curve(a, b, n = 18) {
  const mx = (a[0] + b[0]) / 2, my = (a[1] + b[1]) / 2
  const dx = b[1] - a[1], dy = b[0] - a[0]
  const k = 0.16
  const cx = mx - dy * k, cy = my + dx * k
  const out = []
  for (let i = 0; i <= n; i++) {
    const t = i / n
    out.push([(1 - t) ** 2 * a[0] + 2 * (1 - t) * t * cx + t * t * b[0], (1 - t) ** 2 * a[1] + 2 * (1 - t) * t * cy + t * t * b[1]])
  }
  return out
}

export const CLUSTER_COLORS = ['#38BDF8', '#FBBF24', '#FB7185', '#34D399', '#A78BFA', '#22D3EE', '#FB923C']
export function ClusterMap({ airports }) {
  const { el, map, layer } = useMap([39, -96], 4, [])
  useEffect(() => {
    if (!map.current) return
    layer.current.clearLayers()
    airports.forEach((a) => {
      L.circleMarker([a.LATITUDE, a.LONGITUDE], { radius: 4 + Math.min(Math.sqrt(a.n_flights) / 6, 12), color: '#04101e', weight: 1, fillColor: CLUSTER_COLORS[a.cluster % 7], fillOpacity: 0.9 })
        .bindTooltip(`<b>${a.CITY}</b> (${a.ORIGIN_AIRPORT})<br/>${a.cluster_name}<br/>${nf(a.n_flights)} vols · ${(a.late_rate * 100).toFixed(0)} % en retard`).addTo(layer.current)
    })
  }, [airports, map, layer])
  return <div className="map" ref={el} />
}
