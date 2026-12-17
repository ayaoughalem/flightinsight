import React from 'react'
import { ResponsiveContainer, BarChart, Bar, LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, Cell, ComposedChart, Area, ScatterChart, Scatter, ZAxis, ReferenceLine, AreaChart } from 'recharts'

export const C = { sky: '#38BDF8', amber: '#FBBF24', rose: '#FB7185', green: '#34D399', violet: '#A78BFA', cyan: '#22D3EE', orange: '#FB923C', grid: '#1a2944', axis: '#6C80A0' }
const tip = { contentStyle: { background: '#0b1730', border: '1px solid #24477a', borderRadius: 10, color: '#E7EEF9' }, labelStyle: { color: '#9FB3D1' }, cursor: { fill: '#ffffff0d' } }
const ax = { stroke: C.axis, tick: { fill: C.axis, fontSize: 12 }, tickLine: false }

export const Box = ({ h = 300, children }) => <div style={{ width: '100%', height: h }}><ResponsiveContainer>{children}</ResponsiveContainer></div>
export { BarChart, Bar, LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, Cell, ComposedChart, Area, ScatterChart, Scatter, ZAxis, ReferenceLine, AreaChart }
export { tip, ax }
export const Grid = () => <CartesianGrid stroke={C.grid} strokeDasharray="3 3" vertical={false} />
