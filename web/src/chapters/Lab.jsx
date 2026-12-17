import React, { useState } from 'react'
import { Chapter, Tabs, EmbedCtx } from '../ui.jsx'
import Rdd from './Rdd.jsx'
import Sql from './Sql.jsx'

export default function Lab(props) {
  const [tab, setTab] = useState('sql')
  return (
    <Chapter title="Spark Lab" tagline="L’atelier technique de la plateforme : console SQL, plans d’exécution Catalyst, RDD contre DataFrame et benchmark." tech={['Spark SQL', 'RDD', 'DataFrames']}>
      <Tabs value={tab} onChange={setTab} tabs={[{ id: 'sql', label: '🧾 Console SQL & plans' }, { id: 'rdd', label: '🧱 RDD vs DataFrame & benchmark' }]} />
      <EmbedCtx.Provider value={true}>
        {tab === 'sql' ? <Sql {...props} /> : <Rdd {...props} />}
      </EmbedCtx.Provider>
    </Chapter>
  )
}
