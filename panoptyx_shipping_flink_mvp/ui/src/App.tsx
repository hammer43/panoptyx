import React, { useMemo, useState } from 'react'

type ChatResp = { answer: string; context: any }

const API_BASE = (import.meta as any).env?.VITE_PANOPTYX_API || 'http://localhost:8081'

export default function App() {
  const [productId, setProductId] = useState('P123')
  const [region, setRegion] = useState('CA-ON')
  const [q, setQ] = useState('Why did we raise price?')
  const [resp, setResp] = useState<ChatResp | null>(null)
  const [loading, setLoading] = useState(false)

  const canScope = useMemo(() => productId.trim().length > 0 && region.trim().length > 0, [productId, region])

  async function send() {
    setLoading(true)
    setResp(null)
    try {
      const r = await fetch(`${API_BASE}/chat`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          query: q,
          product_id: canScope ? productId : null,
          region: canScope ? region : null,
          limit: 5
        })
      })
      const data = await r.json()
      setResp(data)
    } catch (e: any) {
      setResp({ answer: `Error: ${String(e)}`, context: {} })
    } finally {
      setLoading(false)
    }
  }

  return (
    <div style={{ fontFamily: 'system-ui', padding: 16, maxWidth: 900, margin: '0 auto' }}>
      <h2>Panoptyx Shipping — LLM Interface</h2>
      <p style={{ marginTop: -8, color: '#555' }}>
        Ask “why” / “what changed” / “top pressure” questions over the live stream (served by <code>services/llm_api</code>).
      </p>

      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12, marginBottom: 12 }}>
        <label>
          Product ID
          <input value={productId} onChange={e => setProductId(e.target.value)} style={{ width: '100%', padding: 8 }} />
        </label>
        <label>
          Region
          <input value={region} onChange={e => setRegion(e.target.value)} style={{ width: '100%', padding: 8 }} />
        </label>
      </div>

      <label>
        Question
        <textarea value={q} onChange={e => setQ(e.target.value)} rows={3} style={{ width: '100%', padding: 8 }} />
      </label>

      <div style={{ display: 'flex', gap: 8, marginTop: 10 }}>
        <button onClick={send} disabled={loading} style={{ padding: '8px 14px', cursor: 'pointer' }}>
          {loading ? 'Asking…' : 'Ask'}
        </button>
        <button
          onClick={() => setQ('Top 5 SKUs under pressure right now and why?')}
          style={{ padding: '8px 14px', cursor: 'pointer' }}
        >
          Top pressure
        </button>
      </div>

      <hr style={{ margin: '16px 0' }} />

      <h3>Answer</h3>
      <pre style={{ background: '#f6f6f6', padding: 12, whiteSpace: 'pre-wrap' }}>
        {resp ? resp.answer : '(no response yet)'}
      </pre>

      <h3>Context (debug)</h3>
      <pre style={{ background: '#f6f6f6', padding: 12, whiteSpace: 'pre-wrap' }}>
        {resp ? JSON.stringify(resp.context, null, 2) : '{}'}
      </pre>
    </div>
  )
}
