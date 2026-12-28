import { useCallback, useEffect, useState } from 'react'
import { buildAuthorizeURL, exchangeAuthorizationCode, getAccessToken, logoutOIDC } from './auth_oidc'
import {
  APPROVED_ASSET_TYPES,
  approveOTAsset,
  assignOTZone,
  fetchOTAssets,
  fetchOTAudit,
  fetchOTConduits,
  fetchOTIncidents,
  fetchOTIntelligence,
  fetchOTModbusTransactions,
  fetchOTRiskAssessments,
  fetchOTZones,
  type OTAsset,
  type OTConduit,
  type OTIncident,
  type OTIntelligenceMatch,
  type OTModbusTransaction,
  type OTOperatorAudit,
  type OTRiskAssessment,
  type OTZone,
  reviewOTConduit,
  searchOTRecords,
  type SearchResults,
  transitionOTIncident,
} from './ot_context_api'

type SubTab = 'overview' | 'assets' | 'zones' | 'conduits' | 'modbus' | 'incidents' | 'risk' | 'search' | 'intelligence' | 'audit'

export function OTContextPanel({ apiBase, tenantId }: { apiBase: string; tenantId: string }) {
  const [tab, setTab] = useState<SubTab>('overview')
  const [assets, setAssets] = useState<OTAsset[]>([])
  const [zones, setZones] = useState<OTZone[]>([])
  const [conduits, setConduits] = useState<OTConduit[]>([])
  const [modbus, setModbus] = useState<OTModbusTransaction[]>([])
  const [incidents, setIncidents] = useState<OTIncident[]>([])
  const [risks, setRisks] = useState<OTRiskAssessment[]>([])
  const [intel, setIntel] = useState<OTIntelligenceMatch[]>([])
  const [searchQuery, setSearchQuery] = useState('')
  const [searchRes, setSearchRes] = useState<SearchResults | null>(null)
  const [audit, setAudit] = useState<OTOperatorAudit[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [feedback, setFeedback] = useState<string | null>(null)

  const [selectedAssetType, setSelectedAssetType] = useState<Record<string, string>>({})
  const [assignAssetId, setAssignAssetId] = useState('')
  const [assignZoneId, setAssignZoneId] = useState('')
  const [assignReason, setAssignReason] = useState('')

  const loadAll = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const [a, z, c, m, inc, rsk, intl, au] = await Promise.all([
        fetchOTAssets(apiBase, tenantId),
        fetchOTZones(apiBase, tenantId),
        fetchOTConduits(apiBase, tenantId),
        fetchOTModbusTransactions(apiBase, tenantId),
        fetchOTIncidents(apiBase, tenantId),
        fetchOTRiskAssessments(apiBase, tenantId),
        fetchOTIntelligence(apiBase, tenantId),
        fetchOTAudit(apiBase, tenantId),
      ])
      setAssets(a)
      setZones(z)
      setConduits(c)
      setModbus(m)
      setIncidents(inc)
      setRisks(rsk)
      setIntel(intl)
      setAudit(au)
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setLoading(false)
    }
  }, [apiBase, tenantId])

  useEffect(() => {
    const params = new URLSearchParams(window.location.search)
    const code = params.get('code')
    const state = params.get('state')
    const issuer = (import.meta.env.VITE_OIDC_ISSUER_URL as string | undefined) ?? 'http://127.0.0.1:8080/realms/otsoc-dev'
    const clientId = (import.meta.env.VITE_OIDC_CLIENT_ID as string | undefined) ?? 'otsoc-dashboard'
    const redirectUri = (import.meta.env.VITE_OIDC_REDIRECT_URI as string | undefined) ?? 'http://127.0.0.1:5173/callback'
    if (window.location.pathname === '/callback' && code) {
      void exchangeAuthorizationCode({
        tokenEndpoint: `${issuer}/protocol/openid-connect/token`,
        clientId,
        redirectUri,
        code,
        returnedState: state,
      })
        .then(() => {
          window.history.replaceState({}, '', '/')
          return loadAll()
        })
        .catch((err) => setError(err instanceof Error ? err.message : String(err)))
    } else {
      void loadAll()
    }
  }, [loadAll])

  async function handleLoginOIDC() {
    const issuer = (import.meta.env.VITE_OIDC_ISSUER_URL as string | undefined) ?? 'http://127.0.0.1:8080/realms/otsoc-dev'
    const clientId = (import.meta.env.VITE_OIDC_CLIENT_ID as string | undefined) ?? 'otsoc-dashboard'
    const redirectUri = (import.meta.env.VITE_OIDC_REDIRECT_URI as string | undefined) ?? 'http://127.0.0.1:5173/callback'
    const audience = (import.meta.env.VITE_OIDC_API_AUDIENCE as string | undefined) ?? 'otsoc-api'
    const url = await buildAuthorizeURL({
      authorizeEndpoint: `${issuer}/protocol/openid-connect/auth`,
      clientId,
      redirectUri,
      audience,
    })
    window.location.assign(url)
  }

  async function handleApproveAsset(asset: OTAsset) {
    const nextType = selectedAssetType[asset.asset_id] || 'PLC'
    setError(null)
    setFeedback(null)
    try {
      await approveOTAsset(apiBase, tenantId, asset.asset_id, nextType, `Operator approved ${nextType}`)
      setFeedback(`Approved asset ${asset.display_name || asset.asset_id} as ${nextType}`)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    }
  }

  async function handleReviewConduit(conduitId: string, decision: 'APPROVED' | 'REJECTED') {
    setError(null)
    setFeedback(null)
    try {
      await reviewOTConduit(apiBase, tenantId, conduitId, decision, `Operator ${decision.toLowerCase()} conduit`)
      setFeedback(`Conduit ${conduitId} marked ${decision}`)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    }
  }

  async function handleAssignZone(e: React.FormEvent) {
    e.preventDefault()
    if (!assignAssetId || !assignZoneId) return
    setError(null)
    setFeedback(null)
    try {
      await assignOTZone(apiBase, tenantId, assignAssetId, assignZoneId, assignReason || 'Operator zone assignment')
      setFeedback(`Assigned asset ${assignAssetId} to zone ${assignZoneId}`)
      setAssignReason('')
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    }
  }

  const unknownCount = assets.filter((a) => a.asset_type === 'UNKNOWN').length
  const approvedConduits = conduits.filter((c) => c.authorization_status === 'APPROVED').length
  const rejectedConduits = conduits.filter((c) => c.authorization_status === 'REJECTED').length

  return (
    <section aria-label="OT Context Engine">
      <div style={{ display: 'flex', gap: '0.5rem', flexWrap: 'wrap', marginBottom: '1rem' }}>
        {(['overview', 'assets', 'zones', 'conduits', 'modbus', 'incidents', 'risk', 'search', 'intelligence', 'audit'] as SubTab[]).map((t) => (
          <button key={t} type="button" onClick={() => setTab(t)} disabled={tab === t}>
            {t.toUpperCase()}
          </button>
        ))}
        <button type="button" onClick={() => void loadAll()} disabled={loading}>
          {loading ? 'Refreshing...' : 'Refresh OT Context'}
        </button>
        {getAccessToken() ? (
          <button type="button" onClick={() => { logoutOIDC(); setAssets([]); setIncidents([]); setRisks([]); setIntel([]); setSearchRes(null) }}>
            Logout
          </button>
        ) : (
          <button type="button" onClick={() => void handleLoginOIDC()}>
            Login (OIDC)
          </button>
        )}
      </div>

      {error && <div role="alert" style={{ color: '#ff6b6b', marginBottom: '0.75rem' }}>{error}</div>}
      {feedback && <div role="status" style={{ color: '#51cf66', marginBottom: '0.75rem' }}>{feedback}</div>}

      {tab === 'overview' && (
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(160px, 1fr))', gap: '0.75rem' }}>
          <div><strong>Total Assets:</strong> {assets.length}</div>
          <div><strong>UNKNOWN Assets:</strong> {unknownCount}</div>
          <div><strong>Classified Assets:</strong> {assets.length - unknownCount}</div>
          <div><strong>OT Zones:</strong> {zones.length}</div>
          <div><strong>Conduits (Approved/Rejected):</strong> {conduits.length} ({approvedConduits}/{rejectedConduits})</div>
          <div><strong>Modbus Transactions:</strong> {modbus.length}</div>
          <div><strong>Audit Records:</strong> {audit.length}</div>
        </div>
      )}

      {tab === 'assets' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead>
            <tr><th>Asset ID</th><th>Display Name</th><th>Type</th><th>Confidence</th><th>Approve Classification</th></tr>
          </thead>
          <tbody>
            {assets.map((a) => (
              <tr key={a.asset_id}>
                <td>{a.asset_id}</td>
                <td>{a.display_name || '-'}</td>
                <td>{a.asset_type}</td>
                <td>{a.confidence}</td>
                <td>
                  <select
                    aria-label={`Select type for ${a.asset_id}`}
                    value={selectedAssetType[a.asset_id] || 'PLC'}
                    onChange={(e) => setSelectedAssetType({ ...selectedAssetType, [a.asset_id]: e.target.value })}
                  >
                    {APPROVED_ASSET_TYPES.map((t) => <option key={t} value={t}>{t}</option>)}
                  </select>
                  <button type="button" onClick={() => void handleApproveAsset(a)}>Approve</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'zones' && (
        <div>
          <form onSubmit={(e) => void handleAssignZone(e)} style={{ display: 'flex', gap: '0.5rem', marginBottom: '1rem' }}>
            <select aria-label="Asset" value={assignAssetId} onChange={(e) => setAssignAssetId(e.target.value)}>
              <option value="">Select Asset</option>
              {assets.map((a) => <option key={a.asset_id} value={a.asset_id}>{a.display_name || a.asset_id}</option>)}
            </select>
            <select aria-label="Zone" value={assignZoneId} onChange={(e) => setAssignZoneId(e.target.value)}>
              <option value="">Select Zone</option>
              {zones.map((z) => <option key={z.zone_id} value={z.zone_id}>{z.name} ({z.security_level})</option>)}
            </select>
            <input placeholder="Reason" value={assignReason} onChange={(e) => setAssignReason(e.target.value)} />
            <button type="submit">Assign Zone</button>
          </form>
          <table style={{ width: '100%', textAlign: 'left' }}>
            <thead><tr><th>Zone ID</th><th>Name</th><th>Security Level</th><th>Purpose</th></tr></thead>
            <tbody>
              {zones.map((z) => (
                <tr key={z.zone_id}><td>{z.zone_id}</td><td>{z.name}</td><td>{z.security_level}</td><td>{z.purpose || '-'}</td></tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {tab === 'conduits' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Conduit ID</th><th>Src Zone</th><th>Dst Zone</th><th>Protocol</th><th>Status</th><th>Review</th></tr></thead>
          <tbody>
            {conduits.map((c) => (
              <tr key={c.conduit_id}>
                <td>{c.conduit_id}</td><td>{c.src_zone_id}</td><td>{c.dst_zone_id}</td><td>{c.protocol}</td><td>{c.authorization_status}</td>
                <td>
                  <button type="button" onClick={() => void handleReviewConduit(c.conduit_id, 'APPROVED')}>Approve</button>
                  <button type="button" onClick={() => void handleReviewConduit(c.conduit_id, 'REJECTED')}>Reject</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'modbus' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Observed</th><th>UID</th><th>Tx ID</th><th>Unit</th><th>FC</th><th>Class</th><th>Status</th></tr></thead>
          <tbody>
            {modbus.map((m) => (
              <tr key={m.tx_record_id}>
                <td>{m.observed_at}</td><td>{m.connection_uid || '(historical)'}</td><td>{m.tx_id}</td><td>{m.unit_id}</td><td>{m.function_code}</td><td>{m.operation_class}</td><td>{m.match_status}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'incidents' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Incident ID</th><th>Rule</th><th>Asset</th><th>Severity</th><th>Status</th><th>Evidence</th><th>Actions</th></tr></thead>
          <tbody>
            {incidents.map((inc) => (
              <tr key={inc.incident_id}>
                <td>{inc.incident_id}</td><td>{inc.correlation_rule}</td><td>{inc.asset_id}</td><td>{inc.severity}</td><td>{inc.status}</td><td>{inc.evidence_event_ids.length}</td>
                <td>
                  {inc.status === 'OPEN' && <button type="button" onClick={() => void transitionOTIncident(apiBase, tenantId, inc.incident_id, 'ACKNOWLEDGED', 'Operator acknowledged').then(() => loadAll())}>Acknowledge</button>}
                  {inc.status !== 'RESOLVED' && <button type="button" onClick={() => void transitionOTIncident(apiBase, tenantId, inc.incident_id, 'RESOLVED', 'Operator resolved').then(() => loadAll())}>Resolve</button>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'risk' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Assessed</th><th>Asset</th><th>Score</th><th>Level</th><th>Rule</th><th>Factors</th><th>Reason</th></tr></thead>
          <tbody>
            {risks.map((r) => (
              <tr key={r.assessment_id}>
                <td>{r.assessed_at}</td><td>{r.asset_id}</td><td>{r.risk_score}</td><td>{r.risk_level}</td><td>{r.rule_version}</td><td>{JSON.stringify(r.factors)}</td><td>{r.reason}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'search' && (
        <div>
          <form onSubmit={(e) => { e.preventDefault(); if (searchQuery.trim()) void searchOTRecords(apiBase, tenantId, searchQuery).then(setSearchRes).catch((err) => setError(String(err))) }} style={{ display: 'flex', gap: '0.5rem', marginBottom: '1rem' }}>
            <input aria-label="Search query" placeholder="Search events, assets, incidents..." value={searchQuery} onChange={(e) => setSearchQuery(e.target.value)} />
            <button type="submit">Search</button>
            <button type="button" onClick={() => { setSearchQuery(''); setSearchRes(null) }}>Clear</button>
          </form>
          {searchRes && (
            <div>
              <p><strong>Results for &ldquo;{searchRes.query}&rdquo;:</strong> {searchRes.events.length} events, {searchRes.assets.length} assets, {searchRes.incidents.length} incidents</p>
            </div>
          )}
        </div>
      )}

      {tab === 'intelligence' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Matched At</th><th>Indicator</th><th>Event ID</th><th>Matched Value</th><th>Explanation</th></tr></thead>
          <tbody>
            {intel.map((m) => (
              <tr key={m.match_id}>
                <td>{m.matched_at}</td><td>{m.indicator_id}</td><td>{m.event_id}</td><td>{m.matched_value}</td><td>{m.explanation}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {tab === 'audit' && (
        <table style={{ width: '100%', textAlign: 'left' }}>
          <thead><tr><th>Time</th><th>Operator</th><th>Action</th><th>Resource</th><th>Prev</th><th>New</th><th>Reason</th></tr></thead>
          <tbody>
            {audit.map((r) => (
              <tr key={r.audit_id}>
                <td>{r.created_at}</td><td>{r.operator_id}</td><td>{r.action_type}</td><td>{r.resource_type}:{r.resource_id}</td><td>{r.previous_state}</td><td>{r.new_state}</td><td>{r.reason}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}
