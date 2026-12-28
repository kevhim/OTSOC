import { getAccessToken } from './auth_oidc.ts'

export interface OTAsset {
  asset_id: string
  tenant_id: string
  display_name: string
  asset_type: string
  confidence: string
  lifecycle_status: string
  first_observed_at: string
  last_observed_at: string
}

export interface OTZone {
  zone_id: string
  tenant_id: string
  name: string
  purpose: string
  security_level: string
}

export interface OTConduit {
  conduit_id: string
  tenant_id: string
  src_zone_id: string
  dst_zone_id: string
  directionality: string
  protocol: string
  dst_port?: number | null
  authorization_status: string
}

export interface OTModbusTransaction {
  tx_record_id: string
  tenant_id: string
  source_event_id: string
  src_asset_id?: string
  dst_asset_id?: string
  tx_id: number
  unit_id: number
  function_code: number
  operation_class: string
  match_status: string
  connection_uid: string
  observed_at: string
}

export interface OTOperatorAudit {
  audit_id: string
  tenant_id: string
  operator_id: string
  action_type: string
  resource_type: string
  resource_id: string
  previous_state: string
  new_state: string
  reason: string
  created_at: string
}

export interface OTIncident {
  incident_id: string
  tenant_id: string
  asset_id: string
  correlation_rule: string
  severity: string
  status: string
  evidence_event_ids: string[]
  reason: string
  first_seen_at: string
  last_seen_at: string
}

export interface OTRiskAssessment {
  assessment_id: string
  tenant_id: string
  asset_id: string
  risk_score: number
  risk_level: string
  rule_version: string
  factors: Record<string, number>
  contributing_event_ids: string[]
  reason: string
  assessed_at: string
}

export interface SearchEventHit {
  event_id: string
  source: string
  category: string
  severity: string
  action: string
  occurred_at: string
}

export interface SearchResults {
  tenant_id: string
  query: string
  events: SearchEventHit[]
  assets: OTAsset[]
  incidents: OTIncident[]
}

export interface OTIntelligenceMatch {
  match_id: string
  tenant_id: string
  indicator_id: string
  event_id: string
  asset_id: string
  matched_value: string
  explanation: string
  matched_at: string
}

export const APPROVED_ASSET_TYPES = [
  'PLC',
  'RTU',
  'HMI',
  'SCADA_SERVER',
  'EWS',
  'INDUSTRIAL_GATEWAY',
  'HISTORIAN',
  'NETWORK_INFRA',
  'UNKNOWN',
] as const

async function otFetch<T>(url: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers)
  const token = getAccessToken()
  if (token && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${token}`)
  }
  const res = await fetch(url, { ...init, headers })
  if (res.status === 401) {
    throw new Error('Unauthorized (401): operator authentication required')
  }
  if (res.status === 403) {
    throw new Error('Forbidden (403): insufficient permissions or cross-tenant access denied')
  }
  if (!res.ok) {
    const text = await res.text()
    throw new Error(`HTTP ${res.status}: ${text || res.statusText}`)
  }
  return (await res.json()) as T
}

export function otUrl(apiBase: string, path: string, tenantId: string, extra?: Record<string, string | number>): string {
  const base = apiBase.replace(/\/+$/, '')
  const params = new URLSearchParams({ tenant_id: tenantId })
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      params.set(k, String(v))
    }
  }
  return `${base}${path}?${params.toString()}`
}

export async function fetchOTAssets(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTAsset[]> {
  const data = await otFetch<{ items: OTAsset[] | null }>(otUrl(apiBase, '/v1/ot/assets', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function fetchOTZones(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTZone[]> {
  const data = await otFetch<{ items: OTZone[] | null }>(otUrl(apiBase, '/v1/ot/zones', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function fetchOTConduits(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTConduit[]> {
  const data = await otFetch<{ items: OTConduit[] | null }>(otUrl(apiBase, '/v1/ot/conduits', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function fetchOTModbusTransactions(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTModbusTransaction[]> {
  const data = await otFetch<{ items: OTModbusTransaction[] | null }>(otUrl(apiBase, '/v1/ot/modbus-transactions', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function fetchOTAudit(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTOperatorAudit[]> {
  const data = await otFetch<{ items: OTOperatorAudit[] | null }>(otUrl(apiBase, '/v1/ot/audit', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function approveOTAsset(apiBase: string, tenantId: string, assetId: string, assetType: string, reason: string) {
  return otFetch<{ status: string }>(otUrl(apiBase, '/v1/ot/assets/approve', tenantId), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ asset_id: assetId, asset_type: assetType, reason }),
  })
}

export async function reviewOTConduit(apiBase: string, tenantId: string, conduitId: string, decision: 'APPROVED' | 'REJECTED', reason: string) {
  return otFetch<{ status: string }>(otUrl(apiBase, '/v1/ot/conduits/review', tenantId), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ conduit_id: conduitId, decision, reason }),
  })
}

export async function assignOTZone(apiBase: string, tenantId: string, assetId: string, zoneId: string, reason: string) {
  return otFetch<{ status: string }>(otUrl(apiBase, '/v1/ot/zones/assign', tenantId), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ asset_id: assetId, zone_id: zoneId, reason }),
  })
}

export async function fetchOTIncidents(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTIncident[]> {
  const data = await otFetch<{ items: OTIncident[] | null }>(otUrl(apiBase, '/v1/ot/incidents', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function fetchOTRiskAssessments(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTRiskAssessment[]> {
  const data = await otFetch<{ items: OTRiskAssessment[] | null }>(otUrl(apiBase, '/v1/ot/risk-assessments', tenantId, { limit, offset }))
  return data.items ?? []
}

export async function transitionOTIncident(apiBase: string, tenantId: string, incidentId: string, status: 'ACKNOWLEDGED' | 'RESOLVED', reason: string) {
  return otFetch<{ status: string }>(otUrl(apiBase, '/v1/ot/incidents/transition', tenantId), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ incident_id: incidentId, status, reason }),
  })
}

export async function searchOTRecords(apiBase: string, tenantId: string, q: string, limit = 20, offset = 0): Promise<SearchResults> {
  return otFetch<SearchResults>(otUrl(apiBase, '/v1/search', tenantId, { q, limit, offset }))
}

export async function fetchOTIntelligence(apiBase: string, tenantId: string, limit = 50, offset = 0): Promise<OTIntelligenceMatch[]> {
  const data = await otFetch<{ items: OTIntelligenceMatch[] | null }>(otUrl(apiBase, '/v1/ot/intelligence', tenantId, { limit, offset }))
  return data.items ?? []
}
