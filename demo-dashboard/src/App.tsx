import { useEffect, useRef, useState } from 'react'
import './App.css'
import { fetchTenantData } from './tenant_query.ts'
import {
  DEMO_TENANT_PRESETS,
  createDemoSnapshot,
  createLiveTelemetryTick,
  createSimulatedAttackBurst,
} from './demo_data.ts'
import type {
  DemoSnapshot,
  GovernorMode,
  SecurityAlert,
  Severity,
  TelemetryEvent,
} from './demo_data.ts'

interface LiveEvent {
  event_id: string
  tenant_id: string
  site_id: string
  occurred_at: string
  severity: string
  source: string
  category: string
}

interface LiveAlert {
  alert_id: string
  event_id: string
  tenant_id: string
  severity: string
  description: string
  created_at: string
}

function severityBadgeClass(severity: string): string {
  switch (severity.toUpperCase()) {
    case 'CRITICAL':
      return 'badge badge-critical'
    case 'HIGH':
      return 'badge badge-high'
    case 'WARNING':
      return 'badge badge-warning'
    default:
      return 'badge badge-info'
  }
}

function formatClock(isoOrMs: string | number): string {
  return new Date(isoOrMs).toLocaleTimeString([], {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  })
}

function formatFullDateTime(ms: number): string {
  return new Date(ms).toLocaleString([], {
    year: 'numeric',
    month: 'short',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  })
}

function nextGovernorMode(current: GovernorMode): GovernorMode {
  if (current === 'NORMAL') return 'RESOURCE-SAVER'
  if (current === 'RESOURCE-SAVER') return 'EMERGENCY'
  return 'NORMAL'
}

export function App() {
  const [demoMode, setDemoMode] = useState<boolean>(true)
  const [liveStream, setLiveStream] = useState<boolean>(true)
  const [tenantId, setTenantId] = useState<string>('rural-substation-01')
  const [demoState, setDemoState] = useState<DemoSnapshot>(() =>
    createDemoSnapshot('rural-substation-01'),
  )
  const [clockMs, setClockMs] = useState<number>(() => Date.now())

  // Live API mode states (preserved from Phase 1 + tenant request isolation)
  const [liveEvents, setLiveEvents] = useState<LiveEvent[]>([])
  const [liveAlerts, setLiveAlerts] = useState<LiveAlert[]>([])
  const [apiBase, setApiBase] = useState<string>(
    (import.meta.env.VITE_API_BASE_URL as string | undefined) ?? '',
  )
  const [errorMessage, setErrorMessage] = useState<string | null>(null)
  const [lastFetched, setLastFetched] = useState<string | null>(null)
  const queryGenRef = useRef<number>(0)

  const validationError = !tenantId.trim() ? 'tenant_id must not be empty' : null
  const displayedError = !demoMode ? validationError || errorMessage : null

  const handleSelectTenant = (nextTenant: string) => {
    setTenantId(nextTenant)
    setErrorMessage(null)
    setLastFetched(null)
    setLiveEvents([])
    setLiveAlerts([])
    if (nextTenant.trim()) {
      setDemoState(createDemoSnapshot(nextTenant.trim()))
    }
  }

  const handleApiBaseChange = (value: string) => {
    setApiBase(value)
    setLiveEvents([])
    setLiveAlerts([])
    setLastFetched(null)
    setErrorMessage(null)
  }

  const handleModeSwitch = (enableDemo: boolean) => {
    setDemoMode(enableDemo)
    setErrorMessage(null)
    if (enableDemo) {
      const targetTenant = tenantId.trim() || 'rural-substation-01'
      setTenantId(targetTenant)
      setDemoState(createDemoSnapshot(targetTenant))
    }
  }

  const handleTriggerAttack = () => {
    const now = Date.now()
    setClockMs(now)
    setDemoState((prev) => {
      const burst = createSimulatedAttackBurst(
        prev.tenantId,
        prev.nextSeqNo,
        prev.wanOnline,
        now,
      )
      return {
        ...prev,
        events: [...burst.events, ...prev.events].slice(0, 30),
        alerts: [...burst.alerts, ...prev.alerts].slice(0, 20),
        incident: burst.incident,
        nextSeqNo: burst.nextSeqNo,
        offlineBufferedCount: prev.wanOnline
          ? prev.offlineBufferedCount
          : prev.offlineBufferedCount + burst.events.length,
      }
    })
  }

  const handleToggleWan = () => {
    const now = Date.now()
    setClockMs(now)
    setDemoState((prev) => {
      const nextOnline = !prev.wanOnline
      if (nextOnline) {
        const reconciledEvent: TelemetryEvent = {
          event_id: `sync-${prev.nextSeqNo}`,
          tenant_id: prev.tenantId,
          site_id: prev.events[0]?.site_id ?? 'edge-site-01',
          asset_id: prev.assets[0]?.asset_id ?? 'edge-01',
          occurred_at: new Date(now).toISOString(),
          severity: 'INFO',
          source: 'forwarder',
          category: 'sync/reconcile',
          protocol: 'HTTPS',
          summary: `WAN restored: reconciled ${prev.offlineBufferedCount} SQLite-buffered events with 0 sequence gaps`,
          seq_no: prev.nextSeqNo,
          sync_state: 'SYNCED',
        }
        return {
          ...prev,
          wanOnline: true,
          offlineBufferedCount: 0,
          nextSeqNo: prev.nextSeqNo + 1,
          events: [
            reconciledEvent,
            ...prev.events.map((ev) => ({ ...ev, sync_state: 'SYNCED' as const })),
          ].slice(0, 30),
        }
      }

      const offlineNotice: TelemetryEvent = {
        event_id: `wan-down-${prev.nextSeqNo}`,
        tenant_id: prev.tenantId,
        site_id: prev.events[0]?.site_id ?? 'edge-site-01',
        asset_id: prev.assets[0]?.asset_id ?? 'edge-01',
        occurred_at: new Date(now).toISOString(),
        severity: 'WARNING',
        source: 'forwarder',
        category: 'sync/wan_offline',
        protocol: 'SQLite WAL',
        summary: 'WAN unreachable — switched to local SQLite store-and-forward mode (detection stays active)',
        seq_no: prev.nextSeqNo,
        sync_state: 'BUFFERED_OFFLINE',
      }
      return {
        ...prev,
        wanOnline: false,
        offlineBufferedCount: prev.offlineBufferedCount + 1,
        nextSeqNo: prev.nextSeqNo + 1,
        events: [offlineNotice, ...prev.events].slice(0, 30),
      }
    })
  }

  const handleCycleGovernor = () => {
    const now = Date.now()
    setClockMs(now)
    setDemoState((prev) => {
      const nextMode = nextGovernorMode(prev.governorMode)
      const govEvent: TelemetryEvent = {
        event_id: `gov-${prev.nextSeqNo}`,
        tenant_id: prev.tenantId,
        site_id: prev.events[0]?.site_id ?? 'edge-site-01',
        asset_id: prev.assets[0]?.asset_id ?? 'edge-01',
        occurred_at: new Date(now).toISOString(),
        severity: nextMode === 'NORMAL' ? 'INFO' : 'WARNING',
        source: 'governor',
        category: 'system/resource_mode',
        protocol: 'Host',
        summary:
          nextMode === 'EMERGENCY'
            ? 'Resource Governor -> EMERGENCY (92% CPU load): low-priority logs throttled, P0/P1 YARA-X detections preserved'
            : nextMode === 'RESOURCE-SAVER'
              ? 'Resource Governor -> RESOURCE-SAVER: batching increased, heavy scans deferred on 2 GB RAM host'
              : 'Resource Governor -> NORMAL: pressure cleared, full passive monitoring resumed',
        seq_no: prev.nextSeqNo,
        sync_state: prev.wanOnline ? 'SYNCED' : 'BUFFERED_OFFLINE',
      }
      return {
        ...prev,
        governorMode: nextMode,
        nextSeqNo: prev.nextSeqNo + 1,
        events: [govEvent, ...prev.events].slice(0, 30),
      }
    })
  }

  const handleApproveIncident = (status: 'APPROVED_ISOLATION' | 'DISMISSED') => {
    const now = Date.now()
    setClockMs(now)
    setDemoState((prev) => {
      const auditEv: TelemetryEvent = {
        event_id: `r3-${prev.nextSeqNo}`,
        tenant_id: prev.tenantId,
        site_id: prev.events[0]?.site_id ?? 'edge-site-01',
        asset_id: prev.assets[0]?.asset_id ?? 'edge-01',
        occurred_at: new Date(now).toISOString(),
        severity: 'INFO',
        source: 'response_policy',
        category: 'response/r3_decision',
        protocol: 'Audit',
        summary:
          status === 'APPROVED_ISOLATION'
            ? `Operator approved R3 containment for ${prev.incident.incident_id} (workstation VLAN isolated; PLC untouched)`
            : `Operator dismissed ${prev.incident.incident_id} after site verification`,
        seq_no: prev.nextSeqNo,
        sync_state: prev.wanOnline ? 'SYNCED' : 'BUFFERED_OFFLINE',
      }
      return {
        ...prev,
        incident: { ...prev.incident, status },
        nextSeqNo: prev.nextSeqNo + 1,
        events: [auditEv, ...prev.events].slice(0, 30),
      }
    })
  }

  const handleResetDemo = () => {
    const now = Date.now()
    setClockMs(now)
    const targetTenant = tenantId.trim() || 'rural-substation-01'
    setDemoState(createDemoSnapshot(targetTenant, now))
  }

  // Real-time wall clock updater (every 1s)
  useEffect(() => {
    const timer = setInterval(() => {
      setClockMs(Date.now())
    }, 1000)
    return () => clearInterval(timer)
  }, [])

  // Demo Mode live telemetry tick (every 4s when liveStream is active)
  useEffect(() => {
    if (!demoMode || !liveStream) {
      return
    }
    const timer = setInterval(() => {
      const now = Date.now()
      setDemoState((prev) => {
        const tickEv = createLiveTelemetryTick(
          prev.tenantId,
          prev.nextSeqNo,
          prev.wanOnline,
          prev.governorMode,
          now,
        )
        return {
          ...prev,
          nextSeqNo: prev.nextSeqNo + 1,
          offlineBufferedCount: prev.wanOnline
            ? prev.offlineBufferedCount
            : prev.offlineBufferedCount + 1,
          events: [tickEv, ...prev.events].slice(0, 30),
        }
      })
    }, 4000)
    return () => clearInterval(timer)
  }, [demoMode, liveStream])

  // Live Backend API polling (when switched to Live API Mode)
  useEffect(() => {
    if (demoMode) {
      return
    }
    const trimmedTenant = tenantId.trim()
    if (!trimmedTenant) {
      return
    }

    const abortController = new AbortController()
    let refreshTimer: ReturnType<typeof setTimeout> | undefined
    const currentGen = ++queryGenRef.current

    const refresh = async () => {
      try {
        await fetchTenantData<LiveEvent, LiveAlert>({
          apiBase,
          tenantId: trimmedTenant,
          generation: currentGen,
          signal: abortController.signal,
          isCurrentGeneration: (gen) => gen === queryGenRef.current,
          onSuccess: ({ events: nextEvents, alerts: nextAlerts }) => {
            setLiveEvents(nextEvents)
            setLiveAlerts(nextAlerts)
            setErrorMessage(null)
            setLastFetched(new Date().toLocaleTimeString())
          },
          onError: (error) => {
            setErrorMessage(error.message)
          },
        })
      } finally {
        if (!abortController.signal.aborted && currentGen === queryGenRef.current) {
          refreshTimer = setTimeout(refresh, 2000)
        }
      }
    }

    void refresh()
    return () => {
      abortController.abort()
      if (refreshTimer !== undefined) clearTimeout(refreshTimer)
    }
  }, [demoMode, tenantId, apiBase])

  const shownEvents: Array<TelemetryEvent | LiveEvent> = demoMode
    ? demoState.events
    : liveEvents
  const shownAlerts: Array<SecurityAlert | LiveAlert> = demoMode
    ? demoState.alerts
    : liveAlerts

  const criticalAlertCount = shownAlerts.filter(
    (a) => a.severity.toUpperCase() === 'CRITICAL' || a.severity.toUpperCase() === 'HIGH',
  ).length

  return (
    <div className="soc-shell">
      <header className="soc-topbar">
        <div className="brand-block">
          <div className="brand-mark">RCF</div>
          <div>
            <h1 className="brand-title">RedCyberFox OT-SOC</h1>
            <div className="brand-subtitle">
              Offline-First • Passive-First • Legacy Rural Hardware Protection
            </div>
          </div>
        </div>

        <div className="topbar-right">
          <div className="mode-pill" role="group" aria-label="Dashboard Data Mode">
            <button
              type="button"
              className={`mode-btn ${demoMode ? 'active' : ''}`}
              onClick={() => handleModeSwitch(true)}
            >
              Demo Simulation
            </button>
            <button
              type="button"
              className={`mode-btn ${!demoMode ? 'active' : ''}`}
              onClick={() => handleModeSwitch(false)}
            >
              Live API
            </button>
          </div>
          <div className="clock-badge" title="Current live wall-clock time">
            {formatFullDateTime(clockMs)}
          </div>
        </div>
      </header>

      <main className="soc-main">
        {demoMode ? (
          <div className="banner demo">
            <div>
              <strong>DEMO SIMULATION MODE (No Backend Required):</strong>{' '}
              Showing realistic OT/edge security telemetry for{' '}
              <strong>{demoState.siteName}</strong>. All timestamps are anchored dynamically to
              your current system clock ({formatClock(demoState.sessionStartedAt)} session start).
            </div>
            <button
              type="button"
              className="action-btn secondary"
              onClick={() => setLiveStream((s) => !s)}
            >
              {liveStream ? 'Pause Live Stream' : 'Resume Live Stream'}
            </button>
          </div>
        ) : (
          <div className="banner demo">
            <div>
              <strong>LIVE BACKEND MODE:</strong> Polling <code>/v1/events</code> and{' '}
              <code>/v1/alerts</code> for tenant <strong>{tenantId}</strong>.
              {lastFetched ? ` Last updated at ${lastFetched}.` : ''}
            </div>
          </div>
        )}

        {demoMode && !demoState.wanOnline && (
          <div className="banner offline">
            <div>
              <strong>WAN DISCONNECTED — EDGE SURVIVAL ACTIVE:</strong> Local YARA-X &amp;
              protocol detection continue uninterrupted.{' '}
              <strong>{demoState.offlineBufferedCount}</strong> events safely persisted in local
              SQLite WAL buffer awaiting reconnect.
            </div>
            <button type="button" className="action-btn success" onClick={handleToggleWan}>
              Reconnect WAN &amp; Reconcile Queue
            </button>
          </div>
        )}

        {displayedError && (
          <div className="banner error">
            <div>
              <strong>Backend Connection Error:</strong> {displayedError}
            </div>
            <button
              type="button"
              className="action-btn secondary"
              onClick={() => handleModeSwitch(true)}
            >
              Switch back to Demo Mode
            </button>
          </div>
        )}

        <section className="control-bar">
          <div className="control-group">
            <span className="control-label">Site / Tenant:</span>
            {DEMO_TENANT_PRESETS.map((preset) => (
              <button
                key={preset.id}
                type="button"
                className={`preset-btn ${tenantId === preset.id ? 'active' : ''}`}
                onClick={() => handleSelectTenant(preset.id)}
              >
                {preset.label}
              </button>
            ))}
            <input
              aria-label="Custom Tenant ID"
              className="text-input"
              type="text"
              value={tenantId}
              onChange={(e) => handleSelectTenant(e.target.value)}
              placeholder="Custom tenant_id"
            />
            {!demoMode && (
              <input
                aria-label="API Base URL"
                className="text-input"
                type="text"
                value={apiBase}
                onChange={(e) => handleApiBaseChange(e.target.value)}
                placeholder="API Base URL (proxy default)"
              />
            )}
          </div>

          {demoMode && (
            <div className="control-group">
              <button type="button" className="action-btn danger" onClick={handleTriggerAttack}>
                Trigger USB → YARA-X → PLC Attack
              </button>
              <button type="button" className="action-btn warning" onClick={handleToggleWan}>
                {demoState.wanOnline ? 'Simulate WAN Outage' : 'Restore WAN & Sync'}
              </button>
              <button type="button" className="action-btn secondary" onClick={handleCycleGovernor}>
                Governor: {demoState.governorMode}
              </button>
              <button type="button" className="action-btn secondary" onClick={handleResetDemo}>
                Reset
              </button>
            </div>
          )}
        </section>

        <section className="kpi-grid">
          <div className="kpi-card">
            <div className="kpi-label">Protected Edge Nodes</div>
            <div className="kpi-value">{demoMode ? demoState.assets.length : '—'}</div>
            <div className="kpi-sub">
              {demoMode
                ? 'Old 2-core / 2 GB RAM HMIs + passive RTU tap'
                : 'Live node summary requires context plane'}
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Telemetry Events</div>
            <div className="kpi-value">{shownEvents.length}</div>
            <div className="kpi-sub">
              {demoMode
                ? `Latest seq_no #${demoState.nextSeqNo - 1} • SQLite WAL buffer: ${demoState.offlineBufferedCount}`
                : `Tenant ${tenantId} live feed`}
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">High / Critical Alerts</div>
            <div className="kpi-value" style={{ color: criticalAlertCount > 0 ? '#b71c1c' : undefined }}>
              {criticalAlertCount}
            </div>
            <div className="kpi-sub">
              Total active alerts: {shownAlerts.length} (YARA-X + OT rules)
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Edge Resource &amp; WAN</div>
            <div className="kpi-value" style={{ fontSize: '20px', paddingTop: '4px' }}>
              {demoMode ? `${demoState.governorMode} / ${demoState.wanOnline ? 'SYNCED' : 'OFFLINE'}` : 'LIVE POLL'}
            </div>
            <div className="kpi-sub">
              {demoMode
                ? 'Agent footprint ~26 MB RAM, <4% CPU steady-state'
                : '2s generation-guarded polling'}
            </div>
          </div>
        </section>

        {demoMode && (
          <section className="two-col">
            <div className="panel panel-alert">
              <div className="panel-header">
                <div>
                  <span className={severityBadgeClass(demoState.incident.severity)}>
                    {demoState.incident.incident_id} • {demoState.incident.severity}
                  </span>
                  <h2 className="panel-title" style={{ marginTop: '6px' }}>
                    {demoState.incident.title}
                  </h2>
                </div>
                <span className="mono" style={{ fontSize: '12px', color: '#6b7280' }}>
                  Detected {formatClock(demoState.incident.detected_at)}
                </span>
              </div>

              <div className="risk-layout">
                <div className="risk-ring">
                  <span className="risk-score-num">{demoState.incident.risk_score}</span>
                  <span className="risk-score-lbl">Risk / 100</span>
                </div>
                <div>
                  {demoState.incident.factors.map((f) => (
                    <div key={f.label} className="factor-row">
                      <div className="factor-meta">
                        <span>{f.label}</span>
                        <strong className="mono">
                          +{f.score}/{f.max}
                        </strong>
                      </div>
                      <div className="bar-track">
                        <div
                          className="bar-fill"
                          style={{ width: `${Math.round((f.score / f.max) * 100)}%` }}
                        />
                      </div>
                    </div>
                  ))}
                </div>
              </div>

              <p style={{ margin: 0, fontSize: '13px', color: '#374151' }}>
                {demoState.incident.summary}
              </p>

              <div
                className={`r3-box ${
                  demoState.incident.status === 'APPROVED_ISOLATION' ? 'approved' : ''
                }`}
              >
                <div style={{ fontSize: '12.5px', fontWeight: 600 }}>
                  {demoState.incident.recommended_action}
                </div>
                <div className="control-group" style={{ justifyContent: 'space-between' }}>
                  <span className="mono" style={{ fontSize: '11px', color: '#4b5563' }}>
                    Evidence IDs linked: {demoState.incident.evidence_ids.length} | Status:{' '}
                    <strong>{demoState.incident.status}</strong>
                  </span>
                  {demoState.incident.status === 'PENDING_APPROVAL' && (
                    <div className="control-group">
                      <button
                        type="button"
                        className="action-btn danger"
                        onClick={() => handleApproveIncident('APPROVED_ISOLATION')}
                      >
                        Approve R3 HMI Isolation
                      </button>
                      <button
                        type="button"
                        className="action-btn secondary"
                        onClick={() => handleApproveIncident('DISMISSED')}
                      >
                        Dismiss (Maintenance Verified)
                      </button>
                    </div>
                  )}
                </div>
              </div>
            </div>

            <div className="panel">
              <div className="panel-header">
                <h2 className="panel-title">Rural Edge Assets &amp; Visibility Honesty</h2>
                <span className="badge badge-ok">Passive-First Safe</span>
              </div>

              <div className="asset-list">
                {demoState.assets.map((asset) => (
                  <div key={asset.asset_id} className="asset-row">
                    <div>
                      <div className="asset-name">
                        {asset.hostname}{' '}
                        <span className="badge badge-info">{asset.purdue_level}</span>
                      </div>
                      <div className="asset-meta">
                        {asset.role} • {asset.hardware} ({asset.os})
                      </div>
                    </div>
                    <div style={{ textAlign: 'right' }}>
                      <span
                        className={
                          demoState.wanOnline || asset.ram_mb === 0 ? 'badge badge-ok' : 'badge badge-warning'
                        }
                      >
                        {asset.ram_mb === 0
                          ? 'PASSIVE TAP'
                          : demoState.wanOnline
                            ? `${asset.ram_mb} MB / ${asset.cpu_pct}% CPU`
                            : 'WAL BUFFERING'}
                      </span>
                    </div>
                  </div>
                ))}
              </div>

              <div
                style={{
                  background: '#fffbeb',
                  border: '1px solid #fde68a',
                  borderRadius: '8px',
                  padding: '10px 12px',
                }}
              >
                <div
                  style={{
                    fontSize: '11.5px',
                    fontWeight: 700,
                    color: '#92400e',
                    textTransform: 'uppercase',
                    marginBottom: '4px',
                  }}
                >
                  Explicit Visibility Blind Spots (Architecture Rule #12)
                </div>
                <ul className="blindspot-list">
                  {demoState.blindSpots.map((b) => (
                    <li key={b}>{b}</li>
                  ))}
                </ul>
              </div>
            </div>
          </section>
        )}

        <section className="two-col">
          <div className="panel">
            <div className="panel-header">
              <h2 className="panel-title">Recent Telemetry Stream ({shownEvents.length})</h2>
              <span style={{ fontSize: '12px', color: '#6b7280' }}>
                {demoMode ? 'Live clock-synced feed' : 'GET /v1/events'}
              </span>
            </div>
            <div className="table-wrap">
              <table className="soc-table">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Source / Category</th>
                    <th>Summary</th>
                    <th>Severity</th>
                  </tr>
                </thead>
                <tbody>
                  {shownEvents.length === 0 ? (
                    <tr>
                      <td colSpan={4} style={{ color: '#6b7280', textAlign: 'center', padding: '18px' }}>
                        No events loaded.
                      </td>
                    </tr>
                  ) : (
                    shownEvents.map((ev) => {
                      const summaryText = 'summary' in ev ? ev.summary : `${ev.site_id} • ${ev.category}`
                      const syncState = 'sync_state' in ev ? ev.sync_state : 'SYNCED'
                      return (
                        <tr key={ev.event_id}>
                          <td className="mono" style={{ whiteSpace: 'nowrap' }}>
                            {formatClock(ev.occurred_at)}
                            {syncState === 'BUFFERED_OFFLINE' && (
                              <div style={{ fontSize: '10px', color: '#b45309' }}>WAL_PENDING</div>
                            )}
                          </td>
                          <td>
                            <strong>{ev.source}</strong>
                            <div className="mono" style={{ fontSize: '11px', color: '#6b7280' }}>
                              {ev.category}
                            </div>
                          </td>
                          <td>{summaryText}</td>
                          <td>
                            <span className={severityBadgeClass(ev.severity)}>
                              {ev.severity as Severity}
                            </span>
                          </td>
                        </tr>
                      )
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <div className="panel panel-alert">
            <div className="panel-header">
              <h2 className="panel-title" style={{ color: '#991b1b' }}>
                Active Security Alerts ({shownAlerts.length})
              </h2>
              <span style={{ fontSize: '12px', color: '#6b7280' }}>
                {demoMode ? 'Deterministic YARA-X + OT Rules' : 'GET /v1/alerts'}
              </span>
            </div>
            <div className="table-wrap">
              <table className="soc-table">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Rule / ATT&amp;CK</th>
                    <th>Description</th>
                    <th>Severity</th>
                  </tr>
                </thead>
                <tbody>
                  {shownAlerts.length === 0 ? (
                    <tr>
                      <td colSpan={4} style={{ color: '#6b7280', textAlign: 'center', padding: '18px' }}>
                        No active alerts.
                      </td>
                    </tr>
                  ) : (
                    shownAlerts.map((al) => {
                      const ruleId = 'rule_id' in al ? al.rule_id : al.tenant_id
                      const mitre = 'mitre_ics' in al ? al.mitre_ics : undefined
                      return (
                        <tr key={al.alert_id}>
                          <td className="mono" style={{ whiteSpace: 'nowrap' }}>
                            {formatClock(al.created_at)}
                          </td>
                          <td>
                            <strong className="mono" style={{ fontSize: '11px' }}>
                              {ruleId}
                            </strong>
                            {mitre && (
                              <div style={{ fontSize: '11px', color: '#6b7280' }}>{mitre}</div>
                            )}
                          </td>
                          <td>{al.description}</td>
                          <td>
                            <span className={severityBadgeClass(al.severity)}>{al.severity}</span>
                          </td>
                        </tr>
                      )
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </section>
      </main>
    </div>
  )
}

export default App
