export type Severity = 'INFO' | 'WARNING' | 'HIGH' | 'CRITICAL'
export type GovernorMode = 'NORMAL' | 'RESOURCE-SAVER' | 'EMERGENCY'
export type ApprovalStatus = 'PENDING_APPROVAL' | 'APPROVED_ISOLATION' | 'DISMISSED'

export interface TelemetryEvent {
  event_id: string
  tenant_id: string
  site_id: string
  asset_id: string
  occurred_at: string
  severity: Severity
  source: string
  category: string
  protocol?: string
  summary: string
  seq_no: number
  sync_state: 'SYNCED' | 'BUFFERED_OFFLINE'
}

export interface SecurityAlert {
  alert_id: string
  event_id: string
  tenant_id: string
  severity: Severity
  rule_id: string
  mitre_ics?: string
  description: string
  created_at: string
}

export interface SiteAsset {
  asset_id: string
  hostname: string
  role: string
  purdue_level: string
  hardware: string
  os: string
  cpu_pct: number
  ram_mb: number
  ram_total_mb: number
  status: 'ONLINE' | 'DEGRADED' | 'BUFFERED'
}

export interface RiskFactor {
  label: string
  score: number
  max: number
}

export interface CorrelatedIncident {
  incident_id: string
  title: string
  site_name: string
  risk_score: number
  severity: Severity
  status: ApprovalStatus
  detected_at: string
  summary: string
  recommended_action: string
  factors: RiskFactor[]
  evidence_ids: string[]
}

export interface DemoTenantPreset {
  id: string
  label: string
  siteId: string
  siteName: string
  sector: string
  hardwareNote: string
}

export interface DemoSnapshot {
  tenantId: string
  siteName: string
  sector: string
  events: TelemetryEvent[]
  alerts: SecurityAlert[]
  assets: SiteAsset[]
  blindSpots: string[]
  incident: CorrelatedIncident
  governorMode: GovernorMode
  wanOnline: boolean
  offlineBufferedCount: number
  nextSeqNo: number
  sessionStartedAt: string
}

export const DEMO_TENANT_PRESETS: DemoTenantPreset[] = [
  {
    id: 'rural-substation-01',
    label: 'Rural Substation 33/11 kV',
    siteId: 'sub-north-feeder-01',
    siteName: 'North District 33/11 kV Substation',
    sector: 'Power Distribution',
    hardwareNote: 'Legacy Win7/Linux HMIs (2 vCPU, 2 GB RAM, slow disk)',
  },
  {
    id: 'water-plant-west',
    label: 'Municipal Water Plant',
    siteId: 'wtp-block-b',
    siteName: 'Block-B Filtration & Pumping Station',
    sector: 'Water Utility',
    hardwareNote: 'Aging SCADA terminal + fanless x86 edge gateway',
  },
  {
    id: 'test-tenant',
    label: 'OT Lab & Rural Testbench',
    siteId: 'lab-ot-bench-01',
    siteName: 'RedCyberFox Hardware Qualification Bench',
    sector: 'OT Validation Lab',
    hardwareNote: 'Constrained 2-core / 2 GB RAM test profile',
  },
]

function isoOffset(baseMs: number, deltaSeconds: number): string {
  return new Date(baseMs + deltaSeconds * 1000).toISOString()
}

function shortHash(seed: number): string {
  const hex = Math.abs(Math.floor(seed * 2654435761) >>> 0)
    .toString(16)
    .padStart(8, '0')
  return hex
}

function makeEventId(prefix: string, seqNo: number, nowMs: number): string {
  return `${prefix}-${seqNo}-${shortHash(nowMs + seqNo)}`
}

export function getPresetForTenant(tenantId: string): DemoTenantPreset {
  const found = DEMO_TENANT_PRESETS.find((p) => p.id === tenantId)
  if (found) return found
  return {
    id: tenantId,
    label: tenantId,
    siteId: `${tenantId}-site-01`,
    siteName: `${tenantId} Field Site`,
    sector: 'Industrial OT Site',
    hardwareNote: '2 vCPU / 2–4 GB RAM Legacy Workstation + Edge Sensor',
  }
}

export function createDemoSnapshot(tenantId: string, nowMs: number = Date.now()): DemoSnapshot {
  const preset = getPresetForTenant(tenantId)

  if (tenantId === 'water-plant-west') {
    const ev1 = makeEventId('wtp', 142, nowMs)
    const ev2 = makeEventId('wtp', 143, nowMs)
    const ev3 = makeEventId('wtp', 144, nowMs)
    const ev4 = makeEventId('wtp', 145, nowMs)
    const ev5 = makeEventId('wtp', 146, nowMs)
    const ev6 = makeEventId('wtp', 147, nowMs)

    return {
      tenantId,
      siteName: preset.siteName,
      sector: preset.sector,
      governorMode: 'NORMAL',
      wanOnline: true,
      offlineBufferedCount: 0,
      nextSeqNo: 148,
      sessionStartedAt: new Date(nowMs).toISOString(),
      assets: [
        {
          asset_id: 'hmi-wtp-01',
          hostname: 'WTP-SCADA-01',
          role: 'Main Dosing HMI',
          purdue_level: 'L2 Control HMI',
          hardware: 'Core 2 Duo / 2 GB RAM / 80 GB HDD',
          os: 'Windows 7 Embedded',
          cpu_pct: 3.1,
          ram_mb: 34,
          ram_total_mb: 2048,
          status: 'ONLINE',
        },
        {
          asset_id: 'gw-wtp-edge',
          hostname: 'EDGE-TAP-WTP',
          role: 'Passive OT Sensor (Zeek/Suricata)',
          purdue_level: 'L2-L1 SPAN Tap',
          hardware: 'Celeron J4125 / 4 GB RAM / eMMC',
          os: 'Debian 12 Linux',
          cpu_pct: 4.4,
          ram_mb: 72,
          ram_total_mb: 4096,
          status: 'ONLINE',
        },
        {
          asset_id: 'plc-dosing-03',
          hostname: 'PLC-CHLORINE-03',
          role: 'Chemical Dosing PLC',
          purdue_level: 'L1 Basic Control',
          hardware: 'Modbus/TCP Controller (Passive)',
          os: 'Proprietary RTOS',
          cpu_pct: 0,
          ram_mb: 0,
          ram_total_mb: 0,
          status: 'ONLINE',
        },
      ],
      blindSpots: [
        'RS-485 serial loop to Filter Valves 4–7 has no Ethernet TAP (requires serial gateway tap)',
        'PLC firmware integrity not observable directly (passive network observation only)',
      ],
      events: [
        {
          event_id: ev6,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'gw-wtp-edge',
          occurred_at: isoOffset(nowMs, -14),
          severity: 'CRITICAL',
          source: 'ot_sensor',
          category: 'ot/protocol_anomaly',
          protocol: 'Modbus/TCP',
          summary: 'Unexpected FC 06 Write Single Register to Chlorine Dosing setpoint (10.22.4.8 -> PLC-CHLORINE-03)',
          seq_no: 147,
          sync_state: 'SYNCED',
        },
        {
          event_id: ev5,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'hmi-wtp-01',
          occurred_at: isoOffset(nowMs, -48),
          severity: 'HIGH',
          source: 'network_collector',
          category: 'network/new_peer',
          protocol: 'TCP/502',
          summary: 'First-seen Modbus master session initiated from transient maintenance laptop 10.22.4.8',
          seq_no: 146,
          sync_state: 'SYNCED',
        },
        {
          event_id: ev4,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'hmi-wtp-01',
          occurred_at: isoOffset(nowMs, -125),
          severity: 'WARNING',
          source: 'usb_collector',
          category: 'hardware/usb_attach',
          protocol: 'USB',
          summary: 'Removable USB mass storage attached on WTP-SCADA-01 (VID:0781 PID:5567)',
          seq_no: 145,
          sync_state: 'SYNCED',
        },
        {
          event_id: ev3,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'gw-wtp-edge',
          occurred_at: isoOffset(nowMs, -240),
          severity: 'INFO',
          source: 'ot_sensor',
          category: 'ot/modbus_read',
          protocol: 'Modbus/TCP',
          summary: 'Baseline cyclic FC 03 Read Holding Registers from WTP-SCADA-01 -> PLC-CHLORINE-03',
          seq_no: 144,
          sync_state: 'SYNCED',
        },
        {
          event_id: ev2,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'hmi-wtp-01',
          occurred_at: isoOffset(nowMs, -410),
          severity: 'INFO',
          source: 'process_collector',
          category: 'process/heartbeat',
          protocol: 'Host',
          summary: 'Edge SQLite WAL checkpoint & sequence reconciliation clean (0 pending)',
          seq_no: 143,
          sync_state: 'SYNCED',
        },
        {
          event_id: ev1,
          tenant_id: tenantId,
          site_id: preset.siteId,
          asset_id: 'hmi-wtp-01',
          occurred_at: isoOffset(nowMs, -610),
          severity: 'INFO',
          source: 'inventory_collector',
          category: 'asset/snapshot',
          protocol: 'Host',
          summary: 'Periodic host inventory verified — Resource Governor state: NORMAL (RSS 34 MB)',
          seq_no: 142,
          sync_state: 'SYNCED',
        },
      ],
      alerts: [
        {
          alert_id: `al-${shortHash(nowMs + 1)}`,
          event_id: ev6,
          tenant_id: tenantId,
          severity: 'CRITICAL',
          rule_id: 'OT-MODBUS-WRITE-UNSANCTIONED-01',
          mitre_ics: 'T0855 (Unauthorized Command Message)',
          description: 'Unauthorized Modbus/TCP register write to Chlorine Dosing PLC from unapproved peer 10.22.4.8 outside maintenance window',
          created_at: isoOffset(nowMs, -12),
        },
        {
          alert_id: `al-${shortHash(nowMs + 2)}`,
          event_id: ev4,
          tenant_id: tenantId,
          severity: 'WARNING',
          rule_id: 'HOST-USB-HMI-POLICY-02',
          mitre_ics: 'T0847 (Replication Through Removable Media)',
          description: 'USB removable storage connected directly to operational dosing HMI (WTP-SCADA-01)',
          created_at: isoOffset(nowMs, -46),
        },
      ],
      incident: {
        incident_id: `INC-${shortHash(nowMs + 99).slice(0, 6).toUpperCase()}`,
        title: 'Unsanctioned Modbus Setpoint Write on Chemical Dosing PLC',
        site_name: preset.siteName,
        risk_score: 88,
        severity: 'CRITICAL',
        status: 'PENDING_APPROVAL',
        detected_at: isoOffset(nowMs, -12),
        summary:
          'USB insertion on dosing HMI followed by a first-seen Modbus master writing holding registers directly to PLC-CHLORINE-03.',
        recommended_action:
          'R3 Human-Approved Containment: Verify field technician work order before isolating switch port on 10.22.4.8 (PLC remains untouched).',
        factors: [
          { label: 'Safety Zone Criticality (Dosing L1)', score: 26, max: 30 },
          { label: 'Unsanctioned Protocol Write (FC 06)', score: 24, max: 25 },
          { label: 'Novel Peer + Conduit Bypass', score: 22, max: 25 },
          { label: 'Temporal USB + Network Chain', score: 16, max: 20 },
        ],
        evidence_ids: [ev4, ev5, ev6],
      },
    }
  }

  // Default: rural-substation-01 or test-tenant
  const isLab = tenantId === 'test-tenant'
  const ev1 = makeEventId('sub', 401, nowMs)
  const ev2 = makeEventId('sub', 402, nowMs)
  const ev3 = makeEventId('sub', 403, nowMs)
  const ev4 = makeEventId('sub', 404, nowMs)
  const ev5 = makeEventId('sub', 405, nowMs)
  const ev6 = makeEventId('sub', 406, nowMs)
  const ev7 = makeEventId('sub', 407, nowMs)

  return {
    tenantId,
    siteName: preset.siteName,
    sector: preset.sector,
    governorMode: 'NORMAL',
    wanOnline: true,
    offlineBufferedCount: 0,
    nextSeqNo: 408,
    sessionStartedAt: new Date(nowMs).toISOString(),
    assets: [
      {
        asset_id: 'hmi-sub-02',
        hostname: isLab ? 'BENCH-HMI-OLDPC' : 'SUB01-HMI-02',
        role: 'Substation Operator HMI',
        purdue_level: 'L2 Supervisory HMI',
        hardware: 'Intel Core 2 Duo / 2 GB RAM / 64 GB eMMC',
        os: 'Windows 10 / 7 Legacy',
        cpu_pct: 2.4,
        ram_mb: 26,
        ram_total_mb: 2048,
        status: 'ONLINE',
      },
      {
        asset_id: 'eng-ws-04',
        hostname: 'ENG-RELAY-WS04',
        role: 'Protection Relay Engineering PC',
        purdue_level: 'L3 Site Engineering',
        hardware: 'Pentium Dual-Core / 4 GB RAM / HDD',
        os: 'Linux Ubuntu LTS',
        cpu_pct: 3.8,
        ram_mb: 41,
        ram_total_mb: 4096,
        status: 'ONLINE',
      },
      {
        asset_id: 'plc-feeder-01',
        hostname: 'RTU-FEEDER-BAY01',
        role: 'Feeder Breaker RTU / PLC',
        purdue_level: 'L1 Control (Passive)',
        hardware: 'IEC 60870-5-104 & Modbus/TCP',
        os: 'Embedded RTU',
        cpu_pct: 0,
        ram_mb: 0,
        ram_total_mb: 0,
        status: 'ONLINE',
      },
    ],
    blindSpots: [
      'Legacy DNP3/IEC-101 over RS-485 serial link to Bay-03 Transformer is out of Ethernet TAP range',
      'Cold-standby backup laptop powered off (last inventory check 18h ago)',
    ],
    events: [
      {
        event_id: ev7,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'hmi-sub-02',
        occurred_at: isoOffset(nowMs, -9),
        severity: 'CRITICAL',
        source: 'local_detection',
        category: 'detection/finding',
        protocol: 'YARA-X',
        summary: 'YARA-X rule YARA-OT-MALWARE-001 matched staged binary on removable media (C:\\SCADA_TMP\\loader.exe)',
        seq_no: 407,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev6,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'eng-ws-04',
        occurred_at: isoOffset(nowMs, -27),
        severity: 'HIGH',
        source: 'ot_sensor',
        category: 'ot/conduit_violation',
        protocol: 'Modbus/TCP',
        summary: 'L3->L1 unsanctioned Modbus FC 16 Write Multiple Registers burst to RTU-FEEDER-BAY01',
        seq_no: 406,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev5,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'hmi-sub-02',
        occurred_at: isoOffset(nowMs, -65),
        severity: 'WARNING',
        source: 'filesystem_collector',
        category: 'file/create',
        protocol: 'NTFS',
        summary: 'Unsigned executable created in SCADA staging directory on old HMI workstation',
        seq_no: 405,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev4,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'hmi-sub-02',
        occurred_at: isoOffset(nowMs, -95),
        severity: 'WARNING',
        source: 'usb_collector',
        category: 'hardware/usb_attach',
        protocol: 'USB',
        summary: 'USB drive mounted on SUB01-HMI-02 outside scheduled substation maintenance window',
        seq_no: 404,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev3,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'eng-ws-04',
        occurred_at: isoOffset(nowMs, -180),
        severity: 'INFO',
        source: 'process_collector',
        category: 'process/start',
        protocol: 'POSIX',
        summary: 'Authorized SCADA telemetry poller active (CPU 2.4%, RSS 26 MB — within low-spec budget)',
        seq_no: 403,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev2,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'hmi-sub-02',
        occurred_at: isoOffset(nowMs, -320),
        severity: 'INFO',
        source: 'network_collector',
        category: 'network/connection_snapshot',
        protocol: 'HTTPS',
        summary: 'Outbound store-and-forward sync verified against Central SOC (SQLite WAL backlog: 0)',
        seq_no: 402,
        sync_state: 'SYNCED',
      },
      {
        event_id: ev1,
        tenant_id: tenantId,
        site_id: preset.siteId,
        asset_id: 'hmi-sub-02',
        occurred_at: isoOffset(nowMs, -540),
        severity: 'INFO',
        source: 'inventory_collector',
        category: 'asset/snapshot',
        protocol: 'Host',
        summary: 'Edge baseline verified on 2-core / 2 GB RAM hardware profile — passive mode healthy',
        seq_no: 401,
        sync_state: 'SYNCED',
      },
    ],
    alerts: [
      {
        alert_id: `al-${shortHash(nowMs + 11)}`,
        event_id: ev7,
        tenant_id: tenantId,
        severity: 'CRITICAL',
        rule_id: 'YARA-OT-MALWARE-001',
        mitre_ics: 'T0847 / T0855',
        description: 'YARA-X local detection matched suspicious loader on HMI paired with anomalous Modbus write burst to Feeder RTU',
        created_at: isoOffset(nowMs, -8),
      },
      {
        alert_id: `al-${shortHash(nowMs + 12)}`,
        event_id: ev6,
        tenant_id: tenantId,
        severity: 'HIGH',
        rule_id: 'CONDUIT-L3-L1-BYPASS',
        mitre_ics: 'T0886 (Remote Services)',
        description: 'Unexpected engineering-to-RTU write burst outside approved maintenance schedule',
        created_at: isoOffset(nowMs, -25),
      },
      {
        alert_id: `al-${shortHash(nowMs + 13)}`,
        event_id: ev4,
        tenant_id: tenantId,
        severity: 'WARNING',
        rule_id: 'USB-UNAPPROVED-MEDIA',
        mitre_ics: 'T0847 (Removable Media)',
        description: 'Unapproved USB flash drive attached to rural substation operator HMI',
        created_at: isoOffset(nowMs, -92),
      },
    ],
    incident: {
      incident_id: `INC-${shortHash(nowMs + 77).slice(0, 6).toUpperCase()}`,
      title: 'USB Payload Drop + Unauthorized Feeder RTU Write Burst',
      site_name: preset.siteName,
      risk_score: 92,
      severity: 'CRITICAL',
      status: 'PENDING_APPROVAL',
      detected_at: isoOffset(nowMs, -8),
      summary:
        'Cross-source correlation linked an unscheduled USB insertion and YARA-X malware detection on the operator HMI with an immediate Modbus write burst toward Feeder Bay-01 RTU.',
      recommended_action:
        'R3 Safety-Gated Action: Isolate HMI workstation uplink from L1 control VLAN after operator confirmation. RTU breaker logic untouched (passive-first).',
      factors: [
        { label: 'YARA-X Deterministic Match', score: 28, max: 30 },
        { label: 'L1 Feeder RTU Safety Impact', score: 25, max: 25 },
        { label: 'Zone / Conduit Policy Violation', score: 22, max: 25 },
        { label: 'Temporal USB -> OT Chain (<60s)', score: 17, max: 20 },
      ],
      evidence_ids: [ev4, ev5, ev6, ev7],
    },
  }
}

export function createLiveTelemetryTick(
  tenantId: string,
  seqNo: number,
  wanOnline: boolean,
  governorMode: GovernorMode,
  nowMs: number = Date.now(),
): TelemetryEvent {
  const preset = getPresetForTenant(tenantId)
  const samples: Array<{
    source: string
    category: string
    protocol: string
    severity: Severity
    summary: string
    assetId: string
  }> = [
    {
      source: 'ot_sensor',
      category: 'ot/modbus_poll',
      protocol: 'Modbus/TCP',
      severity: 'INFO',
      summary: 'Passive SPAN observed normal cyclic register read (FC 03, 0 errors)',
      assetId: 'gw-edge-01',
    },
    {
      source: 'process_collector',
      category: 'process/monitor',
      protocol: 'Host',
      severity: 'INFO',
      summary: `Heartbeat: Edge agent RSS 25.8 MB, CPU 2.1% (${governorMode} mode)`,
      assetId: 'hmi-legacy-01',
    },
    {
      source: 'filesystem_collector',
      category: 'file/integrity',
      protocol: 'NTFS/ext4',
      severity: 'INFO',
      summary: 'SCADA project & PLC ladder config directory checksum verified unchanged',
      assetId: 'hmi-legacy-01',
    },
    {
      source: 'network_collector',
      category: 'network/conduit_check',
      protocol: 'TCP',
      severity: 'INFO',
      summary: 'Active L2->L1 connections match approved site conduit allowlist',
      assetId: 'eng-ws-04',
    },
  ]

  const pick = samples[seqNo % samples.length]
  return {
    event_id: makeEventId('live', seqNo, nowMs),
    tenant_id: tenantId,
    site_id: preset.siteId,
    asset_id: pick.assetId,
    occurred_at: new Date(nowMs).toISOString(),
    severity: pick.severity,
    source: pick.source,
    category: pick.category,
    protocol: pick.protocol,
    summary: wanOnline
      ? pick.summary
      : `[OFFLINE SQLITE WAL] ${pick.summary} — queued locally for zero-loss sync`,
    seq_no: seqNo,
    sync_state: wanOnline ? 'SYNCED' : 'BUFFERED_OFFLINE',
  }
}

export interface AttackSimulationResult {
  events: TelemetryEvent[]
  alerts: SecurityAlert[]
  incident: CorrelatedIncident
  nextSeqNo: number
}

export function createSimulatedAttackBurst(
  tenantId: string,
  startSeqNo: number,
  wanOnline: boolean,
  nowMs: number = Date.now(),
): AttackSimulationResult {
  const preset = getPresetForTenant(tenantId)
  const syncState: 'SYNCED' | 'BUFFERED_OFFLINE' = wanOnline ? 'SYNCED' : 'BUFFERED_OFFLINE'

  const evUsbId = makeEventId('atk', startSeqNo, nowMs)
  const evFileId = makeEventId('atk', startSeqNo + 1, nowMs)
  const evYaraId = makeEventId('atk', startSeqNo + 2, nowMs)
  const evModbusId = makeEventId('atk', startSeqNo + 3, nowMs)

  const newEvents: TelemetryEvent[] = [
    {
      event_id: evModbusId,
      tenant_id: tenantId,
      site_id: preset.siteId,
      asset_id: 'plc-target-01',
      occurred_at: new Date(nowMs).toISOString(),
      severity: 'CRITICAL',
      source: 'ot_sensor',
      category: 'ot/modbus_write_burst',
      protocol: 'Modbus/TCP',
      summary: 'Live Attack Sim: Unauthorized Modbus FC 16 write burst detected on passive SPAN tap toward protection RTU',
      seq_no: startSeqNo + 3,
      sync_state: syncState,
    },
    {
      event_id: evYaraId,
      tenant_id: tenantId,
      site_id: preset.siteId,
      asset_id: 'hmi-sub-02',
      occurred_at: isoOffset(nowMs, -1),
      severity: 'CRITICAL',
      source: 'local_detection',
      category: 'detection/finding',
      protocol: 'YARA-X',
      summary: 'Live Attack Sim: YARA-X local engine matched OT dropper signature (rule YARA-OT-MALWARE-001, 0.9 ms scan)',
      seq_no: startSeqNo + 2,
      sync_state: syncState,
    },
    {
      event_id: evFileId,
      tenant_id: tenantId,
      site_id: preset.siteId,
      asset_id: 'hmi-sub-02',
      occurred_at: isoOffset(nowMs, -2),
      severity: 'HIGH',
      source: 'filesystem_collector',
      category: 'file/create',
      protocol: 'Host',
      summary: 'Live Attack Sim: Suspicious payload staged from removable USB onto legacy HMI disk',
      seq_no: startSeqNo + 1,
      sync_state: syncState,
    },
    {
      event_id: evUsbId,
      tenant_id: tenantId,
      site_id: preset.siteId,
      asset_id: 'hmi-sub-02',
      occurred_at: isoOffset(nowMs, -3),
      severity: 'WARNING',
      source: 'usb_collector',
      category: 'hardware/usb_attach',
      protocol: 'USB',
      summary: 'Live Attack Sim: Unknown USB mass storage inserted on old operator terminal',
      seq_no: startSeqNo,
      sync_state: syncState,
    },
  ]

  const newAlerts: SecurityAlert[] = [
    {
      alert_id: `al-sim-${shortHash(nowMs + 3)}`,
      event_id: evModbusId,
      tenant_id: tenantId,
      severity: 'CRITICAL',
      rule_id: 'CORR-USB-YARAX-MODBUS-01',
      mitre_ics: 'T0847 -> T0855',
      description: wanOnline
        ? 'LIVE SIMULATION: Full USB -> YARA-X -> Modbus Write Burst kill-chain correlated at exact current timestamp'
        : 'OFFLINE DETECTION: Detected locally while WAN is down and preserved in SQLite WAL for central sync',
      created_at: new Date(nowMs).toISOString(),
    },
  ]

  const incident: CorrelatedIncident = {
    incident_id: `INC-${shortHash(nowMs + 505).slice(0, 6).toUpperCase()}`,
    title: 'LIVE DEMO: USB Malware Execution -> Modbus RTU Write Burst',
    site_name: preset.siteName,
    risk_score: 96,
    severity: 'CRITICAL',
    status: 'PENDING_APPROVAL',
    detected_at: new Date(nowMs).toISOString(),
    summary:
      'Triggered end-to-end attack chain: physical USB insertion on old HMI workstation, YARA-X binary match in <1ms, and anomalous Modbus FC 16 write attempts toward control RTU.',
    recommended_action:
      'R3 Human Approval Required: Isolate compromised HMI network interface. Passive OT sensor and PLC operation remain uninterrupted.',
    factors: [
      { label: 'YARA-X Local Match (Deterministic)', score: 29, max: 30 },
      { label: 'Critical OT RTU Target (L1)', score: 25, max: 25 },
      { label: 'Unauthorized Modbus Write Burst', score: 24, max: 25 },
      { label: '4-Step Correlated Temporal Chain', score: 18, max: 20 },
    ],
    evidence_ids: [evUsbId, evFileId, evYaraId, evModbusId],
  }

  return {
    events: newEvents,
    alerts: newAlerts,
    incident,
    nextSeqNo: startSeqNo + 4,
  }
}
