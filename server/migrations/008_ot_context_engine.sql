-- Phase 7 P7.1: OT Context Engine Schema (tenant-scoped, provenance-preserving)

CREATE TABLE IF NOT EXISTS ot_context_versions (
    context_version TEXT PRIMARY KEY CHECK (context_version != ''),
    resolver_version TEXT NOT NULL CHECK (resolver_version != ''),
    description TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ot_assets (
    asset_id TEXT NOT NULL CHECK (asset_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    display_name TEXT NOT NULL DEFAULT '',
    asset_type TEXT NOT NULL DEFAULT 'UNKNOWN' CHECK (asset_type IN (
        'PLC', 'RTU', 'HMI', 'SCADA_SERVER', 'EWS',
        'INDUSTRIAL_GATEWAY', 'HISTORIAN', 'NETWORK_INFRA', 'UNKNOWN'
    )),
    confidence TEXT NOT NULL DEFAULT 'LOW' CHECK (confidence IN ('LOW', 'MEDIUM', 'HIGH')),
    lifecycle_status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (lifecycle_status IN ('ACTIVE', 'STALE', 'RETIRED')),
    first_observed_at TIMESTAMPTZ NOT NULL,
    last_observed_at TIMESTAMPTZ NOT NULL,
    context_version TEXT NOT NULL REFERENCES ot_context_versions(context_version),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, asset_id)
);

CREATE TABLE IF NOT EXISTS ot_asset_observations (
    observation_id TEXT NOT NULL CHECK (observation_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    asset_id TEXT,
    source_event_id UUID NOT NULL,
    source_sensor TEXT NOT NULL DEFAULT '',
    source_engine TEXT NOT NULL DEFAULT '',
    observation_type TEXT NOT NULL DEFAULT 'network_endpoint',
    ip_address TEXT NOT NULL DEFAULT '',
    mac_address TEXT NOT NULL DEFAULT '',
    protocol TEXT NOT NULL DEFAULT '',
    observed_at TIMESTAMPTZ NOT NULL,
    confidence TEXT NOT NULL DEFAULT 'LOW' CHECK (confidence IN ('LOW', 'MEDIUM', 'HIGH')),
    resolver_version TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, observation_id),
    FOREIGN KEY (tenant_id, asset_id) REFERENCES ot_assets(tenant_id, asset_id) ON DELETE SET NULL,
    FOREIGN KEY (tenant_id, source_event_id) REFERENCES events(tenant_id, event_id) ON DELETE CASCADE,
    UNIQUE (tenant_id, source_event_id, ip_address)
);

CREATE TABLE IF NOT EXISTS ot_zones (
    zone_id TEXT NOT NULL CHECK (zone_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    name TEXT NOT NULL CHECK (name != ''),
    purpose TEXT NOT NULL DEFAULT '',
    security_level TEXT NOT NULL DEFAULT 'SL-1',
    owner TEXT NOT NULL DEFAULT '',
    config_source TEXT NOT NULL DEFAULT 'ADMIN' CHECK (config_source IN ('ADMIN', 'SUGGESTED')),
    version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, zone_id)
);

CREATE TABLE IF NOT EXISTS ot_zone_assignments (
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    asset_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    assignment_source TEXT NOT NULL CHECK (assignment_source IN ('ADMIN', 'PASSIVE_INFERRED')),
    assignment_status TEXT NOT NULL DEFAULT 'SUGGESTED' CHECK (assignment_status IN ('ACTIVE', 'SUGGESTED', 'REVOKED')),
    effective_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    evidence_ref TEXT NOT NULL DEFAULT '',
    context_version TEXT NOT NULL REFERENCES ot_context_versions(context_version),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, asset_id, zone_id),
    FOREIGN KEY (tenant_id, asset_id) REFERENCES ot_assets(tenant_id, asset_id) ON DELETE CASCADE,
    FOREIGN KEY (tenant_id, zone_id) REFERENCES ot_zones(tenant_id, zone_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ot_conduits (
    conduit_id TEXT NOT NULL CHECK (conduit_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    src_zone_id TEXT NOT NULL,
    dst_zone_id TEXT NOT NULL,
    directionality TEXT NOT NULL DEFAULT 'UNIDIRECTIONAL' CHECK (directionality IN ('UNIDIRECTIONAL', 'BIDIRECTIONAL')),
    protocol TEXT NOT NULL DEFAULT '',
    dst_port INTEGER,
    authorization_status TEXT NOT NULL DEFAULT 'OBSERVED_UNAPPROVED' CHECK (authorization_status IN (
        'OBSERVED_UNAPPROVED', 'SUGGESTED', 'APPROVED', 'REJECTED'
    )),
    config_source TEXT NOT NULL DEFAULT 'PASSIVE_INFERRED' CHECK (config_source IN ('ADMIN', 'PASSIVE_INFERRED')),
    context_version TEXT NOT NULL REFERENCES ot_context_versions(context_version),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, conduit_id),
    FOREIGN KEY (tenant_id, src_zone_id) REFERENCES ot_zones(tenant_id, zone_id) ON DELETE CASCADE,
    FOREIGN KEY (tenant_id, dst_zone_id) REFERENCES ot_zones(tenant_id, zone_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ot_modbus_transactions (
    tx_record_id TEXT NOT NULL CHECK (tx_record_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    source_event_id UUID NOT NULL,
    src_asset_id TEXT,
    dst_asset_id TEXT,
    tx_id INTEGER NOT NULL,
    unit_id SMALLINT NOT NULL,
    function_code SMALLINT NOT NULL,
    operation_class TEXT NOT NULL CHECK (operation_class IN ('READ', 'WRITE', 'DIAGNOSTIC', 'OTHER')),
    match_status TEXT NOT NULL CHECK (match_status IN ('REQUEST_ONLY', 'RESPONSE_ONLY', 'MATCHED', 'EXCEPTION', 'INCOMPLETE', 'MALFORMED')),
    observed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, tx_record_id),
    FOREIGN KEY (tenant_id, source_event_id) REFERENCES events(tenant_id, event_id) ON DELETE CASCADE
);
