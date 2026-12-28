-- Phase 8: Correlation Engine (ot_incidents) and OT Risk Intelligence (ot_risk_assessments).
CREATE TABLE IF NOT EXISTS ot_incidents (
    incident_id        TEXT NOT NULL,
    tenant_id          TEXT NOT NULL,
    asset_id           TEXT NOT NULL DEFAULT '',
    correlation_rule   TEXT NOT NULL,
    severity           TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'OPEN',
    evidence_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    reason             TEXT NOT NULL DEFAULT '',
    first_seen_at      TIMESTAMPTZ NOT NULL,
    last_seen_at       TIMESTAMPTZ NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, incident_id)
);

CREATE INDEX IF NOT EXISTS idx_ot_incidents_tenant_last_seen
    ON ot_incidents (tenant_id, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS ot_risk_assessments (
    assessment_id          TEXT NOT NULL,
    tenant_id              TEXT NOT NULL,
    asset_id               TEXT NOT NULL,
    risk_score             INTEGER NOT NULL CHECK (risk_score >= 0 AND risk_score <= 100),
    risk_level             TEXT NOT NULL CHECK (risk_level IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    rule_version           TEXT NOT NULL,
    factors                JSONB NOT NULL DEFAULT '{}'::jsonb,
    contributing_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    reason                 TEXT NOT NULL DEFAULT '',
    assessed_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, assessment_id)
);

CREATE INDEX IF NOT EXISTS idx_ot_risk_assessments_tenant_assessed
    ON ot_risk_assessments (tenant_id, assessed_at DESC);
