-- Phase 11 P11.2: Threat & OT Intelligence Enrichment with explicit provenance and expiry.
CREATE TABLE IF NOT EXISTS ot_intelligence_indicators (
    indicator_id    TEXT NOT NULL,
    tenant_id       TEXT NOT NULL,
    indicator_value TEXT NOT NULL,
    indicator_type  TEXT NOT NULL,
    category        TEXT NOT NULL,
    source          TEXT NOT NULL,
    confidence      TEXT NOT NULL DEFAULT 'MEDIUM',
    severity        TEXT NOT NULL DEFAULT 'MEDIUM',
    explanation     TEXT NOT NULL DEFAULT '',
    valid_until     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, indicator_id)
);

CREATE INDEX IF NOT EXISTS idx_ot_intel_ind_tenant_val
    ON ot_intelligence_indicators (tenant_id, indicator_value);

CREATE TABLE IF NOT EXISTS ot_intelligence_matches (
    match_id      TEXT NOT NULL,
    tenant_id     TEXT NOT NULL,
    indicator_id  TEXT NOT NULL,
    event_id      TEXT NOT NULL,
    asset_id      TEXT NOT NULL DEFAULT '',
    matched_value TEXT NOT NULL,
    explanation   TEXT NOT NULL DEFAULT '',
    matched_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, match_id)
);

CREATE INDEX IF NOT EXISTS idx_ot_intel_matches_tenant_time
    ON ot_intelligence_matches (tenant_id, matched_at DESC);
