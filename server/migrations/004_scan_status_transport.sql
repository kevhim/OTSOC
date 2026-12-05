-- Phase 4 Slice 4B: Dedicated scan-status central persistence and durable conflict audit.
-- Independent of events foreign keys so source-event forwarding/pruning and status transport remain decoupled.

CREATE TABLE IF NOT EXISTS detection_scan_statuses (
    status_id UUID PRIMARY KEY,
    tenant_id VARCHAR(128) NOT NULL,
    device_id VARCHAR(128) NOT NULL,
    stream_generation_id UUID NOT NULL,
    source_event_id UUID NOT NULL,
    source_seq_no BIGINT NOT NULL CHECK (source_seq_no >= 1),
    scan_status VARCHAR(64) NOT NULL CHECK (scan_status IN (
        'COMPLETE_NO_FINDINGS',
        'COMPLETE_WITH_FINDINGS',
        'PARTIAL_SCAN_BUDGET_EXCEEDED',
        'PARTIAL_SCAN_RULE_TIMEOUT',
        'FAILED'
    )),
    total_rules INTEGER NOT NULL CHECK (total_rules >= 0),
    rules_evaluated INTEGER NOT NULL CHECK (rules_evaluated >= 0),
    rules_skipped INTEGER NOT NULL CHECK (rules_skipped >= 0),
    rules_timed_out INTEGER NOT NULL CHECK (rules_timed_out >= 0),
    findings_count INTEGER NOT NULL CHECK (findings_count >= 0),
    partial_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    errors JSONB NOT NULL DEFAULT '[]'::jsonb,
    duration_ms BIGINT NOT NULL CHECK (duration_ms >= 0),
    payload_sha256 CHAR(64) NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_detection_scan_statuses_tenant_source UNIQUE (tenant_id, source_event_id),
    CONSTRAINT chk_detection_scan_status_identity CHECK (
        btrim(tenant_id) <> ''
        AND btrim(device_id) <> ''
        AND stream_generation_id <> '00000000-0000-0000-0000-000000000000'::uuid
        AND source_event_id <> '00000000-0000-0000-0000-000000000000'::uuid
        AND status_id <> '00000000-0000-0000-0000-000000000000'::uuid
        AND source_seq_no >= 1
    )
);

CREATE INDEX IF NOT EXISTS idx_detection_scan_statuses_tenant_device_seq
    ON detection_scan_statuses (tenant_id, device_id, stream_generation_id, source_seq_no DESC);

CREATE TABLE IF NOT EXISTS scan_status_conflicts (
    conflict_id UUID PRIMARY KEY,
    status_id UUID NOT NULL,
    tenant_id VARCHAR(128) NOT NULL,
    device_id VARCHAR(128) NOT NULL,
    stream_generation_id UUID NOT NULL,
    source_event_id UUID NOT NULL,
    source_seq_no BIGINT NOT NULL,
    existing_tenant_id VARCHAR(128) NOT NULL,
    existing_device_id VARCHAR(128) NOT NULL,
    existing_payload_sha256 CHAR(64) NOT NULL,
    incoming_payload_sha256 CHAR(64) NOT NULL,
    incoming_scan_status VARCHAR(64) NOT NULL,
    conflict_reason VARCHAR(64) NOT NULL DEFAULT 'STATUS_ID_PAYLOAD_CONFLICT',
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_scan_status_conflicts_tuple UNIQUE (
        tenant_id, status_id, incoming_payload_sha256, conflict_reason
    )
);

CREATE INDEX IF NOT EXISTS idx_scan_status_conflicts_lookup
    ON scan_status_conflicts (tenant_id, status_id, detected_at DESC);
