-- Phase 4 Slice 1: Durable stream generation identity & transactional conflict quarantine.
-- Legacy rows remain explicitly tagged LEGACY_UNATTRIBUTED without fabricating fake shared generations.

ALTER TABLE events
    ADD COLUMN IF NOT EXISTS device_id VARCHAR(128),
    ADD COLUMN IF NOT EXISTS stream_generation_id UUID,
    ADD COLUMN IF NOT EXISTS identity_status VARCHAR(32) NOT NULL DEFAULT 'LEGACY_UNATTRIBUTED';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = current_schema()
          AND t.relname = 'events'
          AND c.conname = 'chk_events_stream_identity'
    ) THEN
        ALTER TABLE events ADD CONSTRAINT chk_events_stream_identity CHECK (
            (device_id IS NULL AND stream_generation_id IS NULL AND identity_status = 'LEGACY_UNATTRIBUTED')
            OR (
                device_id IS NOT NULL
                AND btrim(device_id) <> ''
                AND stream_generation_id IS NOT NULL
                AND stream_generation_id <> '00000000-0000-0000-0000-000000000000'::uuid
                AND seq_no >= 1
                AND identity_status = 'ATTESTED_STREAM'
            )
        );
    END IF;
END $$;

-- Partial unique index enforces (device_id, stream_generation_id, seq_no) exclusivity for attested streams
-- while allowing legacy unattributed events (NULL device/generation) to coexist without false collisions.
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_device_generation_seq
    ON events (device_id, stream_generation_id, seq_no)
    WHERE device_id IS NOT NULL AND stream_generation_id IS NOT NULL;

-- Sanitized metadata-only diagnostic table (zero sensitive metadata, command lines, IP addresses, or raw payload).
CREATE TABLE IF NOT EXISTS stream_generation_conflicts (
    conflict_id UUID PRIMARY KEY,
    tenant_id VARCHAR(128) NOT NULL,
    device_id VARCHAR(128) NOT NULL,
    stream_generation_id UUID NOT NULL,
    seq_no BIGINT NOT NULL,
    existing_event_id UUID NOT NULL,
    existing_tenant_id VARCHAR(128) NOT NULL,
    incoming_event_id UUID NOT NULL,
    conflict_reason VARCHAR(64) NOT NULL DEFAULT 'STREAM_GENERATION_CONFLICT',
    incoming_source VARCHAR(255) NOT NULL DEFAULT '',
    incoming_category VARCHAR(255) NOT NULL DEFAULT '',
    incoming_severity VARCHAR(32) NOT NULL DEFAULT '',
    incoming_occurred_at TIMESTAMPTZ,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_stream_gen_conflicts_tuple UNIQUE (
        tenant_id, device_id, stream_generation_id, seq_no, incoming_event_id, conflict_reason
    )
);

CREATE INDEX IF NOT EXISTS idx_stream_gen_conflicts_lookup
    ON stream_generation_conflicts (tenant_id, device_id, stream_generation_id, detected_at DESC);

-- Separate durable conflict quarantine storage preserving recoverable incoming canonical event payloads.
-- Kept distinct from events, alerts, and public read APIs.
-- Protection modes:
--   * AES_256_GCM: Cryptographic encryption at rest with 12-byte nonce + AAD authentication (REQUIRED in production).
--   * RESTRICTED_GZIP: Gzip compression + DB table ACL isolation ONLY (NOT cryptographic encryption; dev/CI fallback only).
CREATE TABLE IF NOT EXISTS quarantined_conflict_events (
    quarantine_id UUID PRIMARY KEY,
    conflict_id UUID NOT NULL UNIQUE REFERENCES stream_generation_conflicts (conflict_id) ON DELETE CASCADE,
    tenant_id VARCHAR(128) NOT NULL,
    device_id VARCHAR(128) NOT NULL,
    stream_generation_id UUID NOT NULL,
    seq_no BIGINT NOT NULL,
    incoming_event_id UUID NOT NULL,
    conflict_reason VARCHAR(64) NOT NULL,
    payload_sha256 CHAR(64) NOT NULL,
    protection_mode VARCHAR(32) NOT NULL CHECK (protection_mode IN ('AES_256_GCM', 'RESTRICTED_GZIP')),
    payload_nonce BYTEA,
    protected_payload BYTEA NOT NULL,
    quarantine_state VARCHAR(32) NOT NULL DEFAULT 'QUARANTINED',
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_quarantined_conflict_tuple UNIQUE (
        tenant_id, device_id, stream_generation_id, seq_no, incoming_event_id, conflict_reason
    ),
    CONSTRAINT chk_quarantined_payload_protection CHECK (
        (protection_mode = 'AES_256_GCM' AND payload_nonce IS NOT NULL AND octet_length(payload_nonce) = 12)
        OR (protection_mode = 'RESTRICTED_GZIP' AND payload_nonce IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_quarantined_conflicts_tenant_lookup
    ON quarantined_conflict_events (tenant_id, device_id, stream_generation_id, quarantined_at DESC);

REVOKE ALL ON TABLE quarantined_conflict_events FROM PUBLIC;
