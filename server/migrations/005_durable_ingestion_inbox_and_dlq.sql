-- Phase 4.3.72: Durable PostgreSQL Ingestion Inbox and Server Poison-Event DLQ
-- Idempotent migration: safe for repeated application.

CREATE TABLE IF NOT EXISTS ingestion_inbox (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    failure_category TEXT,
    failure_reason TEXT,
    CONSTRAINT uq_ingestion_inbox_tenant_event UNIQUE (tenant_id, event_id)
);

CREATE INDEX IF NOT EXISTS idx_ingestion_inbox_pending_claim
    ON ingestion_inbox (state, next_retry_at, lease_expires_at)
    WHERE state IN ('pending', 'processing');

CREATE TABLE IF NOT EXISTS server_event_dlq (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    failure_category TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_server_event_dlq_tenant_event UNIQUE (tenant_id, event_id)
);
