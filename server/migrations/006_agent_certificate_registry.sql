-- 006_agent_certificate_registry.sql
-- P4-AUTH-1: Authoritative agent identity and certificate registry.

CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY CHECK (agent_id != ''),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agents_tenant_status ON agents (tenant_id, status);

CREATE TABLE IF NOT EXISTS agent_certificates (
    cert_id BIGSERIAL PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    sha256_fingerprint TEXT NOT NULL UNIQUE CHECK (sha256_fingerprint != ''),
    issuer_dn TEXT NOT NULL DEFAULT '',
    serial_number TEXT NOT NULL DEFAULT '',
    not_before TIMESTAMPTZ NOT NULL,
    not_after TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    revoked_at TIMESTAMPTZ NULL,
    revocation_reason TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_certificates_agent_status ON agent_certificates (agent_id, status);
