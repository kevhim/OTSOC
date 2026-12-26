-- 007_operator_registry.sql
-- P4-OPERATOR-1: Authoritative operator identity, role, and tenant-scope registry.

CREATE TABLE IF NOT EXISTS operators (
    operator_id TEXT PRIMARY KEY CHECK (operator_id != ''),
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
    role TEXT NOT NULL CHECK (role IN ('VIEWER', 'SECURITY_OPERATOR', 'ADMIN')),
    is_global_admin BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS operator_identities (
    identity_id BIGSERIAL PRIMARY KEY,
    operator_id TEXT NOT NULL REFERENCES operators(operator_id) ON DELETE CASCADE,
    issuer TEXT NOT NULL CHECK (issuer != ''),
    subject TEXT NOT NULL CHECK (subject != ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (issuer, subject)
);

CREATE TABLE IF NOT EXISTS operator_tenants (
    operator_id TEXT NOT NULL REFERENCES operators(operator_id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (operator_id, tenant_id)
);
