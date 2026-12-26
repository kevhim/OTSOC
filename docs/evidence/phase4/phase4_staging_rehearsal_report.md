# Phase 4 — Staging/Local Production Go/No-Go Rehearsal Report

- **Result**: **A. Staging rehearsal PASS** (local/staging infrastructure; production external IdP MFA & production PKI remain deployment-time prerequisites)
- **PostgreSQL**: `PostgreSQL 16.16 on x86_64-pc-linux-musl` (`redcyberfox_postgres`, `127.0.0.1:5433`)
- **Backup & Restore Rehearsal**: `pg_dump -Fc` -> `createdb redcyberfox_rehearsal` -> `pg_restore` -> `SELECT COUNT(*) FROM agents` (`0` rows) -> `dropdb redcyberfox_rehearsal` — **PASS** (exit 0)
- **TLS / mTLS**: `TestBuildServerTLSConfig_PlaintextGuards`, `TestServerMTLS_HandshakeEnforcement`, `TestNewForwarderWithTLS_ConfigValidation`, `TestForwarderMTLS_EndToEndHandshake` — **PASS**
- **Agent Auth & Registry**: `TestExtractAgentSPIFFEID`, `TestAgentAuthMiddleware_StatesAndOperatorDenial`, `TestAgentRegistryStore_LivePostgres`, `TestProductionMTLSAndPostgresAuth` — **PASS**
- **Tenant Isolation**: `TestResolveAuthorizedTenantID_SpoofingRejected`, `TestTwoTenantIsolation_LivePostgres` — **PASS**
- **OIDC & Operator RBAC**: `TestOperatorRegistryStore_LivePostgres`, `TestOIDCAndOperatorPermissionMiddleware` — **PASS**
- **Durable Inbox & Worker**: `go test ./server/cmd/worker/...` — **PASS**
- **Production MFA Note**: Local rehearsal uses a test JWKS endpoint; production external IdP MFA enforcement must be verified against the production IdP at deployment time.
