# Phase 4 — Production Go/No-Go Evidence Package

## 1. Authoritative Status
- **Phase 4.3.74**: QUALIFIED / FROZEN
- **Decision J (`<= 500,000 B/s`)**: PASS / QUALIFIED (`470,289.08 B/s`, `task-17269`)
- **Formal Scenario 3**: QUALIFIED (`task-17269`, exit 0)
- **P4-TLS-1**: PASS / QUALIFIED
- **P4-AUTH-1**: PASS / QUALIFIED
- **P4-TENANT-1**: PASS / QUALIFIED
- **P4-OPERATOR-1**: PASS / QUALIFIED
- **Phase 4**: CONDITIONALLY READY (engineering gates complete; production infrastructure prerequisites pending)
- **Phase 5**: NOT STARTED
- **Remote multi-tenant deployment**: PROHIBITED pending formal go/no-go approval

---

## 2. Production Configuration Matrix

| Component | Variable / Field | Production Requirement | Placeholder Example | Failure Behavior |
|---|---|---|---|---|
| Server API | `API_ADDR` | Restricted private/ingress bind | `10.0.10.20:8443` | Non-loopback without TLS fails startup |
| Server API | `API_ALLOW_INSECURE_LOOPBACK` | Unset or `false` | `false` | Plaintext rejected |
| Server API | `API_TLS_CERT_FILE`, `API_TLS_KEY_FILE`, `API_TLS_CLIENT_CA_FILE` | TLS 1.3 keypair + trusted client CA | `/etc/rcf/tls/srv.crt` | Missing/invalid fails startup |
| Server API | `API_HEALTH_ADDR` | Management-only bind | `127.0.0.1:8082` | Minimal `{"status":"ok"}` only |
| Server API | `API_OIDC_ISSUER`, `API_OIDC_AUDIENCE`, `API_OIDC_JWKS_URL` | Trusted IdP issuer, API aud, HTTPS JWKS | `https://idp.example.com` | Unconfigured -> `RequireOperatorOnly` (401/403) |
| PostgreSQL | `DATABASE_URL` | `sslmode=verify-full&sslrootcert=...` | `postgres://rcf_app@db.internal:5432/redcyberfox?sslmode=verify-full&sslrootcert=/etc/rcf/db-ca.crt` | Auth/DB unavailable -> fail closed (503) |
| Agent | `api_addr`, `tls_cert_file`, `tls_key_file`, `tls_ca_file` | `https://...`, SPIFFE URI SAN cert, server CA | `https://api.example.com:8443` | Missing/invalid fails startup |

---

## 3. PostgreSQL Migration Runbook (`001`–`007`)
1. Pre-migration backup & checksum verification.
2. Restore rehearsal on isolated staging DB.
3. Apply migrations in order (`001_initial_events.sql` -> `002_phase_1_1_hardening.sql` -> `003_stream_generation_identity.sql` -> `004_scan_status_transport.sql` -> `005_durable_ingestion_inbox_and_dlq.sql` -> `006_agent_certificate_registry.sql` -> `007_operator_registry.sql`) using least-privilege migration role.
4. Register initial active agents (`agents`, `agent_certificates`) and operators (`operators`, `operator_identities`, `operator_tenants`).
5. Verify runtime role (`SELECT`, `INSERT`, `UPDATE`, `DELETE` only).

---

## 4. Go/No-Go Decision Matrix

| Requirement | State | Evidence |
|---|---|---|
| Engineering Gates (`P4.3.74`, `Decision J`, `P4-TLS-1`, `P4-AUTH-1`, `P4-TENANT-1`, `P4-OPERATOR-1`) | **VERIFIED** | `task-17258`, `task-17259`, `task-17260`, `task-17269`, `task-17349`, `task-17488` |
| Production PKI & mTLS Certificate Provisioning | **PENDING** | Ops / Security |
| External OIDC IdP & MFA Enforcement | **PENDING** | Identity / Security |
| Production PostgreSQL `001`–`007` Migration & Restore Rehearsal | **PENDING** | DBA / Platform |
| Production Go/No-Go Sign-Off | **PENDING** | Release Owner |

---

## 5. Final Recommendation
**B. CONDITIONALLY READY — named outstanding prerequisites** (production PKI/mTLS provisioning, external OIDC IdP + MFA enforcement, production PostgreSQL migrations `001`–`007` + backup restore rehearsal, and formal go/no-go approval).
