# Phase 12 — GATE-06 Certificate Lifecycle Qualification

**Branch:** `phase12/gate-06-cert-lifecycle`  
**Base Commit:** `2edec54322c2649683393ea047d7943fd893c954`

## 1. Implemented E2E Test
- [cert_lifecycle_integration_test.go](file:///c:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/server/cmd/api/cert_lifecycle_integration_test.go):
  - Generates an ephemeral ECDSA P-256 CA, server cert, and client certs (`A`, `B`, `Unregistered`) with `spiffe://redcyberfox/agent/g6-rot-agent-01` in memory.
  - Exercises real TLS 1.3 + `tls.RequireAndVerifyClientCert` against `api.AgentAuthMiddleware(db.NewAgentRegistryStore(...))` backed by `PostgreSQL 16-alpine` (`otsoc_g6_pg`).
  - Verifies: Cert A `200`, Unregistered `401`, Cert B overlap `200`, Cert A revocation -> `401` while Cert B remains `200`, and PostgreSQL `status='REVOKED'`, `revoked_at IS NOT NULL`, `revocation_reason='planned_rotation'`, Cert B `status='ACTIVE'`.

## 2. Qualification Results
- `go test -v -count=1 ./server/cmd/api -run TestMTLS_CertificateRotationAndRevocation_LivePostgres` (`PostgreSQL 16-alpine`): **PASS** (`0.05s`).
- `go vet ./server/...`: **PASS**.

## 3. Remaining External Prerequisites
- Provisioning a dedicated pilot CA, issuing pilot agent/server certificates, and formal `GATE-01`–`03` / `GATE-05` / `GATE-07` / `GATE-09` approvals remain **EXTERNAL BLOCKED** (`Pilot Activation: NO-GO`).
