# Phase 12 — P12.2 Operational Observability Evidence & Canonical Phase 12 Status Matrix

## 1. Canonical Phase 12 Evidence & Status Matrix

| Requirement ID | Implementation Location | Test / Operational Procedure | Existing Evidence | Actual Result | Evidence Limitations | Remaining Work | Owner | Gate Dependency |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `P12.1-A` (OTSensor Durability & Replay) | `agent/cmd/otsensor/main.go`, `agent/internal/otsensor/` | `FI-01`–`FI-04`, `FI-10` (`otsensor` unit + live `otsensor_p12.exe` replay) | `p12_1_failure_injection_matrix.md` | **PASS** | Fixed 50 MiB quota in `main.go` not overridden by env; disk-full tested via storage quota/backpressure | Optional env-configurable quota seam if needed for future soak | Engineering | `GATE-08` |
| `P12.1-B` (API Outage, `/health`, `/readyz`, mTLS) | `server/internal/api/health.go`, `server/cmd/api/main.go` | `TestHandleReadyz_*`, `FI-09`, `FI-10` | `p12_1_failure_injection_matrix.md` | **PASS** | Real process restart tested in `FI-10` | None | Engineering | `GATE-08` |
| `P12.1-C` (Worker Lease & Replay) | `server/cmd/worker/` | `FI-05` (`10/10` on `otsoc_p12_postgres`) | `p12_1_failure_injection_matrix.md` | **PASS** | Requires live PostgreSQL (`DATABASE_URL`) | None | Engineering | `GATE-08` |
| `P12.1-D` (PostgreSQL Backup/Restore Drill) | `server/migrations/001`–`012` | `pg_dump -Fc` -> `pg_restore --exit-on-error` (`otsoc_p12d_restore_pg`) | `p12_1_failure_injection_matrix.md` | **PASS** | Tested on isolated `PostgreSQL 16.16` (`66,991` B, SHA-256 `310b6a14...`) with `25` tables & `TestOTContextEngine_LivePostgres` (`0.07s`) | None | Engineering / DBA | `GATE-08`, `GATE-09` |
| `P12.1-E` (Valkey Independence) | `server/cmd/worker/` | `FI-07` (`TestRunWorkers_Orchestration_ValkeyIndependent_LivePostgres`) | `p12_1_failure_injection_matrix.md` | **PASS** | Worker inbox is Valkey-independent | None | Engineering | `GATE-08` |
| `P12.1-F` (Intelligence & Dashboard) | `server/internal/db/intelligence.go`, `dashboard/src/auth_oidc.ts` | `FI-08`, `FI-09`, `dashboard/e2e_p113.mjs` | `p12_1_failure_injection_matrix.md`, `p11_3_dashboard_search_evidence.md` | **PASS** | Live OIDC/dashboard E2E requires local Keycloak + TLS API | None | Engineering | `GATE-08` |
| `P12.2` (Operational Observability) | `server/internal/api/health.go`, `agent/internal/otsensor/health.go`, `docs/operations/operational_health_runbook.md` | `TestHandleReadyz_*`, `otsensor` shutdown metrics, `psql` inbox query | This document | **PASS** | No unified Prometheus/Grafana stack (by design, low-spec); worker/sensor backlog inspected via SQL/CLI | None | Engineering | `GATE-08` |
| `P12.3-GATE01..03` (Owner Approvals) | `docs/evidence/phase12/p12_3_pilot_activation_gate.md` | Written sign-off | `p12_3_pilot_readiness_signoff.md` | **EXTERNAL BLOCKED** | Awaiting Pilot Owner, OT/Site Owner, Security Contact | Obtain written approvals | Pilot / OT / Security Owners | `GATE-01`–`03` |
| `P12.3-GATE05` (Dedicated Pilot OIDC) | `docs/operations/oidc_provider_setup.md` | Pilot IdP provisioning | `p12_3_pilot_activation_gate.md` | **EXTERNAL BLOCKED** | Dev uses `otsoc-dev` | Provision dedicated pilot IdP | Platform Admin | `GATE-05` |
| `P12.3-GATE06` (Pilot CA / mTLS Lifecycle) | `server/migrations/006_agent_certificate_registry.sql`, `server/internal/api/auth_middleware.go` | Dedicated CA/cert issuance & revocation | `p12_3_pilot_activation_gate.md` | **EXTERNAL BLOCKED** | Prod blocker (`P9-F04`); conditional pilot requires dedicated pilot CA | Provision pilot CA & certs | Security / Platform Admin | `GATE-06` |
| `P12.3-GATE07` (PG Least Privilege) | `server/migrations/`, `docs/evidence/phase9/phase9_security_finding_register.md` | Separate API/worker/migration DB roles | `p12_3_pilot_activation_gate.md` | **EXTERNAL BLOCKED** | Prod blocker (`P9-F03`); conditional pilot requires approved compensating controls | Provision least-privilege DB roles | DBA / Platform Admin | `GATE-07` |
| `P12.3-GATE09` (Data Governance) | `docs/evidence/phase12/p12_3_pilot_activation_gate.md` | Retention/backup/disposal policy approval | `p12_3_pilot_activation_gate.md` | **EXTERNAL BLOCKED** | Retention periods pending owner decision | Approve retention & disposal schedule | Pilot / OT Owner | `GATE-09` |

## 2. Observability Audit
- **Automatic HTTP Endpoints:**
  - `GET /health`: API liveness (`200 OK`).
  - `GET /readyz`: Bounded `2s` `PingContext` to PostgreSQL; returns `200 {"status":"ready","db":"ok"}` or `503 {"status":"not_ready","db":"unavailable"}` without leaking DSNs or credentials.
- **CLI / SQL / Log Diagnostics:**
  - **Worker:** `SELECT state, count(*) FROM ingestion_inbox GROUP BY state;`
  - **OTSensor:** `SensorMetrics` (`QueueCapacity`, `SQLitePersistOK`, `SQLitePersistErrors`, `ZeekOffset`, `ZeekRejected`, `SuricataOffset`, `SuricataRejected`) logged on shutdown, plus `sensor.db` `PENDING` count.
  - **Valkey:** `valkey-cli ping` (`PONG`).
  - **Keycloak:** `GET /realms/<realm>/.well-known/openid-configuration`.
