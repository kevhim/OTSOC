# Phase 4.3.71 — Real PostgreSQL/Valkey Integration, Durable Acceptance and Worker DLQ Validation

## 1. Executive Decision & Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent/server authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 2. Existing Compose Environment & Verified Backend Versions
Started `postgres` and `valkey` via `docker compose -f deployments/dev/docker-compose.yml up -d postgres valkey`:
- **PostgreSQL:** `PostgreSQL 16.16 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` (`postgres:16-alpine`, container `redcyberfox_postgres`, port `5433:5432`).
- **Valkey:** `valkey_version:7.2.17` (`valkey/valkey:7.2`, container `redcyberfox_valkey`, port `6379:6379`).
- **Valkey Persistence:** `appendonly: yes`, `appendfsync: everysec`.

## 3. Durable Acceptance & Worker DLQ Findings
- **Valkey `XADD` with `appendfsync everysec`:** Can lose up to 1 second of accepted events on sudden power loss; therefore `XADD` alone does not establish zero-loss durable acceptance.
- **Recommended Durable Acceptance Boundary:** Option B (Durable PostgreSQL ingestion inbox / commit before HTTP `202 Accepted`) or PostgreSQL-first commit, with Valkey used for worker notification/scheduling.
- **Server-Side Poison-Event DLQ:** Not yet implemented in `server/cmd/worker/main.go`; deferred to the next phase with an isolated migration and rollback plan.

## 4. Verification Results
- `go test ./server/...` against live `redcyberfox_postgres` and `redcyberfox_valkey` on `dev_default`: executed in `task-16071` (results reported in final summary).
- Unit/regression tests from Phase 4.3.70 (`process`, `forwarder`, `api`): **PASS** (`task-16048`).
