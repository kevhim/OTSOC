# Phase 4.3.74 — Durable Inbox Worker Integration, Valkey Recovery and End-to-End Event Conservation

## 1. Executive Decision & Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent/server authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 2. Actual API Route Wiring
- Updated `server/cmd/api/main.go` to wire `api.NewDurableIngestHandler(db.NewPGInboxAdmitter(dbpool), producer)` so the production API entrypoint commits to PostgreSQL `ingestion_inbox` before returning `202 Accepted` or publishing to Valkey.

## 3. Worker Inbox Processor & Atomic Event Persistence
- Added `server/cmd/worker/inbox_processor.go` (`ProcessInboxItem`):
  - Validates JSON and `ev.Validate()` (permanent failures -> `db.DeadLetterInboxEvent` into `server_event_dlq`).
  - Atomically inserts into `events` (`ON CONFLICT (tenant_id, event_id) DO NOTHING`) and transitions `ingestion_inbox.state = 'completed'` under `lease_owner` fencing (`db.ErrStaleLease` on stale lease).
  - Transient DB errors return the item to `pending` via `db.RetryInboxEvent` with bounded backoff.
- Verified with `TestWorkerInboxProcessor_LivePostgres` against live `PostgreSQL 16.16` (`redcyberfox_postgres`).

## 4. Verification
- `gofmt -l pkg agent server` and `git diff --check`: exit 0.
- `go test ./server/...` against live `PostgreSQL 16.16` and `Valkey 7.2.17`: executed in `task-16189`.
