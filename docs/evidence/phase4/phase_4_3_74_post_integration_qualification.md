# Phase 4.3.74 — Post-Integration Qualification (Current Branch)

**Classification:** END-TO-END QUALIFIED  
**Phase 4:** OPEN | **Phase 5:** NOT STARTED | **Decision J:** FAIL / UNRESOLVED | **Formal Scenario 3:** NOT RUN  
**Remote Multi-Tenant Deployment:** **PROHIBITED** until agent authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 1. Actual Current Configuration & Valkey Producer/Consumer Analysis
- **API (`server/cmd/api/main.go:52`):** Wires `api.NewDurableIngestHandler(db.NewPGInboxAdmitter(dbpool), nil)` (commits `ingestion_inbox` first; redundant `ot_events_stream` publishing disabled).
- **Worker (`server/cmd/worker/main.go` & `inbox_processor.go`):**
  - `runWorkers` starts `RunInboxWorker(ctx, dbpool, hostname, 250*time.Millisecond)` with batch size `16` and `30s` lease duration.
  - Legacy `queue.NewConsumer` on `ot_events_stream` is removed; `statusConsumer` (`queue.NewScanStatusConsumer`) is optional when Valkey is available.

## 2. Ordering Guarantee & Event Conservation
- **Ordering:** `ClaimPendingInboxEvents` uses `ORDER BY id ASC ... FOR UPDATE SKIP LOCKED`, providing best-effort FIFO preference rather than strict global or per-device ordering under concurrent workers.
- **Event Conservation:** `Admitted = Pending (including delayed retry) + Processing + Completed + DeadLettered`.

## 3. Verification Results (Live Docker `29.10.2`, `PostgreSQL 16.16`, `Valkey 7.2.17`)
- `gofmt -l pkg agent server` and `git diff --check`: **PASS** (exit 0).
- Valkey stream inventory (`XINFO STREAM ot_events_stream`, `XINFO GROUPS ot_events_stream`): `ERR no such key` (no unconsumed historical `ot_events_stream` backlog).
- `go test -v -race ./server/cmd/worker/...` (`task-16452`): **PASS** (`1.507s` — `TestGateA_LeaseHeartbeatAndRenewalFailure_LivePostgres`, `TestGateB_CrashBeforeCompletion_LivePostgres`, `TestGateC_MultiWorkerContentionAndConservation_LivePostgres` [populated snapshot: `admitted=20 completed=20 events=20`], `TestWorkerInboxProcessor_LivePostgres`, `TestRunInboxWorker_EndToEnd_LivePostgres`, `TestRunWorkers_Orchestration_ValkeyIndependent_LivePostgres`).
- `go test -race ./server/internal/db/...` (`task-16395`): **PASS** (`2.605s`).
- `go test ./server/internal/api/...` (`task-16395`): **PASS** (`0.167s`).
- `go test ./server/cmd/api/...` (`task-16424`): **PASS** (`0.006s`).

## 4. Gate A / B / C Closure
- **Gate A (Lease Heartbeat & Renewal Failure):** Verified `RenewInboxLease` extends active leases and blocks competing claims, while expired/stale claims fail with `ErrStaleLease`.
- **Gate B (Crash Before Completion):** Verified `ProcessInboxItem` reconciles pre-existing canonical `events` rows idempotently (`COUNT(*) = 1`) and transitions `ingestion_inbox.state = 'completed'`.
- **Gate C (Multi-Worker Contention & Populated Conservation):** Verified 4 concurrent `RunInboxWorker` goroutines process 20 admitted events with `admitted=20 completed=20 events=20`.
