# `test1.8.1` Independent Remediation Verification

## Executive Summary
- **Final Classification:** **INTEGRATED BUT NOT FULLY QUALIFIED**
- **Phase 4:** OPEN | **Phase 5:** NOT STARTED | **Decision J:** FAIL / UNRESOLVED | **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## Finding-to-Remediation Matrix

| Original Finding | Severity | Claimed Remediation | Actual Implementation | Verification Evidence | Status |
|---|---|---|---|---|---|
| Unauthenticated tenant selection & wildcard Docker DB ports | P0 | Loopback bind in `docker-compose.yml` & `config.go`; auth/TLS still absent | `deployments/dev/docker-compose.yml` now binds `127.0.0.1:5433:5432` and `127.0.0.1:6379:6379` | Static review of `docker-compose.yml` | PARTIALLY_FIXED |
| Durable inbox processor not invoked by `server/cmd/worker/main.go` | P0 | `RunInboxWorker` wired in `worker/main.go` | Present in candidate ZIP; not yet wired into `worker/main.go` in live repo | Static diff of `worker/main.go` | REQUIRES_ARCHITECTURAL_DECISION |
| `ProcessInboxItem` writes full payload to `metadata` & hardcodes `ATTESTED_STREAM` | P1 | Maps `ev.Metadata` and `LEGACY_UNATTRIBUTED` vs `ATTESTED_STREAM` | Integrated into `server/cmd/worker/inbox_processor.go` | `TestWorkerInboxProcessor_LivePostgres` (`PostgreSQL 16.16`) | VERIFIED_FIXED |
| Lease fencing keyed by stable `workerID` | P1 | Per-claim UUID token | Existing repo uses `lease_owner` fencing (`ErrStaleLease`); per-claim UUID deferred | `inbox.go:168-235` | PARTIALLY_FIXED |
| Runtime `NOGROUP` recovery missing | P1 | `consumer_group.go` with `ensureConsumerGroup` / `isNoGroupError` | Present in candidate ZIP; deferred to dedicated queue recovery task | Candidate ZIP inspection | NOT_FIXED |
| Unbounded Valkey stream & PG table growth | P1 | Documented as open | No live retention/trimming added (preserving `DryRunOnly=true`) | Static review | NOT_FIXED |
| `/health` always returns `200 OK` | P1 | `/live` + PG-backed `/health` | Present in candidate ZIP; deferred | Candidate ZIP inspection | NOT_FIXED |
| Migration ledger & repeatable 002 | P1 | Documented as open | No migration runner rewrite | Static review | NOT_FIXED |
| `U+0000` validation omits canonical fields/arrays | P1 | Checks all scalar text fields & string arrays | Integrated into `server/internal/api/ingest.go:150-180` | `TestIngestHandler_RejectsNullCharacter` | VERIFIED_FIXED |
| Shell `-c` secret-redaction gap | P1/P2 | Redacts inline shell command payloads | Present in candidate ZIP; deferred | Candidate ZIP inspection | NOT_FIXED |
| Detection coverage / 30s polling / duplicate alerts | P2 | Documented as open | Unchanged | Static review | NOT_FIXED |
| Dashboard `npm audit` | P2 | Offline | Not run (offline) | Environment | BLOCKED_BY_ENVIRONMENT |
