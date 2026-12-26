# Phase 4.3.69 — Secure Event Delivery, Durable Acceptance and Dead-Letter Closure

## 1. Executive Decision & Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent/server authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 2. Phase 4.3.68 Workstream Reconciliation
Phase 4.3.68 produced two distinct workstreams:
- **Performance (diagnostic only):** Matched group-writer routing and predecessor range coalescing (`-experimental-group-scan-range-writes`, disabled by default).
- **Security:** Agent-side command-line secret redaction, bounded command-line capture (`16 KiB`), HTTP failure classification, and server-side `U+0000` / `1 MiB` input validation.

## 3. Corrected HTTP Response Classification
Updated `agent/internal/forwarder/forwarder.go`:
- **Permanent Event Rejection (`400`, `413`, `422`):** Routed to durable local DLQ (`MoveToDLQ`) via `classifyPermanentEventHTTPFailure`. If `MoveToDLQ` fails, the event is preserved in the local queue (`dlqTotal` is not incremented).
- **Authentication & Authorization (`401`, `403`):** Removed from permanent DLQ. Events are preserved in the durable local queue via `MarkFailed`, an operator-visible `CRITICAL` log is emitted, and delivery can resume once credentials/policy are corrected.
- **Conflict Handling (`409`):** `isIdempotentDuplicateConflict` treats confirmed duplicate/already-exists responses as accepted (`httpAcceptedTotal++`, local queue removal unless `deferRemove`). Conflicting payloads/identities are preserved in the local queue via `MarkFailed` and logged as `ERROR`.
- **Transient Errors (`408`, `429`, `5xx`, network/DB/queue unavailable):** Retried via `MarkFailed`, honoring `Retry-After` on `429`.

## 4. Agent-Side Secret Redaction & Bounded Size
- `SanitizeCommandLineArgs` (`agent/internal/collectors/process/sanitize.go`) runs in `adapter_linux.go` before `json.Marshal` and local queue persistence.
- Redacts `--password=value`, `--password value`, `-p value`, `--token=value`, `KEY=VALUE` patterns (`PGPASSWORD=`, `DATABASE_URL=`, etc.), and embedded URI credentials (`scheme://user:pass@host`) with `[REDACTED]`.
- Bounds serialized `command_line` JSON to `MaxCommandLineBytes` (`16 KiB`) using UTF-8-safe `truncateUTF8`, recording `command_line_redacted`, `command_line_truncated`, and `command_line_original_bytes` in `lifecycle.go`.
- **Windows command-line handling:** Unverified on Windows (`adapter_windows.go` leaves `CommandLine` unavailable).

## 5. Server Durable-Acceptance Contract & Valkey/PostgreSQL Boundary
- `deployments/dev/docker-compose.yml` configures `valkey/valkey:7.2` with `--appendonly yes` (default `appendfsync everysec`) and `postgres:16-alpine` on `5433:5432`.
- `XADD` with `appendfsync everysec` can lose up to 1 second of accepted events on sudden power loss; therefore `XADD` alone does not establish zero-loss durability.
- `server/internal/api/ingest.go` enforces `maxIngestBodyBytes = 1 << 20` (`1 MiB` -> `413`) and `eventContainsNullChar` (`U+0000` -> `400`) before `producer.Publish`.
- **Real PostgreSQL/Valkey Integration:** **BLOCKED** (no live `redcyberfox_postgres` or `redcyberfox_valkey` containers running in this environment).

## 6. Tenant & Network Containment
- `server/internal/config/config.go` defaults `APIAddr` to `127.0.0.1:8081` (loopback-only).
- Loopback binding does **not** authenticate local clients. `deployments/dev/docker-compose.yml` publishes `5433:5432` and `6379:6379` on host ports for local development.

## 7. Verification Results
- `gofmt -l pkg agent server`: exit 0
- `git diff --check`: exit 0
- Docker unit/regression tests (`GOPROXY=off`, `otsoc-linux-yarax:v1.20.0`):
  - `redcyberfox/agent/internal/collectors/process` (`TestSanitizeCommandLineArgs_RedactsSecrets`, `TestSanitizeCommandLineArgs_TruncatesOversizedUTF8Safely`): **PASS**
  - `redcyberfox/agent/internal/forwarder` (`TestClassifyPermanentEventHTTPFailure`, `TestIsIdempotentDuplicateConflict`): **PASS**
  - `redcyberfox/server/internal/api` (`TestIngestHandler_RejectsNullCharacter`, `TestIngestHandler_RejectsOversizedPayloadWith413`): **PASS**
