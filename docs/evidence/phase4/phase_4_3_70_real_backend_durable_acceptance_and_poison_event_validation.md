# Phase 4.3.70 — Real PostgreSQL/Valkey Durable Acceptance and Poison-Event Validation

## 1. Executive Decision & Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent/server authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 2. `-p` Redaction Ambiguity & Resolution
- Removed `"p"` from `secretFlagNames` in `agent/internal/collectors/process/sanitize.go` so legitimate non-secret `-p` uses (`ssh -p 22`, `ps -p 1234`, `docker run -p 8080:80`) are preserved.
- Added executable-aware `passwordShortPExecutables` (`mysql`, `mariadb`, `mysqldump`, `7z`, `unzip`, `zip`) to redact `-p <password>` and `-p<password>` with `[REDACTED]`.
- Verified with `TestSanitizeCommandLineArgs_RedactsSecrets` and `TestSanitizeCommandLineArgs_PreservesNonSecretShortP`.

## 3. Hardened `409` Duplicate-Conflict Identity Verification
- Replaced loose substring matching in `agent/internal/forwarder/forwarder.go` with `isVerifiedIdempotentDuplicate`.
- Now requires a structured JSON proof (`status` = `"duplicate_accepted"` or `"already_exists"`) matching the exact `event_id`, `tenant_id`, and SHA-256 `payload_hash` of the serialized event.
- Mismatched payload hashes, mismatched tenants, missing event IDs, or unstructured `409` responses are preserved in the local queue via `MarkFailed` and logged as `ERROR`.

## 4. Durable Acceptance & Real Backend Qualification
- **Valkey (`valkey/valkey:7.2`):** Configured in `deployments/dev/docker-compose.yml` with `--appendonly yes` (default `appendfsync everysec`), which can lose up to 1 second of accepted events on sudden power loss.
- **PostgreSQL (`postgres:16-alpine`):** Configured on `5433:5432` in `deployments/dev/docker-compose.yml`.
- **Real PostgreSQL / Valkey Integration:** **BLOCKED** — no live `redcyberfox_postgres` or `redcyberfox_valkey` containers are running in this environment. Server-side poison-event DLQ schema/worker changes are deferred to the next phase when live PostgreSQL/Valkey containers are started.

## 5. Verification Results
- `gofmt -l pkg agent server`: exit 0
- `git diff --check`: exit 0
- Docker unit/regression tests (`GOPROXY=off`, `otsoc-linux-yarax:v1.20.0`):
  - `redcyberfox/agent/internal/collectors/process` (`TestSanitizeCommandLineArgs_RedactsSecrets`, `TestSanitizeCommandLineArgs_PreservesNonSecretShortP`, `TestSanitizeCommandLineArgs_TruncatesOversizedUTF8Safely`): **PASS**
  - `redcyberfox/agent/internal/forwarder` (`TestClassifyPermanentEventHTTPFailure`, `TestIsVerifiedIdempotentDuplicate`): **PASS**
  - `redcyberfox/server/internal/api` (`TestIngestHandler_RejectsNullCharacter`, `TestIngestHandler_RejectsOversizedPayloadWith413`): **PASS**
