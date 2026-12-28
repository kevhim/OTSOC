# Phase 4.3.68 — Secure Ingestion, Secret Redaction and Durable Event Delivery

## Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN

## Network Containment Audit
- `server/internal/config/config.go` defaults `APIAddr` to `127.0.0.1:8081` (loopback-only).
- **Remote multi-tenant deployment remains prohibited** until agent/server authentication and transport encryption (TLS/mTLS) are implemented.

## Implemented Controls

### Workstream A — Agent-Side Command-Line Secret Redaction & Bounded Size
- Added `SanitizeCommandLineArgs` in `agent/internal/collectors/process/sanitize.go`:
  - Redacts secret flags (`--password`, `--token`, `--api-key`, `--secret`, `--dsn`, etc. in `--flag=val` and `--flag val` forms), `KEY=VALUE` patterns (`PGPASSWORD=`, `DATABASE_URL=`, etc.), and embedded URI credentials (`scheme://user:pass@host`) with `[REDACTED]`.
  - Bounds serialized `command_line` JSON to `MaxCommandLineBytes` (`16 KiB`), recording `command_line_redacted`, `command_line_truncated`, and `command_line_original_bytes` in `process.Instance` (`agent/internal/collectors/process/model.go`) and event metadata (`agent/internal/collectors/process/lifecycle.go`), wired into `agent/internal/collectors/process/adapter_linux.go`.

### Workstream B — Forwarder Retry & DLQ Classification
- Updated `agent/internal/forwarder/forwarder.go` with `classifyPermanentEventHTTPFailure`:
  - **Permanent DLQ (`MoveToDLQ` + `dlqTotal++`):** `400`, `401`, `403`, `409`, `413`, `422`.
  - **Transient Retry (`MarkFailed` + `retryTotal++`):** `408`, `429` (respecting `Retry-After`), `5xx`.

### Workstream C — Server-Side Validation Before Acceptance
- Updated `server/internal/api/ingest.go`:
  - Added `eventContainsNullChar` / `valueContainsNullChar` to reject `U+0000` (`\x00`) in any top-level string field or nested `Metadata` value with `400 Bad Request` before publishing to Valkey.
  - Preserved `maxIngestBodyBytes = 1 << 20` (`1 MiB`) enforcement returning `413 Request Entity Too Large`.

## Verification
- `gofmt -l pkg agent server`: exit 0 (clean).
- `git diff --check`: exit 0 (clean).
- Docker tests (`GOPROXY=off`, `otsoc-linux-yarax:v1.20.0`):
  - `TestSanitizeCommandLineArgs_RedactsSecrets`, `TestSanitizeCommandLineArgs_TruncatesOversized`: PASS (`redcyberfox/agent/internal/collectors/process`).
  - `TestClassifyPermanentEventHTTPFailure`: PASS (`redcyberfox/agent/internal/forwarder`).
  - `TestIngestHandler_RejectsNullCharacter`, `TestIngestHandler_RejectsOversizedPayloadWith413`: PASS (`redcyberfox/server/internal/api`).
