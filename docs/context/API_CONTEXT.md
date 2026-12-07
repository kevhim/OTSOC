# API Context

Defines the contract between the edge agent and the central server.

## Architectural Invariants
- **POST /v1/ingest**
  - Accepts exactly one `CanonicalEvent`.
  - HTTP 202 (Accepted) means the event was accepted into the central processing queue. The agent removes the local event **only** after receiving this 202.
  - HTTP 400 (Bad Request) means a validation or permanent failure. The agent moves the event to the local DLQ.
  - HTTP 429/5xx mean a transient failure. The agent applies exponential backoff and retries.
  - The `tenant_id` in the event payload must strictly match the configured agent tenant identity.

  - Complete stream-identified payloads must include both `device_id` and a valid non-nil `stream_generation_id` UUID with `seq_no >= 1`; partial/malformed pairs return HTTP 400 (`LEGACY_UNATTRIBUTED` payloads omitting both remain backward-compatible without inferring `device_id` from `asset_id`).
  - Central PostgreSQL persistence (`server/internal/db`, `003_stream_generation_identity.sql`) treats identical `(device_id, stream_generation_id, seq_no, event_id)` retries as idempotent, while conflicting `(device_id, stream_generation_id, seq_no)` submissions with a different `event_id` (or altered stream identity on the same `event_id`) record non-sensitive diagnostics in `stream_generation_conflicts` AND durably preserve the full conflicting event in the separate access-restricted `quarantined_conflict_events` table (AES-256-GCM protected when `QUARANTINE_ENCRYPTION_KEY` is set, else `RESTRICTED_GZIP`, `REVOKE ALL FROM PUBLIC`) inside the same PostgreSQL commit prior to any Valkey `XAck` (failures roll back and remain un-ACKed in Valkey PEL). Quarantined payloads are never returned by `/v1/events` or `/v1/alerts` and are recoverable strictly within owning `tenant_id` via `GetQuarantinedConflictEvent`.

- **POST /v1/scan-statuses** & **POST /v1/scan-statuses/receipts**
  - Trusted-network-only (development / isolated LAN) until **Phase 9 PKI** (`step-ca` + per-device `mTLS` client certificates).
  - Neither endpoint authenticates caller identity cryptographically: `?tenant_id=` and JSON body `device_id` are trusted from the network caller. PostgreSQL `(tenant_id, device_id)` query filters and `Validate()` checks enforce **tenant/device data scoping and structural consistency only — NOT authentication**.
  - Bounded requests & approved per-status caps (`<= 1 MiB` total HTTP body, `1..100` items per batch, max `128` errors / `8 KiB` item / `64 KiB` aggregate error text, max `16` partial reasons / `256 B` item / `4 KiB` aggregate partial-reason text, max `128 KiB` canonical serialized status; no silent truncation). HTTP `202` queued responses carry `db_committed = false` and never constitute PostgreSQL commitment; receipts must match `(tenant_id, device_id, status_id, payload_sha256)`. Agent automatic retries cap at `20` attempts (`5s * 2^attempt` exponential backoff capped at `3,600s` per wait + `0..9s` jitter = `~11.42h` exponential-only across 19 waits before attempt `20` exhausts, or overridden per attempt by server `Retry-After` up to `86,400s`/attempt without jitter) before transitioning to `RETRY_EXHAUSTED` with durable evidence preserved for explicit operator recovery.

- **GET /v1/events** & **GET /v1/alerts**
  - These currently require a development-only `tenant_id` selector.
  - They are **not** using production authentication or authorization mechanisms yet.

- **GET /v1/retention/readiness?tenant_id=<tenant>** (Stage 2 Read-Only Exposure)
  - Exposes PostgreSQL retention-readiness metrics via `RetentionReadinessHandler` -> `Repository.InspectRetentionReadiness(ctx, tenantID)` (`server/internal/api/retention_readiness.go`, wired via `newServerMux` in `server/cmd/api/main.go`).
  - Strictly `GET`-only (`405 Method Not Allowed` + `Allow: GET` otherwise), parses `r.URL.RawQuery` strictly via `url.ParseQuery` (`<= 512` B raw query bound), requires exact single valid `tenant_id` (`<= 128` chars, `^[a-zA-Z0-9-]+$`; `400 Bad Request` on missing/malformed/duplicate/semicolon-containing query params without global fallback), enforces an `8s` server-side query timeout (`context.WithTimeout` off `r.Context()`, strictly `< 15s` `WriteTimeout`), bounds response payload at `1 MiB`, sets `Cache-Control: no-store` and `Content-Type: application/json`, and returns generic `503 Service Unavailable` (including `> 1 MiB`, timeout, typed-nil repo, `nil` report, or tenant-scope mismatch) without leaking SQL/DB details.
  - **Capability Distinction:**
    1. **Readiness inspection (`InspectRetentionReadiness`)**: Read-only observation, now exposed over HTTP (`GET /v1/retention/readiness`).
    2. **Dry-run preview (`PreviewCentralRetention`)**: Internal non-mutating `server/internal/db` helper only; NOT exposed as an HTTP route.
    3. **Retention/archival/TTL execution**: NOT implemented and NOT authorized.
  - **Security Posture**: `API_ADDR` defaults to loopback (`127.0.0.1:8081`); explicit operator `API_ADDR` configuration is required for trusted management/OT-SOC VLAN binding. Lacks Phase 9 PKI/`mTLS` hardening — neither loopback default nor `tenant_id` provides cryptographic authentication or tenant authorization; never expose to untrusted networks.
