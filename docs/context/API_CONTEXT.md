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

- **GET /v1/events** & **GET /v1/alerts**
  - These currently require a development-only `tenant_id` selector.
  - They are **not** using production authentication or authorization mechanisms yet.
