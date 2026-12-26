# Phase 4.3.72 — PostgreSQL Durable Ingestion Inbox and Worker Poison-Event DLQ

## 1. Executive Decision & Mandatory Project Status
- **Phase 4:** OPEN
- **Phase 5:** NOT STARTED
- **Decision J** (`maximum 60-second rolling process write I/O <= 500,000 B/s`): **FAIL / UNRESOLVED**
- **Formal Scenario 3:** NOT RUN
- **Remote Multi-Tenant Deployment:** **PROHIBITED** until agent/server authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 2. Durable Inbox Schema & Migration
Added idempotent migration `server/migrations/005_durable_ingestion_inbox_and_dlq.sql`:
- `ingestion_inbox`: `tenant_id`, `event_id`, `device_id`, `payload_hash`, `payload_json`, `state` (`pending`, `processing`, `completed`, `dead_lettered`), `attempt_count`, `next_retry_at`, `lease_owner`, `lease_expires_at`, `received_at`, `completed_at`, `failure_category`, `failure_reason`, with `UNIQUE (tenant_id, event_id)`.
- `server_event_dlq`: `tenant_id`, `event_id`, `device_id`, `payload_hash`, `payload_json`, `failure_category`, `failure_reason`, `created_at`, with `UNIQUE (tenant_id, event_id)`.
- Applied cleanly to live `redcyberfox_postgres` (`PostgreSQL 16.16`).

## 3. Repository & Worker Lease/DLQ Implementation
Added `server/internal/db/inbox.go`:
- `CanonicalEventHash`: deterministic SHA-256 over canonical event fields.
- `AdmitInboxEvent`: transactional admission with `ON CONFLICT (tenant_id, event_id) DO NOTHING`, distinguishing `AdmitAccepted`, `AdmitDuplicate` (matching `payload_hash`), and `AdmitConflict` (different `payload_hash`), isolated by `tenant_id`.
- `ClaimPendingInboxEvents`: `FOR UPDATE SKIP LOCKED` lease-based claim for pending and lease-expired rows.
- `CompleteInboxEvent` / `RetryInboxEvent`: completion and bounded-backoff retry transitions.
- `DeadLetterInboxEvent`: single atomic PostgreSQL transaction inserting into `server_event_dlq` and updating `ingestion_inbox.state = 'dead_lettered'`.

## 4. Verification
- `TestDurableInboxAndServerDLQ_LivePostgres` against live `PostgreSQL 16.16` (`redcyberfox_postgres`): verified `AdmitAccepted`, `AdmitDuplicate`, `AdmitConflict`, cross-tenant isolation, `FOR UPDATE SKIP LOCKED` claim, and atomic `DeadLetterInboxEvent`.
- `gofmt -l pkg agent server` and `git diff --check`: exit 0.
