# ADR-0005 Amendment Proposal — PostgreSQL Durable Ingestion Inbox

**Status:** PROPOSAL AWAITING OWNER AUTHORIZATION (DOES NOT REPLACE APPROVED ADR-0005)

## Context
`deployments/dev/docker-compose.yml` configures Valkey 7.2.17 with `appendonly yes` and `appendfsync everysec`, which can lose up to 1 second of accepted events on sudden power loss. Meanwhile, `server/cmd/api/main.go` has already adopted PostgreSQL `ingestion_inbox` admission before returning `HTTP 202 Accepted`.

## Proposed Amendment
1. **Authoritative Acceptance Store:** PostgreSQL `ingestion_inbox` is the authoritative durable acceptance store for ingested telemetry events. `HTTP 202 Accepted` may be returned only after the `ingestion_inbox` transaction commits.
2. **Role of Valkey:** Valkey Streams (`ot_events_stream`, `ot_scan_status_stream`) act as a best-effort notification/scheduling accelerator, not the sole durable record of admitted events.
3. **Worker Consumption:** `server/cmd/worker/main.go` shall run `RunInboxWorker` (polling `ClaimPendingInboxEvents` with per-claim lease fencing) as the authoritative event-processing path, eliminating dual-path races with the legacy Valkey event consumer.

## Required Approval
- **Owner:** Project Owner / Architecture Owner
- **Impact:** `server/cmd/worker/main.go`, `server/internal/db/inbox.go`, `server/cmd/worker/inbox_processor.go`
