# Phase 4.3.74 — ADR-0005 Compatibility Review and Durable Inbox Architecture Decision

**Status:** ARCHITECTURE REVIEW COMPLETE — PENDING OWNER APPROVAL  
**Phase 4:** OPEN | **Phase 5:** NOT STARTED | **Decision J:** FAIL / UNRESOLVED | **Formal Scenario 3:** NOT RUN  
**Remote Multi-Tenant Deployment:** **PROHIBITED** until agent authentication, server-derived tenant authorization, and TLS/mTLS are implemented and verified.

## 1. Executive Summary
- **ADR-0005 (`0005-valkey-event-bus.md`):** Selects Valkey Streams as the event bus for transport and processing queues, noting it *"Requires persistence configuration and recovery testing for Valkey to prevent data loss."* It does **not** explicitly prohibit PostgreSQL inbox polling, because it assumed Valkey persistence would suffice.
- **Current Implementation Gap:** `server/cmd/api/main.go:52` already wires `NewDurableIngestHandler(db.NewPGInboxAdmitter(dbpool), producer)` (PostgreSQL `ingestion_inbox` first), whereas `server/cmd/worker/main.go:48-51` still runs only the legacy Valkey `queue.NewConsumer` and `queue.NewScanStatusConsumer` and never invokes `ProcessInboxItem` (`server/cmd/worker/inbox_processor.go`).
- **Recommendation:** **Option A — PostgreSQL-authoritative durable inbox** with Valkey as an optional notification accelerator, accompanied by an **ADR-0005 amendment** (`adr_0005_durable_inbox_amendment_proposal.md`).

## 2. Option A / B / C Comparison
- **Option A (Recommended — PostgreSQL-authoritative durable inbox):** PostgreSQL `ingestion_inbox` is the single source of truth for admitted events; `RunInboxWorker` polls/claims via `FOR UPDATE SKIP LOCKED` with per-claim lease fencing; Valkey accelerates notification but is non-authoritative. Zero event loss on Valkey restart/loss; atomic `events` + `ingestion_inbox.state = 'completed'` commit.
- **Option B (Valkey-authoritative per ADR-0005):** Requires `appendfsync always` (severe write-latency penalty) and still cannot atomically coordinate `events` + `server_event_dlq` without dual-write divergence.
- **Option C (Hybrid dual-authoritative):** Adds complexity without benefit over Option A.

## 3. Event-Conservation Contract
Every admitted `(tenant_id, event_id)` in `ingestion_inbox` must have mutually exclusive state transitions (`pending` -> `processing` -> `completed` | `dead_lettered`), with `completed` committed atomically alongside `events` insertion and `dead_lettered` committed atomically alongside `server_event_dlq` insertion.

## 4. Decision Ownership & Next Gate
- **Decision Owner:** Project Owner / Architecture Owner (pending explicit approval).
- **No source code, migrations, or production worker wiring was modified in this review.**
