# Phase 12 — Resilience / Pilot Plan

## 1. Objective
Qualify platform resilience under controlled failure-injection scenarios (outages, restarts, queue backpressure, degraded dependencies) and establish a controlled, non-production-OT pilot architecture per `docs/implementation/roadmap.md` (`Phase 12 — Resilience / Pilot`).

## 2. Resilience Assessment

### A. OTSensor Resilience
- **SQLite persistence & local buffering:** *Implemented and verified* (`agent/internal/otsensor/`, Phase 6 `TestDurability_CrashAfterSQLiteBeforeCheckpoint_SafeReplay`).
- **Forwarding retries, backpressure & replay after outage:** *Implemented and verified* (mTLS forwarder, queue-full checkpoint preservation, API outage replay).
- **Process restart & malformed event handling:** *Implemented and verified* (partial-line, rotation, strict timestamp parsing).
- **Disk exhaustion behavior:** *Implemented but not qualified* under live OT sensor load.

### B. API Resilience
- **TLS/mTLS failure behavior:** *Implemented and verified* (`TestProductionMTLSAndPostgresAuth`, missing-cert rejection).
- **API outage recovery, DB-outage request handling, readiness/health checks, graceful shutdown:** *Implemented but not qualified* under sustained failure injection.

### C. Worker Resilience
- **Inbox claiming, retry behavior, transaction rollback, duplicate processing:** *Implemented and verified* (`ClaimPendingInboxEvents`, `ProcessInboxItem`, `RetryInboxEvent`, idempotent enrichment).
- **Worker restart, stuck-event handling, queue backlog visibility:** *Implemented but not qualified* under live kill/restart injection.

### D. Database Resilience
- **Migration safety & persistent-data integrity:** *Implemented and verified* (migrations `001`–`012`, tenant-scoped constraints).
- **PostgreSQL restart, connection/transaction recovery, backup/restore:** *Implemented but not qualified* as an automated Phase 12 drill.

### E. Message / Queue Resilience
- **Inbox durability & backpressure:** *Implemented and verified* (`ingestion_inbox` lease/retry state).
- **Valkey interruption & recovery:** *Implemented but not qualified* under live Valkey stop/start.

### F. Intelligence Resilience
- **Expired intelligence, duplicate enrichment prevention:** *Implemented and verified* (`TestEnrichIntelligenceTx_MatchExpiryIdempotencyAndIsolation`).
- **Continued operation when intelligence is unavailable / lookup failures:** *Implemented but not qualified* under fault injection.

### G. Dashboard Resilience
- **Empty results, expired/unauthenticated state:** *Implemented and verified* (`401`/`403` handling, Playwright error-state & live-data tests).
- **Backend/IdP outage, slow API, reconnection without stale state:** *Implemented but not qualified* under live outage injection.

### H. Operational Observability
- **Sensor health & logs:** *Implemented and verified* (`agent/internal/otsensor/health.go`).
- **Unified queue depth, worker status, API health, DB connectivity, disk usage:** *Missing* consolidated operator runbook/health summary.

## 3. Controlled Pilot Boundaries & Security Prerequisites
- **Pilot Environment:** Isolated lab or authorized non-production OT mirror/SPAN segment only. **No automatic authorization to connect to real production OT networks.**
- **Supported Protocols:** Passive Modbus TCP (`5020/tcp` lab, `502/tcp` SPAN), Zeek, Suricata EVE.
- **Network Segmentation & Tenant Isolation:** Dedicated `ot-tenant` / pilot tenant; `internal: true` / air-gapped SPAN; mTLS + OIDC `PermEventsRead` enforced server-side.
- **Production Security Prerequisites (Phase 9 Conditions Preserved):**
  - `P9-F03`: Least-privilege PostgreSQL role separation.
  - `P9-F04`: Automated/documented certificate rotation and revocation.
  - Supply-chain scans: `govulncheck`, `pip-audit`, and `trivy` verified.
  - Separate production OIDC IdP from local `otsoc-dev` Keycloak.

## 4. Phase 12 Milestones
- **P12.1 — Failure-Injection & Recovery Qualification:**
  - *Objective:* Execute measurable outage/restart drills (API stop/start, Worker kill/restart, PostgreSQL/Valkey restart, sensor disk-quota boundary).
  - *Reuse:* `agent/internal/otsensor`, `server/cmd/api`, `server/cmd/worker`, `ingestion_inbox`.
  - *Acceptance:* Zero event loss, zero duplicate matches, bounded recovery time.
- **P12.2 — Operational Observability & Health Runbook:**
  - *Objective:* Expose/verify unified health, queue-depth, and backup/restore procedures.
  - *Acceptance:* Documented backup/restore drill and health check verification.
- **P12.3 — Controlled Pilot Readiness & Sign-Off:**
  - *Objective:* Validate pilot checklist, rollback procedure, and incident-response handoff.
  - *Acceptance:* Signed pilot readiness report with Phase 9 prerequisites explicitly gated.
