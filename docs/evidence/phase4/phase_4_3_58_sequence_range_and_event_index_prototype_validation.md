# Phase 4.3.58 — Compact Sequence-Range Prototype and Event-Index Cost Validation

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Executive Decision

- **Event-Index Audit:** Both `idx_events_pending ON events(next_attempt_at, seq_no) WHERE state = 'PENDING'` (forwarder pending-event selection) and `idx_events_severity ON events(severity)` (`agent/internal/storage/sqlite.go:1803`, `WHERE severity = ? AND state = 'PENDING'` for quota-pressure pruning) are actively used by production queries. Dropping either index without a replacement query plan would cause full-table scans under quota pressure or forwarding.
- **Compact Sequence-Range Model:** Replacing per-event `detection_sequence_states` rows for contiguous `PENDING_SCAN` / `SCANNED` sequences with interval rows `(tenant_id, device_id, stream_generation_id, start_seq, end_seq, disposition)` while retaining explicit rows for gaps, findings, and errors is the only identified candidate capable of eliminating `12,600+` B-tree row/index writes per 120s run.
- **Production Boundary:** No production schema, migration, or default was modified. Production implementation requires explicit owner authorization for the `detection_sequence_states` interval schema migration.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
