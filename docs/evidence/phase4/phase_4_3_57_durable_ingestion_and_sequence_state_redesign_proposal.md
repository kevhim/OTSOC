# Phase 4.3.57 — Durable Ingestion and Sequence-State Redesign Proposal

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Executive Decision

- **Current Gap:** At `100 EPS × 120s` (`--cpus=2 --memory=2g`), Mode A measures `1,689,873.08 B/s` (baseline) and `1,567,880.49 B/s` (Candidate 3 `40ms/100ms`), and Mode C measures `1,596,142.95 B/s` (baseline) and `1,482,752.02 B/s` (Candidate 3), requiring a **66.28%–70.41% reduction** to reach `<= 500,000 B/s`.
- **Store-Only Floor:** `A_store_only` (Phase 4.3.39) measured `1,280,887.52 B/s` max 60s rolling WIO, proving that ingestion-side writes alone (`events` + `detection_sequence_states`) exceed `500,000 B/s` by **2.56×**.
- **Recommendation:** Request owner authorization for **Option 1 (Compact/Range-Based Sequence-State Ledger)** combined with **Option 2 (Reduced-Index `events` Staging)** behind an opt-in feature flag.

---

## 2. Verified Current Persistence Lifecycle & Write-Amplification Model

1. **Ingestion (`opStoreEvents`):** Inserts into `events` (maintaining 4 indexes: `PRIMARY KEY (event_id)`, `UNIQUE(device_id, seq_no)`, `idx_events_pending`, `idx_events_severity`) and inserts into `detection_sequence_states` (maintaining 2 indexes: `PRIMARY KEY`, `idx_detection_sequence_states_event`).
2. **Detection (`EvaluateBatch`):** For clean events (`~95%`), persists coalesced intervals into `detection_scan_ranges` (2 indexes). For finding-bearing events (`~5%`), inserts into `events` (finding event), `detection_scan_status` (4 indexes), and updates `detection_sequence_states` (`markSeqScanned`).
3. **Forwarding & Cleanup (`opForwarderBatch`):** Deletes forwarded `events` rows (`12,600` deletes per `12,000` ingested events + `600` findings) and updates `status_acked = 1` on `detection_scan_status` / splits `detection_scan_ranges`.

---

## 3. Ranked Architecture Alternatives

| Rank | Candidate Design | Mechanism | Est. Reduction | Durability / Risk | Owner Approval Required |
|---:|---|---|---:|---|---|
| **1** | **Compact Sequence-State Ranges** | Replace per-event `detection_sequence_states` rows for contiguous `PENDING_SCAN`/`SCANNED` sequences with interval rows, preserving explicit gap/finding/error rows | High (eliminates `12,600+` B-tree row/index writes per 120s) | Must preserve gap detection, out-of-order, and crash recovery | **Yes** (schema + ledger contract) |
| **2** | **Reduced-Index `events` Staging** | Defer or eliminate non-critical secondary index maintenance on `events` (`idx_events_severity` / `idx_events_pending`) | Medium | Must preserve forwarder query plan and uniqueness | **Yes** (schema + query plan) |
| **3** | **Group-Commit Linger (`40ms/100ms`)** | Coalesce more ops per commit | **7.10%–7.22%** (measured, insufficient) | Safe, but **Rejected** as standalone solution | Already tested |

---

## 4. Production Defaults & Rollback

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`). No production schema or code was modified in this phase.
