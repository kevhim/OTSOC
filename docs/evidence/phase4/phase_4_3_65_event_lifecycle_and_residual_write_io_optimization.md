# Phase 4.3.65 — Event Lifecycle, Scan-State & ACK Write-I/O Attribution

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Event Lifecycle Reconciliation (`12,000` Inserts vs `12,600` Deletes)

- `12,000` ingested events + `600` finding events (`5%` of `12,000`) = `12,600` rows inserted into `events` and deleted via `removeEventsFastInTx` after forwarding.
- `events` maintains 4 indexes: `PRIMARY KEY (event_id)`, `UNIQUE(device_id, seq_no)`, `idx_events_pending ON events(next_attempt_at, seq_no) WHERE state = 'PENDING'`, and `idx_events_severity ON events(severity)`.

---

## 2. Controlled 120s Ablation (`Store + Fwd + Remove` with Compact Sequence Ranges)

- **Artifact:** `scratch/p65_ab/store_fwd_rm_compact.json` (`task-15802`, `-skip-detection -experimental-compact-seq-ranges`, `100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`).
- **Result:** `duration_sec = 120.57s`, `events_committed = 12,000`, `commit_count = 1,969`, `conserved = true`, `total_write_bytes = 47.03 MB` (`3,918.85 B/event`), **`max_60s_rolling_write_io_bytes_per_sec = 394,103.44 B/s`** (below `500,000 B/s`).
- **Implication:** `events` (inserts + deletes + 4 indexes) + forwarding is `394,103.44 B/s`; the remaining `~395.9 KB/s` (Mode C) to `~538.2 KB/s` (Mode A) is driven by detection-side `detection_scan_ranges`, `detection_scan_status`, `finding_evidence_refs`, and Mode A ACK updates.

---

## 3. Top Two Optimization Candidates

1. **Compact `detection_scan_ranges` + `detection_scan_status` batching/coalescing:** Further coalesce clean-range writes across batches to reduce `detection_scan_ranges` + 2-index churn.
2. **Reduced `events` secondary-index churn:** Evaluate replacing `idx_events_severity` / `idx_events_pending` with a leaner forwarder/pruning lookup in an isolated prototype.

---

## 4. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
