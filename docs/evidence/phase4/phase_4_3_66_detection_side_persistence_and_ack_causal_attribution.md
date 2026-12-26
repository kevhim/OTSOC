# Phase 4.3.66 — Detection-Side Persistence and ACK Write-I/O Causal Attribution

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Quantitative Reference Summary (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Variant | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Remaining Gap vs `500,000 B/s` |
|---|---|---:|---:|---:|---:|
| `store_fwd_rm_compact` (`-skip-detection`, 4.3.65) | `true` | 47.03 | 3,918.85 | 394,103.44 | Diagnostic-only (detection skipped) |
| Full Mode C Compact (`v2_c_compact`, 4.3.63) | `true` | 91.29 | 7,607.30 | 789,981.85 | +289,981.85 B/s (36.71%) |
| Full Mode A Compact (`v2_a_compact`, 4.3.62) | `true` | 107.91 | 8,992.43 | 932,317.82 | +432,317.82 B/s (46.37%) |

---

## 2. Detection-Side & ACK Write-Path Inventory

1. **`detection_scan_ranges` (2 indexes):** `StoreScanRange` currently executes directly on `s.db.ExecContext` outside `SQLiteGroupWriter`, generating separate auto-commit transactions per coalesced interval (`~1,440` rows per 120s run).
2. **`AckScanRangeInterval` (Mode A):** Executes `DELETE` + up to 3 `INSERT`s on `detection_scan_ranges` directly on `s.db.BeginTx` outside `SQLiteGroupWriter`, contributing to the `+16.62 MB` / `+142,335.97 B/s` Mode A vs Mode C difference.
3. **`detection_scan_status` (4 indexes) & `finding_evidence_refs` (2 indexes):** Persisted for the `600` finding-bearing events (`5%` of `12,000`) via `StoreDetectionBatch`, plus `600` Mode A ACK updates.

---

## 3. Ranked Production-Safe Optimization Candidates

1. **Rank 1 — Batch `StoreScanRanges` & `AckScanRangeInterval` through `SQLiteGroupWriter`:** Eliminates separate auto-commit transactions for `detection_scan_ranges` inserts and Mode A ACK splits, coalescing them into existing `SQLiteGroupWriter` commits. Preserves all durability, gap, and ACK invariants.
2. **Rank 2 — Cross-batch `detection_scan_ranges` coalescing:** Extend pending-range intervals in-memory/in-batch before flushing to reduce `detection_scan_ranges` row/index churn.

---

## 4. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
