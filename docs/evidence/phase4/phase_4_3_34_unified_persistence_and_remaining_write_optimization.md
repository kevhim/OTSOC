# Phase 4.3.34 — Unified V2 Persistence, Residual Write Reconciliation, and Hot-Path Audit

**Date:** December 22, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Unified V2 Persistence Audit & Fix

- **Root Cause of `~5,165` `SSIns`:** In `agent/internal/detection/engine.go`, `EvaluateBatch` had a zero-findings path (line 689) that called `sStore.StoreScanStatusBatch(ctx, statusRecs)` unconditionally without checking `e.experimentalV2Ranges.Load()`. Every batch with 0 findings bypassed `StoreScanRange` and inserted individual `detection_scan_status` rows.
- **Fixes Applied:**
  1. Added `e.experimentalV2Ranges.Load()` filtering to the zero-findings `EvaluateBatch` path (`engine.go`) so clean statuses route to `StoreScanRange` using `ent.ev.SeqNo`.
  2. Updated `StoreDetectionBatch` (`engine.go`) to pass `ent.ev.SeqNo` instead of `uint64(idx + 1)` to `StoreScanRange`.
  3. Added `V2Diagnostics` atomic counters (`SingleClean`, `BatchClean`, `SingleFinding`, `BatchFinding`, `SingleError`, `BatchError`, `RangeFallback`) to `Engine` and logged them in `agent/internal/qualification/prod_bench.go`.

---

## 2. Event Deletions (`12,600`) & Sequence-State Writes (`13,202–13,207`)

- **`EventDeletes = 12,600`:** `EventDeletes` in `group_writer.go` counts non-empty `eventID`s passed to `removeEventsFastInTx`. In a 12,000-event run with 5% findings, `12,000` ingested events + `600` finding events = `12,600` events deleted.
- **`SequenceLedgerWrites = 13,202–13,207`:** `12,600` `insertSeqState` inserts (`12,000` ingested + `600` findings) + `602–607` `markSeqScanned` updates (one per `ScanStatusInserts`).

---

## 3. Updated 120s Qualification Results (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `otsoc-linux-yarax:v1.20.0`)

Artifacts saved in `scratch/p34_ab/`:

| Case | Mode | Duration (s) | Committed | Commits | Total Write (MB) | B / Event | Avg WIO (KB/s) | Max 60s Rolling WIO (B/s) | `SSIns` | `SSAck` | `range_rows` | Decision J |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `v2_a` | `mode_a_http200` | 150.17 | 12,000 | 1,739 | 313.60 | 26,133 | 2,088.23 | 2,787,532.80 | 607 | 607 | 11,348 | **FAIL** |
| `v2_c` | `mode_c_http404` | 120.62 | 12,000 | 1,706 | 310.53 | 25,878 | 2,574.41 | 2,749,849.55 | 602 | 0 | 11,320 | **FAIL** |

---

## 4. Remaining Blockers & Production Defaults

- **Why WIO increased:** Routing all `11,400` clean events to individual `StoreScanRange(seq, seq)` calls without contiguous range coalescing created `11,320–11,348` separate `detection_scan_ranges` rows and `135–137` WAL checkpoints. Coalescing contiguous clean sequences per batch into a single `StoreScanRange(startSeq, endSeq)` call is the next required optimization.
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
