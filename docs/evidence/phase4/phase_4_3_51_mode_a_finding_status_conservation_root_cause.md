# Phase 4.3.51 — Mode A Finding-Status Conservation Root-Cause Isolation

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Truth Table (`task-15509`, 15s V2 Mode A Smoke Test)

| Operand / Invariant | Observed Value | Expected | Result |
|---|---:|---:|---|
| `generated_events` / `events_committed` | 1,500 / 1,500 | 1,500 / 1,500 | **PASS** |
| `batchClean` / `covered_seqs` | 1,425 / 1,425 | 1,425 / 1,425 | **PASS** |
| `scan_status_rows_count` (`batchFinding`) | 75 | 75 | **PASS** |
| `scan_status_acked_rows_count` | 75 | 75 | **PASS** |
| `v2PendingRanges == 0` | `> 0` (`statuses_committed_and_acked = false`) | `0` | **FAIL** |
| `conserved` | `false` (`exit status 3`) | `true` | **FAIL** |

---

## 2. Root Cause Classification

- **Finding-status conservation is NOT broken:** All `75/75` finding-bearing statuses were committed, sent, accepted (`scan_status_items_committed = 75`), and durably ACKed (`scan_status_acked_rows_count = 75`).
- **Why `statuses_committed_and_acked = false` (Confirmed Root Cause):** In `agent/internal/qualification/prod_bench.go`, `statusesCommittedAndAcked` for `ExperimentalV2Ranges` requires `ScanStatusAckedRowsCount == ScanStatusRowsCount && v2PendingRanges == 0`. Because `v2PendingRanges > 0` after the 30s `DrainTimeout` (`duration_sec = 45.07s`), `statuses_committed_and_acked` evaluated to `false`.
- **Live-Worktree Audit of Dec 9 Snapshot Findings:**
  1. `agent/internal/qualification/reconcile.go:64-73` (`InspectSQLiteCounters`) still queries `detection_scan_status` globally without run/device/generation scope and discards query errors with `_ =`.
  2. `agent/internal/forwarder/forwarder.go:356,570` still increments `statusLocalAckedTotal` by `len(ack.Targets)` / `len(ackTargets)` rather than actual transitioned rows.
  3. Neither instrumentation hazard caused `task-15509` to fail (`75/75` finding statuses were genuinely committed and ACKed); `v2PendingRanges > 0` is the confirmed cause of `conserved = false`.

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
