# Phase 4.3.36 — Range Correctness, Drain Lifecycle, and Write-Amplification Audit

**Date:** December 22, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Root Causes Identified

1. **Mode A 30s Drain Delay & `conserved=false`:** In `agent/internal/qualification/prod_bench.go`, the drain loop waited for `counters.ScanStatusAckedRowsCount >= int64(generated)` (`12,000`), which is impossible in V2 because only finding-bearing statuses (`600`) are stored in `detection_scan_status`. Mode A therefore spun for the full `30s` `DrainTimeout` (`150.16s` total) and exited with `conserved=false` (exit code 3/1). Updated the drain loop for `cfg.ExperimentalV2Ranges` to check `len(pendingRanges) == 0 && counters.ScanStatusAckedRowsCount >= counters.ScanStatusRowsCount`.
2. **Race Test (`task-15212`):** `go test -race ./agent/internal/storage/... -run TestScanRange` exited with code 0.
3. **Remaining Write Amplification:** Even with `coalesceCleanRanges` reducing `range_rows` to `1,476–1,519` (from `11,320–11,348`), `events` table churn (`12,000` inserts + `12,600` deletes + 4 indexes) and `detection_sequence_states` (`13,200` writes) keep rolling 60s WIO at `~1.61 MB/s` (**> 3.2× above `500,000 B/s`**).

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
