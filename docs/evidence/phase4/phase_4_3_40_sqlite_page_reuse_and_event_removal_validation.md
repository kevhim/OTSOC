# Phase 4.3.40 — SQLite Page Reuse, V2 Conservation Repair & Event-Removal Validation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. V2 Conservation & Drain Repair

- **Root Cause:** In `agent/internal/qualification/prod_bench.go`, `statusesCommittedAndAcked` checked `counters.ScanStatusAckedRowsCount == int64(ingAcc.CommittedTotal)` (`600 == 12,000`), which was always `false` in V2 Mode A and forced `conserved = false`.
- **Fix:** Updated `statusesCommittedAndAcked` for `cfg.ExperimentalV2Ranges` to check `counters.ScanStatusAckedRowsCount == counters.ScanStatusRowsCount && v2PendingRanges == 0`.
- **Formatting:** `gofmt -w agent/internal/qualification/prod_bench.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
