# Phase 4.3.45 — Serialized Range Persistence & Exact Sequence Conservation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Changes Implemented

1. **`SQLITE_BUSY` Retry (`agent/internal/storage/scan_ranges.go`):** Added `retryScanRangeOnBusy(ctx, fn)` (bounded 8-attempt backoff) to `StoreScanRange` so transient `SQLITE_BUSY` / `database is locked` contention with `SQLiteGroupWriter` does not silently drop clean ranges.
2. **Error Propagation (`agent/internal/detection/engine.go:538`):** Replaced `_ = rs.StoreScanRange(...)` in `StoreDetectionBatch` with explicit error checking and `e.v2RangeFallback.Add(1)` accounting.
3. **Formatting:** `gofmt -w agent/internal/storage/scan_ranges.go agent/internal/detection/engine.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
