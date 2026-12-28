# Phase 4.3.44 — Missing Clean Sequence Recovery & V2 ACK Conservation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Audit of `InspectExperimentalScanRangeCoverage`, `AckScanRangeInterval`, and `StoreScanRange`

1. **`InspectExperimentalScanRangeCoverage` (`agent/internal/storage/scan_ranges.go:164-171`):** Queries `SELECT COUNT(*), COALESCE(SUM(end_seq - start_seq + 1), 0) FROM detection_scan_ranges` across all rows (`status_acked = 0` and `status_acked = 1`).
2. **`AckScanRangeInterval` (`agent/internal/storage/scan_ranges.go:121-162`):** Deletes the pending row `(tenant_id, device_id, stream_generation_id, origStart)` and inserts up to 3 rows: unacked prefix (`status_acked=0`), accepted interval (`status_acked=1`), and unacked suffix (`status_acked=0`).
3. **Root Cause of `796` Missing Clean Sequences (`10,604` vs `11,400`):**
   - `StoreScanRange` executes `s.db.ExecContext(...)` directly on `s.db`, bypassing `SQLiteGroupWriter`.
   - In `agent/internal/detection/engine.go:538` (`StoreDetectionBatch` branch), `_ = rs.StoreScanRange(...)` silently ignored errors (such as `SQLITE_BUSY` contention with `SQLiteGroupWriter`).

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
