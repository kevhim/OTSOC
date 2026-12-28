# Phase 4.3.48 — ACK Persistence Serialization & Delivery Conservation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Changes Implemented

1. **`AckScanRangeInterval` Busy Retry (`agent/internal/storage/scan_ranges.go`):** Wrapped the atomic `AckScanRangeInterval` transaction in `retryScanRangeOnBusy(ctx, fn)` so transient `SQLITE_BUSY` / `database is locked` contention with `SQLiteGroupWriter` retries cleanly with bounded backoff.
2. **Forwarder ACK Error Handling (`agent/internal/forwarder/forwarder.go:1278`):** Replaced `_ = rs.AckScanRangeInterval(...)` in `processPendingScanRanges` with explicit error logging and `break` so failed ACK persistence is not silently ignored.
3. **Formatting:** `gofmt -w agent/internal/storage/scan_ranges.go agent/internal/forwarder/forwarder.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
