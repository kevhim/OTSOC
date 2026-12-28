# Phase 4.3.46 — Serialized V2 Persistence, Busy Recovery & Exact Sequence Conservation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Changes & Verification

1. **`retryScanRangeOnBusy` (`agent/internal/storage/scan_ranges.go`):** Extended bounded `SQLITE_BUSY` / `database is locked` retry protection to `StoreScanRanges` in addition to `StoreScanRange`.
2. **Docker DNS Resolution:** Passing `--dns 8.8.8.8` resolved the transient Docker DNS failure (`lookup storage.googleapis.com: no such host`).
3. **Storage Race Test (`task-15442`):** `go test -race ./agent/internal/storage/... -run TestScanRange` exited with code 0.
4. **15s V2 Mode A Smoke Test (`task-15446`):**
   - `range_rows = 243`, **`covered_seqs = 1,425 == batchClean = 1,425`**, `batchFinding = 75`, `rangeFallback = 0`, `scan_status_rows_count = 75`, `scan_status_acked_rows_count = 75`, `total_write_bytes = 17.15 MB` (`11,430.57 B/event`).
   - Exact storage conservation (`1,425 + 75 = 1,500`) is restored.
5. **Formatting:** `gofmt -w agent/internal/storage/scan_ranges.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
