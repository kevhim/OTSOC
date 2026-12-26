# Phase 4.3.52 — V2 Clean-Range Drain Backlog & Scheduler Qualification

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Root Cause of Pending-Range Backlog & Fix

- **Root Cause:** In `agent/internal/forwarder/forwarder.go:295-299`, `f.processPendingScanRanges(ctx)` was placed inside the `else` (`!hasCoordStore`) branch. When `SQLiteGroupWriter` was enabled (`hasCoordStore == true`), `processPendingScanRanges` was **never called**, leaving all clean ranges pending in `detection_scan_ranges`.
- **Fix:** Moved `if f.experimentalV2Ranges.Load() { f.processPendingScanRanges(ctx) }` outside the `if hasCoordStore ... else ...` block so it executes in both modes.
- **Formatting:** `gofmt -w agent/internal/forwarder/forwarder.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Fresh 15s V2 Mode A Smoke Test (`task-15567`, `GOPROXY=off`)

- **Exit code:** **`0`**
- **Duration:** **`15.54s`** (no 30s `DrainTimeout`)
- **Events:** `1,500` generated / `1,500` committed
- **Clean ranges:** `range_rows = 236`, `covered_seqs = 1,425 == batchClean = 1,425`, `rangeFallback = 0`
- **Finding statuses:** `75` committed / `75` ACKed (`scan_status_acked_rows_count = 75/75`)
- **`statuses_committed_and_acked`:** **`true`**
- **`conserved`:** **`true`**
- **Process writes:** `19.03 MB` (`12,683.95 B/event`, `1,223.96 KB/s` avg; 15s smoke test does not satisfy 60s rolling Decision J).

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
