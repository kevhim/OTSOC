# Phase 4.3.41 — V2 Conservation Validation & SQLite Page-Reuse Proof

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Root Cause of `task-15352` (`D_v2_full`) Exit Code 1 & Fix

- **Root Cause:** In `agent/internal/qualification/prod_bench.go:681`, `db.GetPendingScanRanges(ctx, 1)` was called after `db.CloseWithContext(ctx)` had already closed `db`, causing a nil-DB panic (`exit status 2`).
- **Fix:** Moved `db.GetPendingScanRanges(ctx, 1)` before `db.CloseWithContext(ctx)` (alongside `InspectExperimentalScanRangeCoverage`).
- **Formatting:** `gofmt -w agent/internal/qualification/prod_bench.go; gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
