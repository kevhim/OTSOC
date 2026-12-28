# Phase 4.3.43 — V2 Conservation Root Cause & Event-Removal Validation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Exact Root Cause of `conserved=false` & `150.60s` Drain in `p42_cd`

From `scratch/p42_cd/D_v2_full.json` and `D_v2_full.stderr.log`:
- `pending_source_events_count = 0`, `pending_findings_count = 0`
- `scan_status_rows_count = 600`, `scan_status_acked_rows_count = 600` (all 600 finding statuses were durably ACKed)
- **`statuses_committed_and_acked = false`** and **`duration_sec = 150.60s`** (`30s` `DrainTimeout` hit) because `v2PendingRanges > 0` (`GetPendingScanRanges(ctx, 1)` remained non-empty).
- **`covered_seqs = 10,604`** (`batchClean = 11,400`, `range_rows = 1,187`), so `600 + 10,604 = 11,204 < 12,000`, which also failed the V2 storage coverage check.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
