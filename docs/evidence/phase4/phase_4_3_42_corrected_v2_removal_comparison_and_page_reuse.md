# Phase 4.3.42 — Post-Close Inspection Repair Validation & Corrected V2 C/D Qualification

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Shutdown-Order Repair Validation

- Moving `db.GetPendingScanRanges(ctx, 1)` before `db.CloseWithContext(ctx)` in `agent/internal/qualification/prod_bench.go` eliminated the nil-DB panic (`exit status 2`).
- Both `C_v2_defer_rm` and `D_v2_full` completed cleanly and emitted full JSON results.

---

## 2. Fresh Corrected 120s V2 C/D Comparison (`100 EPS × 120s`, `--cpus=2 --memory=2g`)

Artifacts saved in `scratch/p42_cd/`:

| Case | Duration (s) | Committed | Findings | `SSIns` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | `conserved` |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `C_v2_defer_rm` | 150.43 | 12,000 | 600 | 600 | 249.16 | 20,763.31 | 2,258,056.66 | `False` |
| `D_v2_full` | 150.60 | 12,000 | 600 | 600 | 162.91 | 13,575.85 | 1,428,548.32 | `False` |

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
