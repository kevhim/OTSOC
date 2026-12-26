# Phase 4.3.38 — Ingestion Write Floor, Non-Monotonic Ablation Analysis & Storage Audit

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Explanation of Non-Monotonic Ablation Results (`p37_ablation`)

| Case | `ckpt` | `wal_grown` (B) | `db_grown` (B) | `total_write_bytes` (MB) | `conserved` |
|---|---:|---:|---:|---:|---|
| `1_store_only` | 0 | 12,447,096 | 2,612,224 | 26.73 | `True` |
| `2_store_fwd_rm` | 0 | 12,432,424 | 753,664 | 21.58 | `True` |
| `3_v2_defer_rm` | 21 | 1,021,800 | 5,149,696 | 49.30 | `False` |
| `4_v2_full` | 17 | 1,033,328 | 1,403,904 | 35.61 | `False` |

- **Why `1_store_only` > `2_store_fwd_rm` and `3_v2_defer_rm` > `4_v2_full`:** When `events` are NOT deleted during the active run (`1_store_only`, `3_v2_defer_rm`), the `events` table and its 4 indexes grow monotonically (`db_grown = 2.61 MB` and `5.15 MB`), causing more B-tree page splits and checkpointed DB writes than when `events` are deleted continuously (`db_grown = 0.75 MB` and `1.40 MB`) and B-tree pages are reused in-place.
- **Why `3_v2_defer_rm` and `4_v2_full` took ~60s:** Both 30s V2 Mode A runs spun for the `30s` `DrainTimeout` (`30s + 30s = 60s`) because `conserved` was `False` (exit code 1).

---

## 2. Ingestion-Only Write Floor & Production Defaults

- **Ingestion-only floor (`1_store_only`):** `8,911.53 B/event` (`890.25 KB/s` avg at 100 EPS), which is **1.78× above `500,000 B/s`**.
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
