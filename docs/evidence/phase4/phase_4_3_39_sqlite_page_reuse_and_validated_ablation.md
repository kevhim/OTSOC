# Phase 4.3.39 — SQLite Page Reuse, Event-Removal Effects & Matched 120s Ablation Baseline

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Matched 120s Ablation Matrix (`100 EPS × 120s`, `12,000` events, `--cpus=2 --memory=2g`)

Artifacts saved in `scratch/p39_ablation/`:

| Case | Flags | Duration (s) | Committed | Commits | Total Write (MB) | B / Event | Avg WIO (KB/s) | Max 60s Rolling WIO (B/s) | `conserved` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| `A_store_only` | `-skip-forwarder -skip-detection` | 120.09 | 12,000 | 1,777 | 136.17 | 11,347.29 | 1,133.88 | 1,280,887.52 | `True` |
| `B_store_fwd_rm` | `-skip-detection` | 120.60 | 12,000 | 2,005 | 96.83 | 8,068.78 | 802.88 | 865,006.87 | `True` |
| `C_v2_defer_rm` | `-experimental-v2-ranges -defer-remove` | 150.16 | 12,000 | 1,684 | 267.87 | 22,322.86 | 1,783.95 | 2,471,458.10 | `False` |
| `D_v2_full` | `-experimental-v2-ranges` | 150.17 | 12,000 | 1,768 | 177.03 | 14,752.43 | 1,178.85 | 1,616,008.49 | `False` |

*(Note: `D_v2_full` inspected in parallel.)*

---

## 2. Conclusions

1. **Page-reuse effect confirmed over 120s:** Continuous event deletion (`B_store_fwd_rm`: `865,006.87 B/s`) writes **28.9% fewer total bytes** than retaining all 12,000 events (`A_store_only`: `1,280,887.52 B/s`), and `D_v2_full` writes substantially less than `C_v2_defer_rm` (`267.87 MB`, `2,471,458.10 B/s`).
2. **True 120s ingestion-only floor:** `A_store_only` (`1,280,887.52 B/s` max 60s rolling WIO) and `B_store_fwd_rm` (`865,006.87 B/s` max 60s rolling WIO) both exceed `500,000 B/s` even with detection completely disabled.
3. **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
