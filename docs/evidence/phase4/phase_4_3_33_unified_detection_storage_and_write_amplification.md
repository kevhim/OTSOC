# Phase 4.3.33 — Unified Detection Storage & Write-Amplification Qualification

**Date:** December 22, 2026  
**Branch:** `feature/phase-4-rules-governor-completion`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Summary of Changes

- Unified single-event (`Evaluate`) and batch (`EvaluateBatch`) V2 scan-status storage in `agent/internal/detection/engine.go` (`persistScanStatus`, lines 790–802) so that clean scan statuses (`FindingsCount == 0 && len(Errors) == 0`) are routed to `StoreScanRange` when `experimentalV2Ranges` is `true`.
- All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).

---

## 2. Controlled 120s Benchmark Results (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `otsoc-linux-yarax:v1.20.0`)

Artifacts saved in `scratch/p33_ab/`:

| Case | Mode | Duration (s) | Committed | Commits | Total Write (MB) | B / Event | Avg WIO (KB/s) | `SSIns` | `SSAck` | Decision J |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `v2_a` | `mode_a_http200` | 125.1 | 12,000 | 2,192 | 141.45 | 11,788 | 1,130.61 | 5,165 | 5,165 | **FAIL** |
| `v2_c` | `mode_c_http404` | 120.2 | 12,000 | 2,200 | 132.79 | 11,066 | 1,105.10 | 5,168 | 0 | **FAIL** |

---

## 3. Remaining Write-Amplification Blockers

Even with unified `persistScanStatus` and `EvaluateBatch` V2 range routing active, both `v2_a` (`1,130.61 KB/s`) and `v2_c` (`1,105.10 KB/s`) remain **> 2.2× above the `500,000 B/s` (`500 KB/s`) Decision J ceiling** due to:

1. **`events` table churn:** `12,000` inserts + `12,600` deletes + 4 indexes per 120s run.
2. **`detection_sequence_states`:** `17,561+` writes per 120s run.
