# Phase 4.3.35 — Atomic Bulk Range Coalescing & Candidate B Requalification

**Date:** December 22, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Summary of Changes

- **Contiguous Clean-Sequence Coalescing (`agent/internal/detection/engine.go`):** Added `coalesceCleanRanges(cleanEvs []*events.CanonicalEvent)` to sort, deduplicate, and group eligible clean sequences by `(TenantID, DeviceID, StreamGenerationID)` into maximal contiguous intervals `[startSeq, endSeq]` without crossing gaps or finding/error sequences. Wired into both `EvaluateBatch` paths (with findings and zero-findings).
- **Atomic Bulk Range API (`agent/internal/storage/scan_ranges.go`):** Added `StoreScanRanges(ctx context.Context, ranges []ScanRangeRecord) error` to validate and persist a batch of ranges inside a single SQLite transaction.

---

## 2. Updated 120s Qualification Results (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `otsoc-linux-yarax:v1.20.0`)

Artifacts saved in `scratch/p35_ab/`:

| Case | Mode | Duration (s) | Committed | Commits | Total Write (MB) | B / Event | Avg WIO (KB/s) | Max 60s Rolling WIO (B/s) | `SSIns` | `SSAck` | `range_rows` | `covered_seqs` | Decision J |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `v2_a` | `mode_a_http200` | 150.16 | 12,000 | 1,841 | 177.84 | 14,820 | 1,184.31 | 1,610,205.61 | 600 | 600 | 1,519 | 11,400 | **FAIL** |
| `v2_c` | `mode_c_http404` | 120.72 | 12,000 | 1,801 | 176.10 | 14,675 | 1,458.77 | 1,606,041.60 | 600 | 0 | 1,476 | 11,398 | **FAIL** |

---

## 3. Remaining Blockers & Production Defaults

- **Compression achieved:** `range_rows` dropped from `11,320–11,348` to `1,476–1,519` (~7.5×–7.7× compression), and `total_write_bytes` dropped from `310.53–313.60 MB` to `176.10–177.84 MB` (-43.3%).
- **Decision J still FAIL:** Both `v2_a` (`1,610,205.61 B/s`) and `v2_c` (`1,606,041.60 B/s`) remain **> 3.2× above `500,000 B/s`**, driven by `events` table churn (`12,000` inserts + `12,600` deletes + 4 indexes) and `detection_sequence_states` (`13,200` writes).
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
