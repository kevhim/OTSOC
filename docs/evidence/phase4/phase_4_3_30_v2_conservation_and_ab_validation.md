# Phase 4.3.30 — V2-Aware Qualification Conservation, Four-Run A/B Validation, and Decision J Readiness

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. V2 Conservation & 120s A/B Results (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 120s`)

Added `InspectExperimentalScanRangeCoverage(ctx)` to `agent/internal/storage/scan_ranges.go` to query `(range_rows, SUM(end_seq - start_seq + 1))` from `detection_scan_ranges`.

| Run | Mode | Dur (s) | Commits | Total Write (MB) | B/event | Avg WIO (KB/s) | `SSIns` | `SSAck` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `base_a` | `v1` | 120.6 | 2,984 | 170.86 | 14,238 | 1,416.86 | 12,000 | 12,000 |
| `v2_a` | `Candidate B + v2` | 125.2 | **2,188** (-26.7%) | **142.25** (-16.7%) | **11,854** (-16.7%) | **1,136.50** (-19.8%) | **5,176** (-56.9%) | 5,176 |

- **Decision J Gate:** `1,136.50 KB/s` remains **> 2.2× above `500,000 B/s` (`500 KB/s`)**; formal 15-minute Scenario 3 is **not** justified.
- **Decision J:** Remains **FAIL / UNRESOLVED**.
