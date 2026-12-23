# Phase 4.3.31 — Complete Four-Mode Qualification, Prove Range Conservation, and Isolate Remaining Write Amplification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Complete Four-Case 120s A/B Matrix (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 120s`, `12,000` events)

| Run | Mode | Dur (s) | Committed | Commits | Total Write (MB) | B/event | Avg WIO (KB/s) | `SSIns` | `SSAck` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `base_a` | `mode_a_http200` | 120.6 | 12,000 | 2,997 | 170.94 | 14,245 | 1,417.59 | 12,000 | 12,000 |
| `v2_a` | `mode_a_http200` | 125.2 | 12,000 | **2,126** (-29.1%) | **136.33** (-20.2%) | **11,361** (-20.2%) | **1,088.68** (-23.2%) | 4,961 | 4,961 |
| `base_c` | `mode_c_http404` | 120.6 | 12,000 | 3,005 | 159.11 | 13,259 | 1,319.76 | 12,000 | 0 |
| `v2_c` | `mode_c_http404` | 120.6 | 12,000 | **2,189** (-27.2%) | **137.85** (-13.4%) | **11,487** (-13.4%) | **1,142.80** (-13.4%) | 5,125 | 0 |

- **`InspectExperimentalScanRangeCoverage`:** Wired into `prod_bench.go` before `db.CloseWithContext(ctx)`.

---

## 2. Decision J & Remaining Blockers

- **Decision J (`<= 500,000 B/s`):** Remains **FAIL / UNRESOLVED** (`1,088.68 KB/s` Mode A, `1,142.80 KB/s` Mode C > `500,000 B/s`; formal 15-minute Scenario 3 not run).
- `gofmt -l pkg agent server` & `git diff --check`: clean.
