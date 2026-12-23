# Phase 4.3.28 — Candidate B Storage Elimination Proof, V2 Runtime Verification, and Performance Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Dual-Write Elimination (`agent/internal/detection/engine.go`)

- Updated `EvaluateBatch` in `agent/internal/detection/engine.go` so that when `ExperimentalV2Ranges` is `true`, clean `statusRecs` (`FindingsCount == 0 && len(Errors) == 0`) are **not** passed to `StoreDetectionBatch` (`detection_scan_status`), and instead are persisted **only** via `StoreScanRange` (`detection_scan_ranges`). Finding/error statuses remain in `StoreDetectionBatch`.

---

## 2. Controlled 120-Second A/B Benchmark (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 120s`, Mode A)

| Run | Mode | Dur (s) | Commits | Total Write (MB) | Avg WIO (KB/s) | `SSIns` | `SSAck` | Conserved |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `base_a` | `v1` | 120.6 | 2,995 | 170.92 | 1,417.47 | 12,000 | 12,000 | True |
| `v2_a` | `Candidate B + v2` | 150.2 | **2,176** (-27.3%) | **142.08** (-16.9%) | **946.14** (-33.3%) | **5,136** (-57.2%) | 5,136 | False (v1 row-count check) |

- **Key finding:** Candidate B + v2 reduced `AvgWIO` by **`-33.3%`** (`1,417.47 -> 946.14 KB/s`) and `Commits` by **`-27.3%`**, but **`946.14 KB/s` still exceeds `500,000 B/s` (`500 KB/s`)**.
- **Decision J:** Remains **FAIL / UNRESOLVED**.
