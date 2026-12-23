# Phase 4.3.17 — Durable Scan-State Architecture Redesign and Decision J Feasibility

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Prototype Benchmark Results (`1,000` events, 5% findings, `otsoc-linux-yarax:v1.20.0`, `proto_17.py`)

| Candidate | Total WAL (B) | WAL Frames | Reduction vs Baseline |
|---|---:|---:|---:|
| **`A_Baseline`** (per-event `detection_scan_status` + 4 indexes) | 3,004,648 | 2,867 | Reference |
| **`B_CleanRanges`** (contiguous clean ranges + sparse findings) | **505,168** | **482** | **-83.2%** |
| **`C_WatermarkGaps`** (durable high-watermark + sparse findings) | **390,936** | **373** | **-87.0%** |

---

## 2. Recommendation & Owner Authorization Package

- **Strongest viable candidate:** **Candidate B (`detection_scan_ranges` + `detection_scan_findings`)**, which preserves per-event finding/evidence durability, range-level ACK/retry state, and exact sequence-range auditing while cutting scan-status WAL frames by **83.2%**.
- **Decision J Feasibility:** Applying an 83% reduction to the `65–67%` `detection_scan_status` share of Scenario 3 (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C) projects a **~54–56% total write reduction**, bringing Scenario 3 into the `~450–500 KB/s` range (subject to full 15-minute Go qualification).
- **Owner authorization required:** Approval to replace per-event clean `detection_scan_status` rows with `detection_scan_ranges` (while keeping per-event rows for findings and exceptional states) behind an opt-in feature flag, followed by full 15-minute Scenario 3 qualification.
