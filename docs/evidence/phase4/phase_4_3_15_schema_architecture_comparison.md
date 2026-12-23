# Phase 4.3.15 — Scan-Status Schema Optimization, Architecture Comparison and Experimental Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Uncheckpointed Full-Lifecycle WAL Benchmark (`1,000` rows, `otsoc-linux-yarax:v1.20.0`, `proto_bench_v2.py`)

| Prototype | Insert WAL (B) | ACK WAL Delta (B) | Total Lifecycle WAL (B) | Total WAL Frames | vs Baseline |
|---|---:|---:|---:|---:|---|
| **`A_Baseline`** (ROWID, 4 indexes) | 2,565,536 | 528,192 | **3,093,728** | **2,952** | Reference |
| **`B_PartialIdx`** (`WHERE status_acked = 0`) | 2,565,536 | 644,520 | 3,210,056 | 3,063 | **+3.8% worse** |
| **`D_SplitTrans`** (Split result + transport) | 3,700,520 | 413,960 | 4,114,480 | 3,926 | **+33.0% worse** |

---

## 2. Architecture Verdict

- **`A_Baseline` is superior** to `B_PartialIdx` (`+3.8%` more total WAL due to partial-index entry deletion on ACK), `C_WithoutRowid` (`+14.8%` slower insert, `+44.3%` slower ACK), and `D_SplitTrans` (`+33.0%` more total WAL due to dual-table insert).
- **Recommendation:** **Do not migrate the production `detection_scan_status` schema** to `B_PartialIdx`, `C_WithoutRowid`, or `D_SplitTrans`.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
