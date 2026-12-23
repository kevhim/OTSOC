# Phase 4.3.12 — Batching Experiment Closeout and Storage Retention Optimization Decision

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. 120-Second Batching A/B Results (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 120s`)

| Run | Mode | `Linger` / `MaxAccum` | Dur (s) | Commits | Total Write (MB) | Avg WIO (KB/s) | WAL (MB) | Avg Commit (ms) | Conserved |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| `base_a` | `mode_a_http200` | `15ms / 50ms` | 120.6 | 2,988 | 170.62 | 1,414.94 | 12.47 | 2.06 | True |
| `exp_a` | `mode_a_http200` | `40ms / 100ms` | 120.6 | **1,820** (-39.1%) | **153.93** (-9.8%) | **1,276.29** (-9.8%) | 12.51 | 3.27 | True |
| `base_c` | `mode_c_http404` | `15ms / 50ms` | 120.5 | 2,994 | 159.22 | 1,320.86 | 12.47 | 1.97 | True |
| `exp_c` | `mode_c_http404` | `40ms / 100ms` | 120.6 | **1,840** (-38.5%) | **142.18** (-10.7%) | **1,178.75** (-10.8%) | 12.47 | 2.69 | True |

- **Batching Decision:** **Formally closed as a non-solution to Decision J.** While `40ms/100ms` reduces `CommitCount` by `~39%` and `TotalWriteMB` by `~10%`, `AvgWIO` remains `1,178.75–1,276.29 KB/s` (> 2.3× above `500,000 B/s`).

---

## 2. Read-Only Retention Opportunity & Decision Matrix

- **Snapshot audit (`snap_a` / `snap_c`):**
  - Mode A: `1,000` total, `1,000` `ACKED` (`100%`), `0` `unacked`.
  - Mode C: `1,000` total, `0` `ACKED`, `1,000` `PENDING` (`100%`).
- **Recommendation:** Authorize **Option 2 (Scan-Status Retention / Compaction, Option B/C)** as the next controlled experiment, targeting `detection_scan_status` (`65–67%` of WAL frames).

---

## 3. Verification & Git State
- `gofmt -l pkg agent server` & `git diff --check`: clean.
- **Decision J:** Remains **FAIL / UNRESOLVED**.
