# Phase 4.3.11 — Option 1: SQLiteGroupWriter Batching Optimization

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Opt-In Experimental Configuration

Added `-gw-linger` and `-gw-max-accum` to `agent/cmd/qualify_prod/main.go` and `GroupWriterLinger` / `GroupWriterMaxAccumWait` to `ProdRateBenchConfig` in `agent/internal/qualification/prod_bench.go` (default `0` preserves `15ms` / `50ms`).

---

## 2. Controlled A/B Results (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 20s`)

| Run | Mode | `Linger` / `MaxAccum` | Commits | WAL (MB) | WAL Frames | Avg Commit (ms) | Conserved |
|---|---|---|---:|---:|---:|---:|---|
| `base_a` | `mode_a_http200` | `15ms / 50ms` | 506 | 12.44 | 11,875 | 1.78 | True |
| `exp_a` | `mode_a_http200` | `40ms / 100ms` | **314** (-37.9%) | 12.47 | 11,896 | 2.60 | True |
| `base_c` | `mode_c_http404` | `15ms / 50ms` | 513 | 12.43 | 11,857 | 1.43 | True |
| `exp_c` | `mode_c_http404` | `40ms / 100ms` | **314** (-38.8%) | 12.44 | 11,869 | 2.54 | True |

---

## 3. Verdict & Recommendation

- **Result:** Increasing `Linger` to `40ms` and `MaxAccumulationWait` to `100ms` reduces `CommitCount` by **~38%**, but **WAL growth (`12.44–12.47 MB`) and WAL frames (`11,869–11,896`) are unchanged**.
- **Recommendation:** **Do not adopt** `40ms/100ms` as a standalone Scenario 3 fix; it does not reduce WAL/write-I/O volume and cannot satisfy Decision J (`<= 500,000 B/s`).
- **Decision J:** Remains **FAIL / UNRESOLVED**.
