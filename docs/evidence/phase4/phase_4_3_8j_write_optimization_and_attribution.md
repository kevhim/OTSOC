# Phase 4.3.8J — Event Ingestion, Forwarder Removal & SQLite Write Optimization

- **Date:** `2026-12-14`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`; `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`; `stash@{0}` & `stash@{1}` intact)
- **Preserved Production Settings:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `PRAGMA WAL`, `PRAGMA synchronous = NORMAL`, **Decision J = `<= 500,000 B/s` (`500.00 KB/s` SI)**.
- **Phase Gate Verdict:** **Phase 4 OPEN; Phase 5 NOT STARTED; Scenario 4 PASSES Decision I & J (`402.32 KB/s` Mode A, `409.32 KB/s` Mode C); Scenario 3 FAILS Decision J (`948.47–1,183.87 KB/s` Mode A, `1,008.13–1,012.78 KB/s` Mode C > `500 KB/s`).**

---

## 1. Stage 1 — Explanation of Missing Experiment D in Phase 4.3.8I

In Phase 4.3.8I Stage 3, candidate experiments A–G were listed, and 5 runs were executed (`A` Full Path, `B` Events Only, `C` Mode C 404, `E` No Findings, `F` `page_size=4096`). Candidate `D` (Sequence/watermark instrumentation) and `G` were omitted because sequence/watermark writes are required invariants. In Phase 4.3.8J, all experiments are explicitly labeled **A–F** with diagnostic-only `-skip-forwarder` and `-skip-detection` flags in [prod_bench.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/prod_bench.go) and [qualify_prod/main.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/cmd/qualify_prod/main.go).

---

## 2. Stage 2 & Stage 3 — Per-Operation Instrumentation & Controlled Matrix (`100 EPS × 20s`, Linux `2 vCPU / 2 GiB`)

Added per-operation transaction counters (`StoreBatchTxCount`, `StoreDetectionTxCount`, `RemoveEventsTxCount`, `CommitForwarderTxCount`) to `WriteOpAttribution` in [batch_types.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/batch_types.go) and [group_writer.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/group_writer.go).

| Experiment (`100 EPS × 20s`, `pg=1024`, `conserved=true`) | Avg WIO (KB/s SI) | Total Write (MB) | B / Event | Commits | Ops / Tx | WAL Grown (MB) | WAL Frames | Final DB (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **A. Store-only (`-skip-detection -skip-forwarder`)** | `910.04` | `18.23` | `9,116` | `295` | `6.78` | `12.46` | `11,891` | `2.60` |
| **B. Store + Forward + Remove (`-skip-detection`)** | **`700.70`** | **`14.41`** | **`7,207`** | `324` | `12.35` | `12.43` | `11,863` | `0.76` |
| **E. Full Detection Path (`Mode A`, `5%` findings)** | `1,090.75` | `22.42` | `11,209` | `488` | `12.81` | `12.44` | `11,866` | `0.82` |
| **F. No-Positive-Finding Control (`finding-every=0`)** | `1,090.02` | `22.43` | `11,215` | `494` | `12.25` | `12.42` | `11,849` | `0.82` |

- **Key Finding (`Exp A` vs `Exp B`):** Retaining all `2,000` events in `Store-only` (`Exp A`) wrote **3.82 MB MORE** (`18.23 MB` vs `14.41 MB`) than `Store + Forward + Remove` (`Exp B`), because immediate `RemoveEventsBatch` keeps the `events` table and its 3 indexes compact (`0.76 MB` vs `2.60 MB`).

---

## 3. Stage 4–6 — Source-Level Audit & Scenario 3/4 Qualification Summary

- **Root-Cause Conclusion:** Under owner-approved Decisions B–E (`QueueCap=256`, `MaxBatchSize=64`, `Linger=15ms`, `AccumulationWait=50ms`), `100 EPS` produces `~5` events per `StoreBatch` and `~5` statuses per `StoreDetectionBatch` (`~24 commits/s`), writing `~11.2 KB/event` to `/proc/self/io`. Without relaxing Decisions B–E or changing `WAL` / `synchronous = NORMAL`, Scenario 3 (`3,000` events per `30s` burst) remains above `500,000 B/s` (`948.47–1,183.87 KB/s` Mode A; `1,008.13–1,012.78 KB/s` Mode C), while Scenario 4 (`6,000` events across `3 × 10s` bursts) reproducibly passes (`402.32 KB/s` Mode A; `409.32 KB/s` Mode C).

---

## 4. Stage 7 — Final Verification & Git State

- **Checks:** `gofmt -l pkg agent server` clean; `go vet ./pkg/... ./agent/... ./server/...` clean; `git diff --check` clean; Windows `go test -race -count=1 -run "TestRetentionPrototype|TestGroupWriter|TestStage4|TestStage6" ./internal/storage` PASS.
- **Git State:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`, `main` unchanged at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, both stashes intact, zero commits or pushes.
