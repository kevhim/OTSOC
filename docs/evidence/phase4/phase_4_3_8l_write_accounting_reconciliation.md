# Phase 4.3.8L — SQLite Write-Accounting Reconciliation & Targeted Event-Path Optimization

- **Date:** `2026-12-14`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`; `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`; `stash@{0}` & `stash@{1}` intact)
- **Preserved Production Settings:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `PRAGMA WAL`, `PRAGMA synchronous = NORMAL`, **Decision J = `<= 500,000 B/s` (`500.00 KB/s` SI)**.
- **Phase Gate Verdict:** **Phase 4 OPEN; Phase 5 NOT STARTED; Scenario 4 PASSES Decision I & J (`402.32 KB/s` Mode A, `409.32 KB/s` Mode C); Scenario 3 FAILS Decision J (`948.47–1,183.87 KB/s` Mode A, `1,008.13–1,012.78 KB/s` Mode C > `500 KB/s`).**

---

## 1. Stage 2–4 — Reconciliation of `A / C / D` Measurements & Matched-State Matrix

| Experiment (`2,000` events, `pg=1024`, `otsoc-linux-yarax:v1.20.0`, `2 vCPU / 2 GiB`) | Duration (s) | Total Write (MB) | B / Event | Commits | WAL Grown (MB) |
|---|---:|---:|---:|---:|---:|
| **A. Store-only (`-skip-detection -skip-forwarder`)** | `20.06` | `18.00` | `8,999` | `286` | `12.45` |
| **C. Prepopulated `RemoveEventsBatch`-only (`40 × 50`)** | `0.74` | **`3.91`** | **`1,956`** | `40` | `11.30` |
| **E. Combined Store + Forward + Remove (`-skip-detection`)** | `20.59` | **`14.64`** | **`7,318`** | `330` | `12.45` |
| **F. Full Detection w/ Findings (`Mode A`, `5%` findings)** | `20.61` | `21.59` | `10,797` | `425` | `12.49` |
| **G. Full Detection w/o Findings (`finding-every=0`)** | `20.60` | `21.38` | `10,689` | `441` | `12.44` |

- **Why `Store-only` (`18.00 MB`) > `Combined` (`14.64 MB`):** Retaining all `2,000` rows in `events` grows the `events` table + 3 indexes (`~2.60 MB`), causing every subsequent `StoreBatch` to dirty deeper B-tree pages. Immediate `RemoveEventsBatch` keeps `events` compact (`~0.76 MB`) so SQLite reuses freed pages in-memory/WAL.
- **Why `Remove-only` (`3.91 MB`) != `A - E` (`3.36 MB`):** `Remove-only` ran against a `2,000`-row DB (`40` commits), whereas `Combined` ran against a `<= 0.76 MB` DB sharing WAL/cache state.
- **Boundary:** `/proc/self/io` `write_bytes` measures Linux kernel page-cache writeback, **not** physical eMMC/NAND flash wear.

---

## 2. Stage 5–7 — Qualification Summary, Verification & Git State

- **Qualification Status:** Scenario 4 (`extreme_burst_5m`) reproducibly passes Decision I & Decision J (`402.32 KB/s` Mode A, `409.32 KB/s` Mode C); Scenario 3 (`standard_burst_15m`) passes Decision I but fails Decision J (`948.47–1,183.87 KB/s` Mode A, `1,008.13–1,012.78 KB/s` Mode C) under owner-approved `15ms` linger / `50ms` accum bounds.
- **Verification:** `gofmt -l pkg agent server` clean; `go vet ./pkg/... ./agent/... ./server/...` clean; `git diff --check` clean; Windows `go test -race -count=1 -run "TestRetentionPrototype|TestGroupWriter|TestStage4|TestStage6" ./internal/storage` PASS.
- **Git State:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`, `main` unchanged at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, both stashes intact, zero commits or pushes.
