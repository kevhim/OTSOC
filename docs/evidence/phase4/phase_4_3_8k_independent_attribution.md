# Phase 4.3.8K — Independent `StoreBatch` / `RemoveEventsBatch` Attribution & Production Remediation

- **Date:** `2026-12-14`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`; `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`; `stash@{0}` & `stash@{1}` intact)
- **Preserved Production Settings:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `PRAGMA WAL`, `PRAGMA synchronous = NORMAL`, **Decision J = `<= 500,000 B/s` (`500.00 KB/s` SI)**.
- **Phase Gate Verdict:** **Phase 4 OPEN; Phase 5 NOT STARTED; Scenario 4 PASSES Decision I & J (`402.32 KB/s` Mode A, `409.32 KB/s` Mode C); Scenario 3 FAILS Decision J (`948.47–1,183.87 KB/s` Mode A, `1,008.13–1,012.78 KB/s` Mode C > `500 KB/s`).**

---

## 1. Stage 1–3 — Independent `StoreBatch` & `RemoveEventsBatch` Matrix (`100 EPS × 20s`, Linux `2 vCPU / 2 GiB`, `pg=1024`)

Added `PrepopulateRemoveOnly` (`-prepopulate-remove`) to [prod_bench.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/prod_bench.go) and [qualify_prod/main.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/cmd/qualify_prod/main.go) (`conserved = true` on all runs). Note: Experiment B (`Store + Forward without removal`) is omitted because `Forwarder` always removes events after HTTP 202 ACK; Experiments A, C, and D cleanly isolate `StoreBatch` vs `RemoveEventsBatch`.

| Experiment (`2,000` events, `pg=1024`) | Duration (s) | Total Write (MB) | B / Event | Avg WIO (KB/s SI) | Commits | Final DB (MB) |
|---|---:|---:|---:|---:|---:|---:|
| **A. Store-only (`-skip-detection -skip-forwarder`)** | `20.03` | `18.39` | `9,193` | `917.78` | `295` | `2.60` |
| **C. Prepopulated `RemoveEventsBatch`-only (`40 × 50`)** | `0.67` | **`3.95`** | **`1,974`** | `5,892.62` | `40` | — |
| **D. Store + Forward + Remove (`-skip-detection`)** | `20.57` | **`14.41`** | **`7,203`** | `700.30` | `322` | `0.76` |
| **E. Full Detection (`Mode A`, `5%` findings)** | `20.55` | `22.39` | `11,194` | `1,089.55` | `486` | `0.82` |
| **F. Full Detection (`finding-every=0`)** | `20.57` | `22.22` | `11,108` | `1,079.97` | `488` | `0.82` |

- **Independent Attribution:**
  1. **Standalone `RemoveEventsBatch` (`Exp C`)** writes **`3.95 MB` (`1,974 B/event`, `40` commits)**.
  2. **Standalone `StoreBatch` (`Exp A`)** writes **`18.39 MB` (`9,193 B/event`, `295` commits)** when `events` rows accumulate (`2.60 MB` DB), whereas **coordinated `Store + Forward + Remove` (`Exp D`)** drops to **`14.41 MB` (`7,203 B/event`)** because immediate event removal keeps `events` + its 3 indexes compact (`0.76 MB`).
  3. **Detection/Scan-Status (`Exp E - Exp D`)** adds **`+7.98 MB` (`+3,991 B/event`, `35.6%` of full path)**.

---

## 2. Stage 4–7 — Remediation Verdict, Verification & Git State

- **Remediation Verdict:** Under owner-approved Decisions B–E (`15ms` linger, `50ms` accum, `64` batch), `StoreBatch` + `RemoveEventsBatch` + `StoreDetectionBatch` (`~24 commits/s`) writes `11,194 B/event`, keeping Scenario 3 (`3,000` events per `30s` burst) above `500,000 B/s` (`948.47–1,183.87 KB/s` Mode A; `1,008.13–1,012.78 KB/s` Mode C). Scenario 4 (`402.32 KB/s` Mode A; `409.32 KB/s` Mode C) remains PASS.
- **Verification (`Post-Final-Edit`):** `gofmt -l pkg agent server` clean; `go vet ./pkg/... ./agent/... ./server/...` clean; `git diff --check` clean; Windows `go test -race -count=1 -run "TestRetentionPrototype|TestGroupWriter|TestStage4|TestStage6" ./internal/storage` PASS.
- **Git State:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`, `main` unchanged at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, both stashes intact, zero commits or pushes.
