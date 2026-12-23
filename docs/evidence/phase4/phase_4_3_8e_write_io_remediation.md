# Phase 4.3.8E — Production SQLite Write-I/O Remediation & Extended Qualification

- **Date:** 2026-12-12
- **Branch / Baseline HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14` (working-tree uncommitted; zero commits, zero pushes, `main` and both stashes preserved)
- **Feature Flag Default:** `SQLiteGroupWriter` remains **DISABLED BY DEFAULT** (`DefaultGroupWriterConfig().Enabled == false` in `agent/internal/storage/batch_types.go:69`)
- **Preserved Invariants:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `WAL`, `PRAGMA synchronous = NORMAL`, retention/compaction inactive, `Decision I` & `Decision J` thresholds unaltered
- **Phase Gate Verdict:** **Phase 4 remains OPEN; Phase 5 NOT STARTED**

---

## 1. Executive Summary

Phase 4.3.8E audited the Phase 4.3.8D opt-in production `SQLiteGroupWriter` implementation, diagnosed the Windows governor flake, attributed write-I/O and CPU bottlenecks in `modernc.org/sqlite@v1.57.0` and `Forwarder`, applied durability-preserving throughput optimizations behind the existing opt-in boundary, and re-qualified constrained Linux runtime workloads (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g --memory-swap=2g`):

- **Controlled `200 EPS` Matrix (Linux 2 vCPU / 2 GiB, `n = 3` runs, HTTP 200 status ACKs):** Reduced commits **`-97.1%`** (`9,840 -> 288.67` mean, `25.93 ops/tx`), `/proc/self/io` written bytes **`-92.6%`** (`296.01 MB -> 21.97 MB`, **`9,152.85 B/event`** vs legacy `123,339.09 B/event`), mean WIO rate **`-92.6%`** (`24,563.66 KB/s -> 1,809.87 KB/s`), and mean CPU **`-76.7%`** (`29.40% -> 6.84%`) with `3/3` conservation.
- **Full 5-Minute Scenario 4 (`extreme_burst_5m`, 3 × 10s @ `200 EPS`, `6,000` events, HTTP 404 `/v1/scan-statuses`):**
  - **Decision I (CPU): PASS** — worst 10s burst mean **`15.95%`** (`burst_2` <= `30%`), p99 **`18.50%`**, 1s peak **`21.00%`** <= `45%` (down from Phase 4.3.6 legacy `83.24%`).
  - **Decision J (Write I/O): PASS** — max 60s rolling avg **`394,759.42 B/s` (`394.76 KB/s` SI / `385.51 KiB/s`)** <= `500,000 B/s` (`-64.4%` vs Phase 4.3.8D `1,109.47 KB/s`); full mean `210.07 KB/s` (`63.02 MB`, `10,502.6 B/event`).
- **Full 15-Minute Scenario 3 (`standard_burst_15m`, 10 × 30s @ `100 EPS`, `30,000` events, HTTP 404 `/v1/scan-statuses`):**
  - **Decision I (CPU): PASS** — worst 30s burst mean **`4.08%`** (Cycle 7 <= `20%`), p99 **`5.00%`**, 1s peak **`6.00%`** <= `40%` (down from Phase 4.3.6 legacy `102.7%`).
  - **Decision J (Write I/O): FAIL / ABOVE BUDGET** — max 60s rolling avg **`1,015,895.35 B/s` (`1,015.90 KB/s` SI / `992.09 KiB/s`)** in Cycle 10 (`783.98s..843.97s`) > `500,000 B/s`, and full 15m mean `552.80 KB/s` (`497.50 MB`, `16,583.2 B/event`), driven by `3,000` burst + collector events inside every 60s burst window (`34.40 MB` already in Cycle 1 -> `573.3 KB/s`) plus un-ACKed `detection_scan_status` B-tree growth (`1.33 MB -> 15.23 MB` over 30,000 rows across 4 B-trees) under disabled retention/compaction and `/v1/scan-statuses` 404.

---

## 2. Stage 1 — Production Audit & Windows Governor Flake Classification

1. **Production Path Audit & Runtime Rollback Hardening:**
   - Audited `agent/internal/storage/{batch_types.go,group_writer.go,sqlite.go,loss_accounting.go,sequence_ledger.go,scan_status_retention.go,queue_loss_bridge.go,retention_readiness.go}`, `ingestion/engine.go`, `detection/engine.go`, `forwarder/forwarder.go`, `config/config.go`, and `cmd/endpoint/main.go`.
   - Fixed a subtle concurrency race window in `SetGroupWriterEnabled(ctx, false)` vs concurrent storage callers acquiring `s.mu`: added `w.rollbackClosing` atomic state, `w.shouldFallbackOnRollback(err)`, and post-`s.mu.Lock()` `if s.activeWriter() != nil` handoff checks across `sqlite.go`, `scan_status_retention.go`, and `queue_loss_bridge.go`. Verified via `TestGroupWriter_DisabledByDefault_AndRuntimeRollback` (`-race -count=20` pass on Linux).
2. **Windows `TestQualification_SupervisorIdleAndStateOverheadComparison` Triage:**
   - Reproduced across baseline (`4be3ea8` worktree) and current working tree (`-count=3` on Windows: Run 1 PASS, Run 2 FAIL; Linux PASS).
   - Root cause (`audit_reliability_test.go:806-819` + `provider_windows.go:128`): consecutive `baseProv.SampleCPU()` calls occurring inside the same coarse Windows timer tick yield `elapsedWallNs == 0` -> `Valid = false` -> `cpuFailSafe` preserves `EMERGENCY` while `recover_to_normal` coalesces under `UrgentDeferred == 0`. Confirmed **not** a Phase 4.3.8D `SQLiteGroupWriter` regression; untouched governor suites passed both non-race (`128.173s`) and `-race` (`131.559s`) on Windows in final verification (`task-13402`).
   - Note on final Windows `-race` run (`task-13402`): untouched `internal/collectors/process` `TestWindowsIntegration_Lifecycle` hit one transient Win32 `Process32Next` snapshot error (`0.05s`), then passed `3/3` in `go test -race -count=3 ./internal/collectors/process` (`2.498s`) and passed non-race (`2.189s`).

---

## 3. Stage 2 & Stage 3 — Attribution, Controlled Optimizations & Measurement Boundaries

### Measurement Boundary Clarification (Required Anti-Extrapolation Disclosure)
- **Process OS Write I/O (`/proc/self/io` `write_bytes` / Windows IO write counters):** Measures bytes written by the process to OS virtual storage / page cache inside Docker/WSL2; it is **not** a hardware NAND flash wear measurement.
- **Logical SQLite Writes:** Tracked separately via WAL frame accumulation, commit counts, and SQLite DB/WAL byte growth (`persistence_total_bytes`).
- **Physical eMMC Hardware:** No ARM64 or Intel Atom physical eMMC hardware tests were executed; hardware endurance and physical write amplification remain **UNVERIFIED**.

### Root Causes Found & Production Changes Applied
1. **`modernc.org/sqlite` Statement Parsing CPU Hotspot & Prepared Fast Path (`group_writer.go`, `sequence_ledger.go`, `scan_status_retention.go`, `loss_accounting.go`, `queue_loss_bridge.go`):**
   - `pprof` identified `_sqlite3Parser` consuming `4.29s` (~50% of top CPU samples) because `buildScanStatusUpsertSQL()` ended with `;` + trailing whitespace, forcing SQLite re-parsing on every `ON CONFLICT` call, alongside per-transaction `tx.StmtContext` wrapper re-prepares.
   - Removed the trailing semicolon, expanded `writerPreparedStmts` to 21 prepared statements directly on `w.conn`, added plain `insertScanStatus` when no prior row exists (`sql.ErrNoRows`), executed `tryFastGroupCommit` directly inside `BEGIN IMMEDIATE`..`COMMIT` with deferred `ROLLBACK`, avoided empty-slice `json.Marshal` (`emptyJSONArrayBytes`), skipped eager JSON footprint marshaling well below `75%` of `>= 4 MiB` quotas, and introduced `seqTxCache` (once-per-tx `agent_state.next_seq_no` update, deferred sorted `advanceWatermarkTx`, and single `evaluatePrefixBlockageSignalOn`).
2. **`page_size = 1024`, `cache_size = -8000`, and Opt-In ~12.288 MB WAL Auto-Checkpoint (`batch_types.go`, `sqlite.go`):**
   - When `groupWriterCfg.Enabled == true`: sets `PRAGMA page_size = 1024` only on new empty DBs (`page_count == 0`; existing `4096`-page DBs remain unmigrated) and `effectiveWALAutoCheckpoint` targeting `~12.288 MB` (`12000` frames at `1024 B`, `3000` at `4096 B`) vs legacy `4096 B / 1000 frames` (`Enabled == false` completely untouched). Cuts single-row B-tree/index page dirtying and avoids mid-burst `4 MB` WAL checkpoints while remaining <= `26.70 MiB` (`53.4%` of the `50 MiB` quota) even with `30,000` un-ACKed scan statuses.
3. **Coordinated Detection & Forwarder Batches + 404 Probe Cooldown (`detection/engine.go`, `forwarder/forwarder.go`, `storage/sqlite.go`):**
   - Added `CoordinatedDetectionBatchStore.StoreDetectionBatch` persisting findings + terminal scan statuses in one group transaction (`ErrStatusSkippedDueToFindingFailure` per-item isolation preserved).
   - Added `CoordinatedForwarderBatchStore.CommitForwarderBatch` combining `RemoveEvents` (via `removeEventsFastInTx` fast path + single end-of-tx `compactEvidenceRefsTx`) alongside status ACKs/failures/conflicts/permanent-failures, plus `forwarderBurstCoalesceWindow = 300ms` (`0ms` idle wake).
   - Added `Forwarder.run` healthy `200`-row status batching and `5s -> 10s -> 20s -> 30s` transport/404 probe cooldown (`stLimit = 50` single probe only inside the background `run` loop; direct `processPendingScanStatuses` callers unchanged), cutting `12s` 404 idle-tail writes from `2,273,280 B -> 24,576 B` (`-98.9%`) and eliminating the `14.34 MB` / `32%` CPU `recovery_tail` spike observed in Scenario 4 (`s4_opt` vs `s4_opt2`).
4. **Rejected Optimization (Reverted):**
   - Decoupling `ingestion.Engine.OnCommittedBatch` onto an asynchronous `postCh` pipeline caused smaller `StoreBatch` chunks (`221` vs `153` commits at `100 EPS`, `+24%` write bytes, `+2.71%` CPU) and was cleanly reverted.

---

## 4. Stage 4 — Repeated Controlled Linux Matrix (`n = 3` per Cell, 12s, `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`)

All `24/24` runs used `-finding-every=20`, `-forward-statuses=true` (HTTP 200 `/v1/scan-statuses`), and verified `conserved = true` (`0` drops). Values report `mean (sd, [min..max])`:

| Mode | Rate (EPS) | Commits | Ops / Tx | Write MB | B / Event | WIO KB/s (SI) | WIO KiB/s | Avg CPU % | Peak CPU % | Commit Lat ms | Peak WAL KB | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `gw` (`Enabled=true`) | `20` | `300.67` (`1.15`, `300..302`) | `2.61` (`0.01`) | `5.01` (`0.04`) | `20,883.91` (`147.14`) | `408.49` (`3.19`) | `398.91` | `2.16%` (`0.04`) | `3.67%` (`3.0..4.0`) | `0.79` (`0.02`) | `4,992.70` | `24.64` |
| `legacy` (`Enabled=false`) | `20` | `984.00` (`0.00`) | `1.00` | `28.26` (`0.00`) | `117,742.93` (`17.07`) | `2,353.72` (`0.49`) | `2,298.55` | `4.51%` (`0.09`) | `6.00%` | `—` | `4,038.22` | `24.30` |
| `gw` (`Enabled=true`) | `74.59` | `307.67` (`2.08`, `306..310`) | `9.14` (`0.06`) | `10.61` (`0.05`) | `11,856.28` (`56.85`) | `862.19` (`4.61`) | `841.98` | `3.60%` (`0.21`) | `6.00%` (`5.0..8.0`) | `1.39` (`0.11`) | `10,371.55` | `25.59` |
| `legacy` (`Enabled=false`) | `74.59` | `3,668.00` (`0.00`) | `1.00` | `108.48` (`0.20`) | `121,208.04` (`222.06`) | `9,008.91` (`16.61`) | `8,797.77` | `12.03%` (`0.30`) | `15.00%` (`14.0..16.0`) | `—` | `4,069.07` | `25.01` |
| `gw` (`Enabled=true`) | `100` | `305.33` (`1.53`, `304..307`) | `12.31` (`0.06`) | `13.04` (`0.51`) | `10,864.64` (`422.74`) | `1,059.83` (`39.81`) | `1,034.99` | `4.15%` (`0.14`) | `6.00%` (`6.0..6.0`) | `1.67` (`0.08`) | `12,204.52` | `25.67` |
| `legacy` (`Enabled=false`) | `100` | `4,920.00` (`0.00`) | `1.00` | `146.64` (`0.34`) | `122,203.02` (`285.02`) | `12,172.01` (`28.78`) | `11,886.73` | `14.48%` (`0.45`) | `17.00%` (`16.0..19.0`) | `—` | `4,066.39` | `25.43` |
| `gw` (`Enabled=true`) | `200` | `288.67` (`6.35`, `285..296`) | `25.93` (`0.56`) | `21.97` (`0.11`) | `9,152.85` (`47.88`) | `1,809.87` (`9.63`) | `1,767.45` | `6.84%` (`0.22`) | `9.33%` (`9.0..10.0`) | `2.86` (`0.04`) | `12,354.97` | `27.20` |
| `legacy` (`Enabled=false`) | `200` | `9,840.00` (`0.00`) | `1.00` | `296.01` (`0.20`) | `123,339.09` (`82.77`) | `24,563.66` (`15.63`) | `23,987.95` | `29.40%` (`1.54`) | `41.67%` (`36.0..50.0`) | `—` | `4,070.41` | `26.76` |

- **Additional Latency & Recovery (`gw 200 EPS`):** `maxCommitLat = 17.34 ms` (`15.02..19.40`), `avgEventQueueWait = 8.18 ms` (`max = 50.62 ms`), `recovery_time_ms = 19.50 ms` (`sd=0.13`), `p95 CPU = 8.33%`, `p99 CPU = 9.33%`.
- **Windows `200 EPS` Parity Sanity (`qualify_prod.exe`, 12.25s, `-group-writer=true`):** `2,400/2,400` conserved, `275` commits (`27.22 ops/tx`), `21.66 MB` written (`9,024.10 B/event`, `1,767.73 KB/s`), `2.15%` avg CPU (`3.52%` peak), `38.34 ms` WAL reopen recovery.

---

## 5. Stage 5 — Full Unshortened Burst Qualifications (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g --memory-swap=2g`, `production_supervisor`, `-sqlite-group-writer=true`)

### Scenario 4 — Extreme Stress Burst (`extreme_burst_5m`, 5 min = `300.09s`, `6,000` synthetic + collector events, HTTP 404 `/v1/scan-statuses`)
- **Comparison (`s4_opt` before ckpt/cooldown fixes vs `s4_opt2` final vs Phase 4.3.8D):**
  - **4.3.8D (`pg=4096 / ckpt=1000`):** `1,109.47 KB/s` (`1,083.47 KiB/s`) max 60s rolling; `456.59 KB/s` full mean; `16.40%` worst 10s burst mean / `21.00%` 1s peak CPU.
  - **4.3.8E pre-fix (`s4_opt`, `ckpt=4000`, without 404 cooldown):** `687.92 KB/s` (`671.80 KiB/s`) max 60s rolling; `360.91 KB/s` full mean (`108.27 MB`, `18,044.4 B/ev`); `16.30%` worst burst mean / `32.00%` tail CPU spike (`14.34 MB` written in `recovery_tail` `160..208s`).
  - **4.3.8E final (`s4_opt2`, `run_id = extreme_burst_5m_20261212T070435Z_242`):**
    - **Decision I (CPU): PASS** — `burst_1 = 15.15%`, **`burst_2 = 15.95%`** (worst 10s burst mean <= `30%`), `burst_3 = 14.25%`; full mean `1.92%`; p99 `18.50%`; 1s peak **`21.00%`** <= `45%` (`provider_cpu` peak `5.75%`).
    - **Decision J (Write I/O): PASS** — **Max 60s rolling = `394,759.42 B/s` (`394.76 KB/s` SI / `385.51 KiB/s`)** in `138.03s..198.02s` (`23,683,061 B`) <= `500,000 B/s` (`-64.4%` vs 4.3.8D). Full mean = `210.07 KB/s` (`205.15 KiB/s`), cumulative `63.02 MB` (`60.10 MiB`, `10,502.6 B/event`). Window means: `burst_1 = 1,488.1 KB/s`, `gap_1 = 38.6 KB/s`, `burst_2 = 1,780.5 KB/s`, `gap_2 = 39.0 KB/s`, `burst_3 = 2,120.9 KB/s`, `recovery_tail = 21.1 KB/s`.
    - **Conservation & Footprint:** `6,000/6,000` events conserved (`0` dropped, `0` failed, `0` DLQ, `6,000` un-ACKed scan statuses durably retained); `max_persistence_total_bytes = 15,809,144 B` (`15.08 MiB` / `50 MiB`); `peak_process_rss_bytes = 34.71 MiB`; `peak_queue_saturation_percent = 7.0%`; supervisor max ceiling drift `0.26 ms`; `outcome = COMPLETED_CONSTRAINED_PROXY_WITHIN_PROPOSED_TARGETS`.

### Scenario 3 — Standard Burst Stress (`standard_burst_15m`, 15 min = `900.25s`, 10 × 30s @ `100 EPS`, `30,000` synthetic + collector events, HTTP 404 `/v1/scan-statuses`)
- **Run ID:** `standard_burst_15m_20261212T072620Z_75`
- **Decision I (CPU): PASS** — Cycle burst 30s means `3.45%`..**`4.08%`** (Cycle 7 <= `20%`), full mean `1.38%`, p99 `5.00%`, 1s peak **`6.00%`** <= `40%` (compared with Phase 4.3.6 `102.7%` peak; `provider_cpu` peak `6.88%`).
- **Decision J (Write I/O): FAIL / ABOVE BUDGET** — **Max 60s rolling = `1,015,895.35 B/s` (`1,015.90 KB/s` SI / `992.09 KiB/s`)** in `783.98s..843.97s` (`60,950,887 B`, Cycle 10) > `500,000 B/s`; full 15m mean = `552.80 KB/s` (`539.85 KiB/s`, `497.50 MB` = `474.45 MiB`, `16,583.2 B/event`).
- **Cycle Progression & Root Cause:** Cycle 1 wrote `34.40 MB` (`burstMeanWIO = 1,096.0 KB/s`, `endDB = 1.33 MB`, already `573.3 KB/s` across 60s for `3,000` burst + collector events), escalating to Cycle 10 `61.07 MB` (`burstMeanWIO = 2,018.1 KB/s`, `endDB = 15.23 MB`, `endWAL = 12.68 MB`) as `30,000` retained un-ACKed `detection_scan_status` rows expanded `agent.db` across 4 B-trees while `/v1/scan-statuses` returned 404 and scan-status compaction remained disabled. Once the 404 probe cooldown reached `30s`, idle gap write I/O dropped to **`7.4–8.9 KB/s`** (`recovery_5..recovery_10`).
- **Conservation & Footprint:** `30,000/30,000` events conserved (`0` dropped, `0` queue saturation episodes, `peak_queue_saturation_percent = 2.0%`), `max_persistence_total_bytes = 28,000,800 B` (`26.70 MiB` <= `53.4%` of `50 MiB` quota), `peak_process_rss_bytes = 43.97 MiB`. Note `qualify` reports `outcome = COMPLETED_CONSTRAINED_PROXY_WITHIN_PROPOSED_TARGETS` because `qualify` checks CPU/RSS/conservation rather than Decision J; **per Decision J, Scenario 3 FAILS the `<= 500,000 B/s` 60s rolling write-I/O acceptance target.**

---

## 6. Stage 6 & Stage 7 — Remaining Scenarios Status & Verification Suites

### Remaining Scenarios Honest Status Accounting
- **Executed / Verified Bounded Components:**
  - `internal/qualification` (`-tags qualification -race`): `5/5` unit/harness tests PASS on both Linux (`5.031s`) and Windows (`5.062s`).
  - `internal/detection` (`//go:build cgo`, native `libyara_x_capi 1.20.0`): PASS non-race (`67.39s–69.42s` Linux, `66.17s` Windows) and `-race` (`450.39s` Linux, `393.09s` Windows), including `TestQualification_Full30sSupervisoryCeiling_ActiveYaraX` and `TestDetection_YaraXCPUPressure_ClosedLoopAdaptationAndEvidencePreservation`.
  - `internal/integration` YARA-X & closed-loop workload tests: PASS non-race (`108.00s` Linux in writable `/tmp/worktest` with `.git`, `128.95s` Windows) and targeted `-race` (`54.85s` Linux, `10.96s` Windows).
- **UNEXECUTED / BLOCKED Acceptance Scenarios:**
  - **Scenario 1 (`idle_1h`, 1h)** & **Scenario 2 (`sustained_2h`, 2h):** UNEXECUTED (wall-clock duration exceeds bounded session budget).
  - **Scenario 5 (`offline_reconnect_4h`, 4h + central PostgreSQL/Valkey reconciliation):** UNEXECUTED / BLOCKED (4h duration + `server/internal/{db,queue}` live PG/Valkey infra unavailable in offline harness; `server/internal/{db,queue}` live tests skipped with `DATABASE_URL not set` / Valkey connection refused).
  - **Scenario 6 (`positive_yarax_30m`, 30m sustained positive YARA-X stream):** UNEXECUTED (30m full-run duration not scheduled; covered only at unit/30s component level above).
  - **Physical ARM64 / Intel Atom Gateway eMMC Flash Qualification:** UNEXECUTED / BLOCKED (no physical low-spec hardware present; workstation/Docker measurements cannot qualify NAND wear).

### Final Suite Matrix (Post-Final-Edit Verification)
- **Formatting & Static Analysis:** `gofmt -l pkg agent server` -> empty (`NONE`); `go vet ./...` (`agent`, `pkg`, `server`) -> exit `0` on both Windows and Linux.
- **Linux (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `Go 1.26.11`, YARA-X `1.20.0`, isolated `/tmp/worktest` copy with `.git`):**
  - `go test -count=1 -timeout 20m ./...` (`agent`): **ALL PACKAGES PASS** (`cmd/endpoint`, `batchproto`, `cgroup`, all `collectors/*`, `config`, `detection`, `eventqueue`, `forwarder`, `governor`, `health`, `identity`, `ingestion`, `integration`, `qualification`, `resourcereport`, `storage`).
  - `go test -tags qualification -race -count=1 ./internal/qualification`: **PASS** (`5.031s`).
  - `pkg/events -race`: **PASS** (`1.022s`).
  - `agent -race` (`-timeout 20m`): **PASS** across `storage` (`499.618s`), `ingestion` (`1.797s`), `detection` (`450.390s`), `forwarder` (`17.894s`), `resourcereport` (`1.812s`), `config`, `health`, `identity`, `eventqueue`, `collectors/*`, `cgroup`, `governor` (`126.676s`), `batchproto` (`41.712s`), and `integration` targeted (`54.850s`; `TestPhase3_DetectionPipeline_Stress` excluded after timing out at `1200.07s` in unsplit `-race` due to 25k unbatched sync writes under `-race`).
  - `server`: `go build ./...` PASS; `-race ./internal/config/... ./cmd/...` PASS; `./internal/api` PASS (`0.077s`, live PG readiness/DB tests skipped without `DATABASE_URL`).
- **Windows (`windows/amd64`, `Go 1.27.1`, MinGW64 CGO):**
  - `agent` non-race `go test -count=1 -timeout 20m ./...`: **ALL PACKAGES PASS** (`WIN_AGENT_NONRACE_EXIT=0`, including `governor` `128.173s`, `integration` `128.950s`, `storage` `47.877s`).
  - `qualification` (`-tags qualification -race`): **PASS** (`5.062s`); `pkg -race`: **PASS** (`1.960s`); `server` `build` & `config`/`api`/`cmd/api` `-race`: **PASS**.
  - `server/internal/db` (`0.217s`) & `server/internal/queue` (`3.749s`): unit subtests PASS; 10 live PG/Valkey integration tests **SKIPPED** (`DATABASE_URL not set` / localhost:6379 refused).
  - `agent -race` (`task-13402` + follow-up): **PASS** across `storage` (`486.038s`), `detection` (`393.091s`), `governor` (`131.559s`), `batchproto` (`42.456s`), `forwarder` (`16.727s`), `ingestion` (`8.477s`), `resourcereport` (`9.019s`), targeted `integration` (`10.956s`), and `config`/`health`/`identity`/`eventqueue`/`cgroup`/other collectors; `collectors/process` failed once (`0.05s`) on transient Win32 `Process32Next` snapshot error and subsequently passed **`3/3`** (`go test -race -count=3 ./internal/collectors/process`, `2.498s`).

---

## 7. Stage 8 — Owner Decision Packet Recommendations (Constraints Preserved)

The following invariants remain strictly unchanged (`StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `WAL` + `synchronous = NORMAL`, scan-status retention/compaction disabled, `DefaultGroupWriterConfig().Enabled = false`):

1. **Feature-Flag Rollout Posture:** Keep `DefaultGroupWriterConfig().Enabled = false` until Scenarios 1/2/5/6 and central PG/Valkey checks close. Where explicitly opted in via `-sqlite-group-writer=true` on Linux 2-vCPU endpoints, new empty DBs benefit from `page_size=1024` + `wal_autocheckpoint=12000`, saving `82%–93%` write I/O (`<= 1,810 KB/s` @ 200 EPS vs `24,564 KB/s` legacy) with full Scenario 4 PASS (`394.76 KB/s` max 60s).
2. **Central `/v1/scan-statuses` Availability & Option A/B/C Retention Gate:** Scenario 3 reaches `1,015.90 KB/s` at Cycle 10 (`30,000` events) specifically because `detection_scan_status` cannot retire ACKed rows when the endpoint returns `404` and retention remains disabled. Owner decision on Option A/B/C (bounded clean ACKed status retention + remote `/v1/scan-statuses` enablement) is required before long-duration `100 EPS` burst workloads can remain bounded near Cycle 1 B-tree depth.
3. **Workload-Profile & Hardware Acceptance Threshold Calibration (Decision J):** Because emitting `3,000` events inside a 30s burst already consumes `~34.4 MB` (`573 KB/s` over any overlapping 60s window) even at Cycle 1 (`~11.5 KB/ev`), the owner must decide whether to: (a) size burst profiles so 60s cumulative event volume respects hardware eMMC budgets once measured on target ARM64/Atom gateways, or (b) adjust Scenario 3's Decision J write-I/O window/ceiling alongside physical eMMC qualification.
