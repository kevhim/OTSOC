# Phase 4.3.8G — Scenario 3/4 Reproducibility, Write-I/O Attribution & Backlog Qualification

- **Date:** `2026-12-13`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`; `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`; `stash@{0}` & `stash@{1}` intact)
- **Preserved Production Settings:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `PRAGMA WAL`, `PRAGMA synchronous = NORMAL`, retention/compaction **disabled**, **Decision J ceiling = `<= 500,000 B/s` (`500.00 KB/s` SI) max 60s rolling write I/O**.
- **Phase Gate Verdict:** **Phase 4 OPEN; Phase 5 NOT STARTED; Scenario 4 Decision J PASS; Scenario 3 Decision J FAIL (`> 500,000 B/s`)**.
- **PostgreSQL / Valkey Boundary:** All `QualificationReceiver` modes `A–E` are isolated in-process localhost HTTP mocks (`pg_durability_verified: false`). Central PostgreSQL and Valkey durability remain **UNVERIFIED** without CI database/queue infrastructure (`TestNewServerMux_RetentionReadiness_LivePostgresIntegration` skipped without `DATABASE_URL`).

---

## 1. Stage 1 — Reconciliation of Phase 4.3.8E vs 4.3.8F Scenario 4 Discrepancy

Raw `measurements.jsonl` inspection proved the `394.76 KB/s` (4.3.8E `s4_opt2`) vs `850.94 KB/s` (4.3.8F `s4_modeC`) discrepancy was **not** a workload regression — it was a rolling-window calculation bug introduced in 4.3.8F:

| Dimension | Phase 4.3.8E (`s4_opt2`) | Phase 4.3.8F (`s4_modeC`) | Phase 4.3.8G Normalized (`s4_modeC` 3×) |
|---|---|---|---|
| **Container & Limits** | `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g` | `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g` | `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g` |
| **Workload & Schedule** | `extreme_burst_5m`, 3 × 10s @ 200 EPS, `6,000` events | `extreme_burst_5m`, 3 × 10s @ 200 EPS, `6,000` events | `extreme_burst_5m`, 3 × 10s @ 200 EPS, `6,000` events |
| **Receiver Mode** | Legacy 404 `/v1/scan-statuses` | `mode_c_http404` (`QualificationReceiver`) | `mode_c_http404` (`QualificationReceiver`) |
| **Sample Count & Cadence** | `301` samples @ `1s` | `301` samples @ `1s` | `300–301` samples @ `1s` |
| **Peak 1s WIO (`measurements.jsonl`)** | `4,227.08 KB/s` (`burst_3`, `159.03s`) | `4,386.82 KB/s` (`burst_3`, `159.03s`) | `~4,300 KB/s` |
| **Full-Run Mean / Total Bytes** | `210.07 KB/s` (`63.02 MB`) | `206.41 KB/s` (`66.818 MB`) | `228.92–230.37 KB/s` (`68.69–69.13 MB`) |
| **Rolling-WIO Formula Used** | Time-weighted byte-delta over full `>=59.9s` windows | Unweighted arithmetic mean over `rollHist` **including `<20s` partial prefix `[0..20s]`** | `ComputeMax60sRollingWriteIO` (`bytes_written / actual_span`, strict `>=59.9s` window) |
| **Reported Max 60s Rolling WIO** | **`394.76 KB/s`** (`138.03..198.02s`) | **`850.94 KB/s`** (false 20s-prefix artifact; true 60s rate = **`397.49 KB/s`**) | **`408.81–410.09 KB/s`** (`mean 409.32 KB/s`) |

---

## 2. Stage 2 — 60-Second Rolling WIO Audit & Verification

- Implemented shared `ComputeMax60sRollingWriteIO` in [rolling_wio.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/rolling_wio.go), used identically by both legacy and group-writer modes in [harness.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/harness.go) and [prod_bench.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/prod_bench.go), with raw cumulative `proc_io_write_bytes` now persisted on `MeasurementRecord`.
- Enforces strict `60.0s` (`>= 59.9s`) window span, exact `bytes_written_within_window / actual_window_duration_seconds`, SI (`KB/s = B/s / 1,000`) & IEC (`KiB/s = B/s / 1,024`), duplicate-timestamp deduplication, `uint64` counter-reset clamping, and explicit worst-window start/end timestamps & byte deltas.
- **Unit Test Coverage (`TestComputeMax60sRollingWriteIO_AuditMatrix` in [harness_test.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/harness_test.go)):** `4/4` subtests PASS (`RejectsPartialWindowShorterThan60s`, `TimeWeightedUnequalIntervals_NotArithmeticMean`, `MissingSamplesDuplicatesCounterResetsAndInvalidFallback`, `BurstAndIdlePeriods_SIvsIEC`).

---

## 3. Stage 3 — Normalized Scenario 4 (`3×` Reproducibility) & Scenario 3 Results

All runs executed sequentially in `otsoc-linux-yarax:v1.20.0` (`--cpus=2 --memory=2g --memory-swap=2g`, `-governor-mode=production_supervisor`, `-sqlite-group-writer=true`, `-opt-in`). `Mode A` and `Mode C` are reported strictly separately.

### Scenario 4 (`extreme_burst_5m`, 5 min, `6,000` events, `n = 3` per mode)

| Run ID | Mode | Conserved / Acked | Oldest Pending Age (s) | Worst Burst Mean CPU / p99 / 1s Peak (%) | Avg WIO (KB/s) | Max 60s Rolling WIO (KB/s SI / KiB/s) | Worst 60s Window & Byte Delta | Burst-Only WIO (KB/s) | Total Bytes (MB / B/ev) | Peak RSS (MiB) / End DB / WAL |
|---|---|---|---:|---|---:|---|---|---:|---|---|
| `extreme_burst_5m_20261213T060812Z_1734` | `Mode A` (mock) | `6,000` / `6,000` | `0.0` | `6.10 / 7.50 / 7.50` | `240.77` | **`401.16` / `391.75`** (`PASS`) | `[33.02..93.02s]`, `24.07 MB` | `1,929.99` | `72.25 MB` / `12,042` | `33.97 MiB` / `3,165 KiB` / `12.07 MiB` |
| `extreme_burst_5m_20261213T061312Z_1743` | `Mode A` (mock) | `6,000` / `6,000` | `0.0` | `6.30 / 7.50 / 8.00` | `243.28` | **`401.36` / `391.95`** (`PASS`) | `[44.02..104.02s]`, `24.08 MB` | `1,920.85` | `73.01 MB` / `12,169` | `33.65 MiB` / `3,174 KiB` / `12.09 MiB` |
| `extreme_burst_5m_20261213T061812Z_1752` | `Mode A` (mock) | `6,000` / `6,000` | `0.0` | `6.20 / 7.50 / 7.50` | `241.80` | **`404.43` / `394.95`** (`PASS`) | `[68.02..128.02s]`, `24.26 MB` | `1,940.92` | `72.56 MB` / `12,093` | `34.05 MiB` / `3,173 KiB` / `12.09 MiB` |
| **`Mode A` Summary (`n = 3`)** | — | **`100%`** | `0.0` | **`6.20%` mean** (`<=30%` **PASS**) | `241.95` | **`402.32 KB/s` (SD `1.83`)** | — | `1,930.59` | `72.61 MB` | — |
| `extreme_burst_5m_20261213T062419Z_1667` | `Mode C` (404) | `6,000` / `0` | `290.2` | `5.50 / 6.50 / 6.50` | `229.30` | **`410.09` / `400.48`** (`PASS`) | `[140.02..200.02s]`, `~24.6 MB` | `1,903.19` | `68.81 MB` / `11,469` | `35.59 MiB` / `2,908 KiB` / `12.05 MiB` |
| `extreme_burst_5m_20261213T062919Z_1676` | `Mode C` (404) | `6,000` / `0` | `290.5` | `5.65 / 6.50 / 7.00` | `230.37` | **`409.07` / `399.49`** (`PASS`) | `[110.02..170.02s]`, `~24.5 MB` | `1,907.34` | `69.13 MB` / `11,522` | `35.53 MiB` / `2,866 KiB` / `12.07 MiB` |
| `extreme_burst_5m_20261213T063419Z_1686` | `Mode C` (404) | `6,000` / `0` | `290.8` | `5.50 / 6.50 / 7.00` | `228.92` | **`408.81` / `399.23`** (`PASS`) | `[125.01..185.01s]`, `~24.5 MB` | `1,902.75` | `68.69 MB` / `11,449` | `36.11 MiB` / `2,862 KiB` / `12.06 MiB` |
| **`Mode C` Summary (`n = 3`)** | — | **`100%`** | `290.5` | **`5.55%` mean** (`<=30%` **PASS**) | `229.53` | **`409.32 KB/s` (SD `0.68`)** | — | `1,904.43` | `68.88 MB` | — |

### Scenario 3 (`standard_burst_15m`, 15 min, `30,000` events)

| Run ID | Mode | Conserved / Acked | Oldest Pending Age (s) | Worst Burst Mean CPU / p99 / 1s Peak (%) | Avg WIO (KB/s) | Max 60s Rolling WIO (KB/s SI / KiB/s) | Worst 60s Window & Byte Delta | Burst-Only WIO (KB/s) | Total Bytes (MB / B/ev) | Commits / Ops/Tx / Avg Commit / Avg Q Wait | Peak RSS / End DB / WAL |
|---|---|---|---:|---|---:|---|---|---:|---|---|---|
| `standard_burst_15m_20261213T064017Z_1664` | `Mode A` (mock) | `30,000` / `30,000` | `0.0` | `4.73 / 5.00 / 7.00` (`PASS`) | `599.95` | **`1,183.87` / `1,156.12`** (**FAIL**) | `[803.98..863.98s]`, `71,028,736 B` (`06:53:41.24Z..06:54:41.24Z`) | `1,704.74` | `540.14 MB` / `18,004.7` | `7,556` / `12.01` / `1.86ms` / `0.03ms` | `45.53 MiB` / `17.37 MiB` / `12.08 MiB` |
| `standard_burst_15m_20261213T065518Z_1672` | `Mode C` (404) | `30,000` / `0` | `900.0` | `4.17 / 5.00 / 5.50` (`PASS`) | `569.84` | **`1,008.13` / `984.51`** (**FAIL**) | `[794.00..853.99s]`, `60,485,632 B` (`07:08:32.01Z..07:09:32.01Z`) | `1,569.64` | `513.03 MB` / `17,100.9` | `7,557` / `11.91` / `1.62ms` / `0.02ms` | `43.67 MiB` / `14.55 MiB` / `12.07 MiB` |

---

## 4. Stage 4 — SQLite Write-Volume Attribution (`dbstat` vs WAL vs `/proc/self/io`)

- **Scenario 3 Attribution (`30,000` events, `0` retry updates in both modes):**
  - `Mode A`: `30,000` event inserts + `30,000` event deletes + `30,000` scan-status inserts + `30,000` ACK updates + `60,000` sequence-ledger writes + `3,499` watermark writes; `27` WAL checkpoints (`db_bytes_grown_total = 18.21 MB`, `wal_page_size = 1024`, `wal_auto_checkpoint_frames = 12000`); `dbstat` `detection_scan_status` + 4 indexes = **`18,030,592 B` (`17.20 MiB`)**.
  - `Mode C`: `30,000` event inserts + `30,000` event deletes + `30,000` scan-status inserts + **`0`** ACK updates + **`0`** retry updates + `60,000` sequence-ledger writes + `3,513` watermark writes; `23` WAL checkpoints (`db_bytes_grown_total = 15.26 MB`); `dbstat` `detection_scan_status` + 4 indexes = **`15,403,008 B` (`14.69 MiB`)**.
- **Why `~15 MiB` `dbstat` Footprint Generates `382.6–540.1 MB` `/proc/self/io` `write_bytes`:**
  1. **Random-UUID B-tree page dirtying across `7,556` commits:** `status_id` (UUIDv5) and `source_event_id` (UUIDv4) scatter inserts/updates across `~1,500–2,330` leaf pages per index (`4–12` events/tx @ `15ms` linger / `50ms` accum), rewriting `~11,900` 1KB WAL frames per checkpoint cycle (`23–27` WAL cycles).
  2. **Checkpoint writeback:** Each `12.5 MB` WAL cycle copies dirty DB pages from `-wal` into `.db` (`23–27 × ~15 MB`), while `1024`-byte WAL frames cause partial-4KB OS page-cache writeback in Linux `/proc/self/io`.
  3. **Hardware boundary:** `/proc/self/io` `write_bytes` measures kernel page-cache writeback in Docker, **not** physical eMMC/NAND flash wear.

---

## 5. Stage 5 & Stage 6 — Mode B 202 Delayed-Receipt Reconciliation & Near-Quota Safety

1. **Mode B Delayed-202 Sustained Load Fix ([forwarder.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/forwarder/forwarder.go)):**
   - **Root cause of `805/3,000` stall in 90s drain:** Immediate `/v1/scan-statuses/receipts` polling after `202` returned empty before the `2s` async commit finished, causing `Forwarder.run` to treat `202` like an endpoint outage (`statusConsecEndpointFails++`, `5s..30s` pause + `stLimit = 50`).
   - **Fix (`sawAsyncAccepted`):** HTTP `202` still executes per-row `markFailed` backoff without false ACKs (`0/3,000` ACKed in `mode_b_held_fixed.json`), while suppressing the `30s` endpoint-outage pause so subsequent `/receipts` sweeps drain cleanly.
   - **Sustained Linux Verification (`100 EPS × 30s`, `async-commit-delay=2s`):** **`3,000 / 3,000` statuses ACKed in `44.97s`** (`conserved = true`, `statuses_committed_and_acked = true`); `async-commit-delay=0s` held **`0 / 3,000`** ACKed (`conserved = true`).
2. **Stage 6 Near-Quota Restart & Recovery (`TestStage6_NearQuotaBacklogRestartAndReconnectRecovery` in [group_writer_opt_test.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/group_writer_opt_test.go)):**
   - Verified under `256 KiB` quota: repeated `INFO` rejections (`3/3`), `FATAL` emergency bypass (`+160,448 B` measured overrun above `262,144 B` quota with simultaneous DB+WAL growth), persisted loss/emergency counters across `CloseWithContext` + `Init` restart, and `20/20` scan-status ACK recovery upon reconnect.
3. **Owner Storage-Policy Packet:** Authored [PHASE4_3_8G_STORAGE_POLICY_DECISION_PACKET.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/decisions/PHASE4_3_8G_STORAGE_POLICY_DECISION_PACKET.md) detailing bounded post-ACK scan-status compaction (Option 1) for explicit owner approval before any retention change.

---

## 6. Stage 7 — Final Platform & Regression Verification (`Post-Final-Edit`)

- **Formatting & Static Analysis:** `gofmt -l pkg agent server` clean; `go vet ./pkg/... ./agent/... ./server/...` and `go vet -tags qualification ./...` PASS on both Windows and Linux.
- **Windows (`windows/amd64`, MinGW64 CGO):**
  - `-race` PASS: `pkg/events` (`3.881s`), all `server/*` packages (`TestNewServerMux_RetentionReadiness_LivePostgresIntegration` skipped without `DATABASE_URL`), `agent/internal/forwarder` (`16.536s`), `agent/internal/ingestion` (`4.227s`), `agent/internal/storage -run "TestGroupWriter|TestStage4|TestStage6"` (`14.307s`), `agent/internal/qualification -tags qualification` (`37.789s`).
  - Non-race PASS: `agent/internal/storage` (`49.577s`), `agent/internal/detection` (`67.450s`).
- **Linux (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `Go 1.26.11`, YARA-X `1.20.0`):**
  - `-race` PASS: `pkg/events` (`1.024s`), all `server/*` packages (`server`, `cmd/api`, `internal/{api,config,db,queue}` — live PG/Valkey tests skipped without external services), `agent/internal/qualification -tags qualification` (`52.775s`–`54.621s`), `agent/internal/forwarder` (`16.072s`), `agent/internal/ingestion` (`1.711s`), `agent/internal/storage -run "TestGroupWriter|TestStage4|TestStage6"` (`10.588s`).
  - Non-race PASS: **all** `agent/...` packages (`cmd/endpoint`, `batchproto` `26.782s`, `cgroup`, `collectors/*`, `config`, `detection` `68.405s`, `eventqueue`, `forwarder` `11.729s`, `governor` `123.084s`, `health`, `identity`, `ingestion`, `integration` `108.499s`, `resourcereport`, `storage` `39.975s`, and `qualification -tags qualification` `51.545s`).
  - **Known `-race` Timeouts (Separate from Assertions):** `TestStorage_50MiB_20EPS_QuotaCompactionAndRetention` (`600s` `-race` timeout) and `TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix` (`600s` `-race` timeout) pass non-race and were not counted as `-race` passes.
