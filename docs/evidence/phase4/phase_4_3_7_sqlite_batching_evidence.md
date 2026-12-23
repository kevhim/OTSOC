# Phase 4.3.7 — SQLite Durable Transaction Batching Empirical Evidence & Qualification Comparison

**Date:** 2026-12-10  
**Branch / HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`  
**Isolated Design Doc:** `docs/decisions/PHASE4_3_7_SQLITE_BATCHING_DESIGN.md`  
**Isolated Prototype Packages (Zero Production Transaction Modification):** `agent/internal/batchproto/`, `agent/cmd/qualify_proto/`  
**External Evidence Directory:** `OTSOC-phase4-qualification-20261210-194500` (`CPU_MEMORY_CONTAINER_PROXY` — Docker Debian 12 `otsoc-linux-yarax:v1.20.0`, `go1.26.11 linux/amd64`, `--cpus=2 --memory=2g --memory-swap=2g`, WSL2 kernel `6.18.33.2-microsoft-standard-WSL2`, `cpu.max = 200000 100000`, `libyara_x_capi 1.20.0`)  
**Phase Status:** **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**; **`StorageBudgetBytes = 0`**; **`SQLiteStorage.quotaBytes = 50 MiB`**; **`PRAGMA journal_mode = WAL`**, **`PRAGMA synchronous = NORMAL`**, and all existing governor thresholds unchanged.

---

## 1. Benchmark Methodology (Production Driver & Schema, Equivalent Datasets)

Each matrix cell ran in a fresh isolated `qualify_proto` Linux container process (`--cpus=2 --memory=2g`) using production `storage.NewSQLiteStorage(...).Init()` (`modernc.org/sqlite`, `WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA auto_vacuum = INCREMENTAL`, `50 MiB` quota), `eventqueue.New(200)`, real `detection.RealIOCExecRule` evaluation, **`5%` positive findings** (`1/20` generating `detection/finding` + `ACTIVE` `finding_evidence_refs` + `detection_scan_status`), and mock `/v1/ingest` (`202 Accepted`) + `/v1/scan-statuses` (`200 DBCommitted`) forwarding over **`12s`** + complete drain + WAL reopen recovery (`Init()`).

---

## 2. Exact 16-Cell Linux Rate Benchmark Results (`OTSOC-...-194500/benchmarks/*.json`)

All 16 runs achieved **`conserved = true`** (0 dropped/lost events, 100% `scan_status` + `watermark` + `AckScanStatusBatch` reconciliation):

| Strategy | Target EPS | Achieved EPS | Commits | Tx/Event | Avg CPU | Peak 1s CPU | Avg WIO (KB/s) | Peak WIO (KB/s) | Total Write (MB) | Peak WAL (KB) | Peak DB (KB) | Max EQ | Max WQ | Avg WQ Wait (ms) | p50 / p95 / p99 Commit (ms) | Peak RSS (MB) | Reopen Rec (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| **Baseline** | `20` | `20.05` | `984` | `4.100` | `14.99%` | `17.99%` | `2308.0` | `2680.0` | `26.98` | `4039.6` | `260` | `0` | `0` | `0.00` | `1.19 / 6.66 / 9.20` | `24.46` | `19.8` |
| **Strategy A** | `20` | `20.06` | `956` | `3.983` | `10.91%` | `13.00%` | `2234.4` | `2496.0` | `26.11` | `4047.6` | `260` | `0` | `0` | `0.00` | `0.98 / 2.69 / 5.11` | `24.22` | `21.0` |
| **Strategy B** | `20` | `20.06` | `402` | `1.675` | `6.52%` | `9.00%` | `1052.1` | `1264.0` | `12.29` | `4043.6` | `232` | `1` | `0` | `0.00` | `1.27 / 2.52 / 5.01` | `24.35` | `14.7` |
| **Strategy C** | `20` | `20.01` | `413` | `1.721` | `7.34%` | `9.00%` | `1069.4` | `1384.0` | `12.53` | `4035.5` | `264` | `1` | `2` | `15.59` | `0.98 / 2.71 / 4.94` | `24.16` | `17.7` |
| **Baseline** | `74.59` | `74.54` | `3580` | `4.000` | `45.43%` | `54.00%` | `8742.5` | `9232.0` | `102.52` | `4055.7` | `588` | `1` | `0` | `0.00` | `1.10 / 7.39 / 13.23` | `25.36` | `31.0` |
| **Strategy A** | `74.59` | `74.57` | `1432` | `1.600` | `20.25%` | `24.00%` | `3962.8` | `4456.0` | `46.45` | `4059.7` | `544` | `1` | `0` | `0.00` | `1.58 / 3.26 / 5.49` | `25.14` | `39.9` |
| **Strategy B** | `74.59` | `74.60` | `659` | `0.736` | `14.63%` | `17.00%` | `2274.9` | `2808.0` | `26.65` | `4112.0` | `568` | `2` | `0` | `0.00` | `2.00 / 3.62 / 8.18` | `25.03` | `37.6` |
| **Strategy C** | `74.59` | `74.26` | `513` | `0.573` | `13.77%` | `16.00%` | `2060.6` | `2568.0` | `24.25` | `4087.8` | `560` | `1` | `2` | `15.80` | `2.00 / 4.08 / 10.25` | `25.36` | `37.6` |
| **Baseline** | `100` | `99.32` | `4371` | `3.642` | `53.80%` | `56.00%` | `11561.2` | `13496.1` | `136.41` | `4059.7` | `764` | `11` | `0` | `0.00` | `4.12 / 9.09 / 16.99` | `25.38` | `35.0` |
| **Strategy A** | `100` | `99.95` | `1520` | `1.267` | `24.78%` | `28.00%` | `4504.3` | `5120.0` | `52.81` | `4059.7` | `708` | `2` | `0` | `0.00` | `1.89 / 3.81 / 7.05` | `25.53` | `39.1` |
| **Strategy B** | `100` | `99.76` | `645` | `0.538` | `17.17%` | `19.00%` | `2839.0` | `3448.0` | `33.35` | `4103.9` | `720` | `0` | `0` | `0.00` | `2.59 / 4.97 / 19.93` | `25.43` | `60.9` |
| **Strategy C** | `100` | `99.52` | `510` | `0.425` | `15.67%` | `18.00%` | `2564.0` | `3320.0` | `30.19` | `4148.2` | `760` | `2` | `2` | `15.75` | `2.23 / 4.50 / 18.57` | `25.84` | `52.2` |
| **Baseline** | `200` | `103.83` | `7502` | `3.126` | `54.08%` | `57.00%` | `12496.0` | `14944.0` | `282.07` | `4079.8` | `1464` | **`200`** | `0` | `0.00` | `5.97 / 10.48 / 26.60` | `27.12` | `65.3` |
| **Strategy A** | `200` | `199.79` | `1428` | `0.595` | `34.84%` | `39.00%` | `6626.1` | `7688.1` | `77.73` | `4120.0` | `1408` | `2` | `0` | `0.00` | `2.95 / 5.60 / 16.88` | `26.89` | `67.7` |
| **Strategy B** | `200` | `199.60` | `642` | `0.268` | `27.11%` | `30.00%` | `4456.7` | `5696.0` | `52.33` | `4188.4` | `1408` | `2` | `0` | `0.00` | `4.01 / 8.50 / 21.09` | `26.86` | `90.3` |
| **Strategy C** | **`200`** | **`198.72`** | **`482`** | **`0.201`** | **`23.35%`** | **`27.00%`** | **`3687.6`** | **`4728.0`** | **`43.49`** | `4212.6` | `1376` | **`4`** | `2` | `15.24` | `3.34 / 7.85 / 21.29` | **`26.62`** | `77.0` |

*Note on units: `Avg WIO` and `Peak WIO` convert `/proc/self/io write_bytes` by `1024` (`KiB/s`); `Total Write (MB)` divides `total_process_write_bytes` by `1048576` (`MiB`). Notice at `200 eps`, Baseline hit queue saturation (`200/200`, `1,616 ms` EventQueue wait, stalling at `103.83 eps`) while Strategy C held `198.72 eps` at `4/200` max queue depth and cut write amplification `6.49×` (`282.07 MiB` -> `43.49 MiB`).*

---

## 3. Full-Duration Scenario 4 (`5m`) & Scenario 3 (`15m`) Comparison (`--cpus=2 --memory=2g`)

Exact unmodified workload schedules (`6,000` events over `300s`; `30,000` events over `900s`):

### 3.1 Scenario 4 — Extreme Stress Burst (`extreme_burst_5m`, 300s, 3×10s @ 200 eps, `6,000` events)

| Metric | Historical (`2026-12-07` Measurement) | Current Unbatched (`2026-12-10` `production_supervisor`) | Strategy C Prototype (`2026-12-10` `OTSOC-...-194500`) | Proposed Target |
|---|---:|---:|---:|---|
| Actual Duration | `300.36s` | `300.22s` | **`300.00s`** | `300s` |
| Peak 1s Cgroup CPU | `58.50%` | `56.50%` | **`36.50%`** *(burst p99 `23.0%`, burst mean **`20.24%`**)* | `<= 30.0%` |
| Scenario Mean CPU | `11.82%` | `5.63%` | **`3.59%`** | *(clarify semantics)* |
| Peak RSS | `23.02 MiB` | `27.93 MiB` | **`28.93 MiB`** (`30,330,880 B`) | `<= 100 MB` |
| Peak Write I/O | `41.20 MiB/s` | `27.06 MiB/s` | **`4.79 MiB/s`** (`5,017,591 B/s`) | *(burst flash)* |
| Scenario Mean Write I/O | `2.34 MiB/s` | `2.34 MiB/s` | **`401.7 KiB/s`** (`411,303 B/s`) | **`<= 500 KB/s` PASS (mean)** |
| Max Queue Saturation | `100.0%` (`4,936` eps) | `15.5%` (`0` blocked) | **`1.5%`** (`0` episodes, `0` blocked) | `< 85%` |
| SQLite Commits (`Tx/Ev`) | Unbatched (`>= 3.02`) | Unbatched (`>= 3.02`) | **`1,218` commits (`0.203 tx/ev`, `33` coalesced)** | `—` |
| Conservation & Statuses | `6,000 / 6,000` | `6,000 / 6,000` | **`6,000 / 6,000` (`scan_status_acked = 6,000`, `w = 6,000`)** | `0` event loss |

### 3.2 Scenario 3 — Standard Burst Stress (`standard_burst_15m`, 900s, 10×30s @ 100 eps, `30,000` events)

| Metric | Historical (`2026-12-07` Measurement) | Current Unbatched (`2026-12-10` `production_supervisor`) | Strategy C Prototype (`2026-12-10` `OTSOC-...-194500`) | Proposed Target |
|---|---:|---:|---:|---|
| Actual Duration | `901.65s` | `900.61s` | **`900.01s`** | `900s` |
| Peak 1s Cgroup CPU | `62.00%` | `56.50%` | **`30.50%`** *(burst mean **`18.78%`**, p95 `27.0%`, p99 `29.0%`)* | `<= 20.0%` |
| Scenario Mean CPU | `23.41%` | `17.84%` | **`8.82%`** | *(clarify semantics)* |
| Peak RSS | `28.67 MiB` | `33.71 MiB` | **`32.22 MiB`** (`33,783,808 B`) | `<= 100 MB` |
| Peak Write I/O | `12.52 MiB/s` | `15.05 MiB/s` | **`4.30 MiB/s`** (`4,513,786 B/s`) | *(burst flash)* |
| Scenario Mean Write I/O | `4.02 MiB/s` | `4.19 MiB/s` | **`1.10 MiB/s`** (`1,152,228 B/s`) | `<= 500 KB/s` |
| Max Queue Saturation | `100.0%` (`18,392` eps) | `9.0%` (`0` blocked) | **`1.5%`** (`0` episodes, `0` blocked) | `< 85%` |
| SQLite Commits (`Tx/Ev`) | Unbatched (`>= 3.02`) | Unbatched (`>= 3.02`) | **`12,201` commits (`0.4067 tx/ev`, `478` coalesced)** | `—` |
| Conservation & Statuses | `30,000 / 30,000` | `30,000 / 30,000` | **`30,000 / 30,000` (`scan_status_acked = 30,000`, `w = 30,000`)** | `0` event loss |

---

## 4. 12-Case Durability & Crash-Injection Matrix Results (Windows & Linux CGO `-race`)

Tested across **Strategy A**, **Strategy B**, and **Strategy C** on both `windows/amd64` (`47.908s`, `0` races) and `linux/amd64` `--cpus=2` (`48.324s`, `0` races):

1. **Before tx commit (`TestCrashMatrix_01_TerminationBeforeCommit`):** Subprocess `os.Exit` inside `BeforeTxCommit` — `next_seq_no` untouched, `0` half-batches, prior committed rows intact across A, B, C (`PASS`).
2. **During tx commit (`TestCrashMatrix_02_08_SIGKILLDuringCommitAndReopen`):** Asynchronous OS `Process.Kill()` (`SIGKILL`) mid-commit loop — `PRAGMA integrity_check == ok`, every logged committed event preserved row-for-row, `0` sequence gaps (`PASS`).
3. **Immediately after commit before ACK (`TestCrashMatrix_03_TerminationAfterCommitBeforeAck`):** Crash in `AfterCommitBeforeAck` — committed batch + findings + statuses survive restart cleanly for idempotent delivery (`PASS`).
4. **Failure between event commit and scan-status (`TestCrashMatrix_04_FailureBetweenEventAndScanStatus`):** Strategy A holds `events` + `PENDING_SCAN` safely until recovery `StoreScanStatusBatch` advances watermark; Strategies B & C eliminate the split-brain window atomically (`PASS`).
5. **Failure before forwarder ACK (`TestCrashMatrix_05_06_ForwarderAckFailureAndDuplicateAck`):** Pre-commit ACK failure keeps events/findings in `events` and preserves `status_acked = 0` (`PASS`).
6. **Duplicate forwarder & ingest ACK (`TestCrashMatrix_05_06_ForwarderAckFailureAndDuplicateAck`):** Duplicate `IngestBatch`, `RemoveEventsBatch`, and `AckScanStatusBatch` idempotent; `ACTIVE` finding ref transitions safely to `FORWARDED_ACKED` without vanishing (`PASS`).
7. **Sequence watermark interruption (`TestCrashMatrix_07_SequenceWatermarkInterruption`):** Unscanned `seq = 1` blocks contiguous watermark (`w == 0`) despite committed batch `seq = 2..10`; advances cleanly `0 -> 10` only when `seq = 1` scan status commits (`PASS`).
8. **SQLite reopen after abnormal termination (`TestCrashMatrix_02_08_SIGKILLDuringCommitAndReopen`):** Unclean close reopens cleanly (`PASS`).
9. **Uncheckpointed WAL recovery (`TestCrashMatrix_09_WALRecoveryPreservesFindingsAndEvidence`):** 16 events + 2 CRITICAL findings + `ACTIVE` `finding_evidence_refs` survive `os.Exit` without `Close()`, replaying cleanly on `Init()` (`PASS`).
10. **Disk-full condition (`TestCrashMatrix_10_11_DiskFullIOErrorAndSavepointIsolation`):** `SQLITE_FULL` returns error cleanly, `next_seq_no` unchanged, zero partial mutations (`PASS`).
11. **I/O error & `SAVEPOINT` isolation (`TestCrashMatrix_10_11_DiskFullIOErrorAndSavepointIsolation`):** `SQLITE_IOERR` fails safely; Strategy C `SAVEPOINT op_k` isolates bad row while committing healthy concurrent neighbors (`PASS`).
12. **Shutdown with pending batches (`TestCrashMatrix_12_ShutdownWhileBatchPending`):** `Close()` drains in-flight batches cleanly (`persisted == acknowledged`), post-close submissions fail closed via `ErrStoreClosing` (`PASS`).

*(Anti-Extrapolation Note: Docker Desktop container measurements over WSL2 overlayfs/host SSD do NOT qualify physical low-spec Atom/ARM Cortex-A53 industrial eMMC hardware.)*
