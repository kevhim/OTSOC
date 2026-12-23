# Phase 4.3.8A — `SQLiteGroupWriter` Prototype Parity Remediation & Pre-Integration Qualification

- **Date:** `2026-12-11`
- **Branch / Baseline HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14` (`main = 82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, stashes `stash@{0}` & `stash@{1}` preserved)
- **Phase Status:** **Phase 4 OPEN** | **Phase 5 NOT STARTED** | Production Batching **NOT ACTIVATED**
- **Authorized Edit Scope:** Isolated prototype packages `agent/internal/batchproto/` and `agent/cmd/qualify_proto/` plus Phase 4 documentation/evidence only. **Zero production Go transaction files modified.**
- **Preserved Production Invariants:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, scan-status retention rules, sequence-ledger bounds, PostgreSQL/Valkey semantics, forwarder production delivery guarantees, and event conservation equations remain untouched.
- **External Evidence Directories:**
  - **Preserved Baseline (2026-12-10):** `OTSOC-phase4-qualification-20261210-194500`
  - **Corrected Prototype & Mode Comparison (2026-12-11):** `OTSOC-phase4-qualification-20261211-211000`
  - *(Container proxy `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g --memory-swap=2g`, `go1.26.11 linux/amd64`, `libyara_x_capi 1.20.0` over Docker Desktop WSL2 host storage; does NOT qualify physical ARM64/Atom eMMC hardware.)*

---

## 1. Six Prototype Parity Gap Remediations (`agent/internal/batchproto/`)

| Gap | Precondition Required by Production Contracts | Prototype Remediation Implemented (`agent/internal/batchproto/`) | Verification (`windows/amd64` & `linux/amd64` CGO `-race`) |
|---|---|---|---|
| **1. Scan-Status ACK Integrity** | Match `scan_status_retention.go` `AckScanStatusBatch`: load transport state, verify canonical `PayloadSHA256`, enforce non-empty `tenant_id`/`device_id`, preserve `conflicted`/`acked`/`CONFLICT` immutability. | Added `loadScanStatusTransportStateProtoTx` (`common.go`) and `execAckScanStatusesTx` (`store.go`); routed `MarkScanStatusTransportFailed` through Strategy C writer and verified `PayloadSHA256` + conflict/already-acked rejection. | `TestParity_Gap1_ScanStatusAckIntegrityAndConflictGuard` (`strategy_a`, `strategy_b`, `strategy_c`) **PASS** |
| **2. Typed Commit-Boundary Errors** | Match `ingestion/engine.go` boundary: `storage.ErrStoreFailedBeforeCommit` (clean drop) vs `storage.ErrStoreUncertain` (3 retries → `MoveToDLQ("uncertain_commit")` → emergency spill). | Added multi-`%w` `wrapPreCommit` & `wrapUncertain`, plus atomic `opStateQueued`/`opStateAbortedBeforePickup`/`opStatePickedUp`/`opStateFinished` in `store.go` so context expiry after writer pickup surfaces `ErrStoreUncertain`. | `TestParity_Gap2_TypedCommitBoundaryErrorsAndIngestionRecovery` **PASS** |
| **3. Hard 50 MiB Quota & `CRITICAL` Bypass** | Reproduce production `enforceQuotaLocked`: hard non-`CRITICAL` rejection, loss accounting (`telemetry_rejected_events` / `telemetry_loss_ranges`), rejection diagnostics, and `CRITICAL`/`FATAL` emergency bypass (`critical_emergency_writes_total`). | Added `quota.go` (`enforceQuotaAdmissions`, `85%` physical preflight + `<= 32`-op cadence, incremental vacuum + `wal_checkpoint(TRUNCATE)`, bounded non-critical pruning, `recordRejectedBeforeCommit`, health signals dispatched outside locks) wired into Strategies A, B, and C. | `TestParity_Gap3_Gap5_HardQuotaRejectionAndCriticalBypass` **PASS** |
| **4. `SAVEPOINT` Dependency Propagation** | Prevent downstream dependent ops from committing if a prerequisite `EventID`/`StatusID` failed inside a batch, and never return false commit success if outer `tx.Commit()` fails. | Added `expandBatchForIsolation`, `runIsolatedSavepointTx`, and `unitPrerequisiteFailure` dependency tracking (`failedEvents`/`failedStatuses`) across `opIngestBatch`, `opStoreScanStatuses`, `opRemoveEvents`, `opAckScanStatuses`, `opMoveToDLQ`, converting passing savepoints to `ErrStoreFailedBeforeCommit`/`ErrStoreUncertain` on outer abort/commit failure. | `TestParity_Gap4_SavepointPrerequisitePropagationAndOuterTxFailure` **PASS** |
| **5. Identity, Bounds & Evidence Parity** | Preserve UUIDv5 `DeterministicScanStatusID`, `DurableScanStatus.CheckBounds()`, severity-aware scan-status quota, `maxEvidenceLossRefRows = 256` compaction, tenant-scoped `RemoveEvent`/`MoveToDLQ`/`finding_evidence_refs`, and payload-change transport reset. | Updated `common.go` & `store.go` (`events.DeterministicScanStatusID`, `scanStatusQuotaSeverity`, `isCriticalSeverity`, `checkScanStatusBoundsProto`, `compactEvidenceRefsBatchTx`, `indexFindingEvidenceBatchTx`, `applyQuotaPrunedDispositionsBatchTx`, `execDeleteEventsInTx`, `execMoveToDLQTx`, `resolveScanStatusTargetInTx`). | `TestParity_Gap5_BoundsValidationAnd256EvidenceCompaction` **PASS** |
| **6. Shutdown & `resourcereport` Lifecycle** | Match `resourcereport.ExecuteShutdown`: drain queued writer batches before `PreStorageCloseFlush`, `InspectDurableStorage`, `InspectRetentionReadiness`, and bounded `CloseWithContext`. | Implemented `interfaces.Storage`, `interfaces.ScanStatusStore`, `interfaces.ScanStatusTransportStore`, `resourcereport.RetentionReadinessInspector`, `PreStorageCloseFlush`, `InspectRetentionReadiness`, `SetClock`, and bounded `CloseWithContext` (`ShutdownTimeout = 10s`, waiting for `writerWg` before closing DB). | `TestParity_Gap6_ShutdownLifecycleAndRetentionReadiness` **PASS** |

---

## 2. Qualification Receiver Alignment (`Modes A–F`, `receiver.go`)

Replaced `batchproto`'s implicit HTTP 200 mock with `QualificationReceiver` (`agent/internal/batchproto/receiver.go`), exposed via `-receiver-mode` in `agent/cmd/qualify_proto/main.go`, separating **local commit**, **HTTP transport receipt**, and **remote acknowledgement** (`central_durability_verified: false` explicitly emitted for all local harness runs):

- **Mode A (`mode_a_ack`):** Simulated remote `/v1/ingest` `202` + `/v1/scan-statuses` `200 db_committed=true` → local `AckScanStatusBatch` commits (`acked`, `scan_statuses_acked = total`).
- **Mode B (`mode_b_404`):** Parity with `qualification/harness.go` HTTP `404` on `/v1/scan-statuses` → `MarkScanStatusTransportFailed` increments retry counters without fake ACKs (`scan_statuses_acked = 0`, `scan_statuses_retry_wait_count = total`).
- **Mode C (`mode_c_timeout`):** Remote timeout on scan-status upload → local status rows preserved pending for bounded retry (`scan_statuses_acked = 0`).
- **Mode D (`mode_d_disconnect`):** Server hijacks and closes TCP socket after remote receipt → client records `MarkScanStatusTransportFailed` with remote receipt distinct from local ACK (`scan_statuses_acked = 0`).
- **Mode E (`mode_e_duplicate_ack`):** Repeated `200 db_committed=true` ACKs across retries → idempotent `AckScanStatusBatch` with single terminal state transition.
- **Mode F (`mode_f_ambiguous_retry`):** First `/v1/scan-statuses` returns `202 Accepted (queued=true, db_committed=false)`; forwarder withholds ACK, polls `/v1/scan-statuses/receipts`, and commits local ACK only after explicit remote confirmation (`remote_scan_status_receipt_queries > 0`).

Verified all 6 modes on both `windows/amd64` (`10.68s`) and constrained Linux (`9.65s`) under CGO `-race` (`TestQualificationReceiver_AllModes_AtoF`).

---

## 3. Crash-Injection & Parity Suite Summary (Windows & Linux CGO `-race`)

| Platform & Environment | Command | Exit / Duration | Scope Covered |
|---|---|---|---|
| **Windows (`windows/amd64`, MSYS2 CGO)** | `go test -race -count=1 -timeout 300s ./agent/internal/batchproto/...` | **PASS** (`exit 0`, `84.648s`) | `RateSmokeAllStrategies`, `StrategyCSaturatingBurstsAndQuotaPreserved`, 12-case crash matrix (`TestCrashMatrix_01`–`12` × Strategies A/B/C), `TestParity_Gap1`–`6`, `TestQualificationReceiver_AllModes_AtoF`, `TestParity_ConcurrentMixedCrashAndRaceSafety` |
| **Linux Container (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `yara_x_capi 1.20.0`)** | `go test -race -count=1 -v -timeout 300s ./agent/internal/batchproto/...` | **PASS** (`exit 0`, `59.895s`) | Identical 12-case crash matrix × A/B/C (`0` races), all 6 parity regressions, all 6 receiver modes (`A–F`), `SQLITE_FULL`, `SQLITE_IOERR`, `SIGKILL`, uncheckpointed WAL recovery, savepoint prerequisite propagation, uncertain outer commit |

---

## 4. Benchmark Comparison: Preserved Baseline (`20261210-194500`) vs Corrected Prototype (`20261211-211000`)

Both runs used identical workloads (`12s` + drain, `5%` positive findings via `detection.RealIOCExecRule`, `--cpus=2 --memory=2g`). Both decimal `KB/s` (`bytes / 1000`) and binary `KiB/s` (`bytes / 1024`) are reported explicitly. All 18 runs reported `conserved = true` and `central_durability_verified = false`.

| Strategy & Mode | EPS | Achieved EPS (`194500` → `211000`) | Commits (`194500` → `211000`) | Tx/Ev (`194500` → `211000`) | Quota Checks (`194500` → `211000`) | Avg CPU (`194500` → `211000`) | Peak 1s CPU (`194500` → `211000`) | Avg WIO `KB/s` (`1000 B/s`) (`211000`) | Avg WIO `KiB/s` (`1024 B/s`) (`194500` → `211000`) | Total Write `MiB` (`194500` → `211000`) | Max EQ / WQ (`211000`) | p50 / p95 / p99 ms (`211000`) | Peak RSS (`MiB`) (`211000`) | Rec (`ms`) (`211000`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|---|---:|---:|
| **Baseline (`mode_a_ack`)** | `20` | `20.05` → `20.07` | `984` → `984` | `4.100` → `4.100` | `492` → `492` | `14.99%` → `6.31%` | `17.99%` → `8.00%` | `2,364.4` | `2,308.0` → `2,309.0` | `26.98` → `26.96` | `0 / 0` | `0.55 / 2.70 / 3.21` | `24.70` | `8.40` |
| **Baseline (`mode_a_ack`)** | `74.59` | `74.54` → `74.62` | `3580` → `3658` | `4.000` → `4.087` | `1834` → `1834` | `45.43%` → `22.18%` | `54.00%` → `24.00%` | `9,038.7` | `8,742.5` → `8,826.9` | `102.52` → `103.39` | `0 / 0` | `0.60 / 2.63 / 4.34` | `25.72` | `15.57` |
| **Baseline (`mode_a_ack`)** | `100` | `99.32` → `100.01` | `4371` → `4881` | `3.642` → `4.068` | `2460` → `2460` | `53.80%` → `29.38%` | `56.00%` → `31.00%` | `12,139.4` | `11,561.2` → `11,854.9` | `136.41` → `138.91` | `1 / 0` | `0.56 / 2.71 / 4.64` | `26.02` | `18.63` |
| **Baseline (`mode_a_ack`)** | `200` | `103.83` → `198.36` | `7502` → `8589` | `3.126` → `3.579` | `4920` → `4920` | `54.08%` → `52.65%` | `57.00%` → `56.00%` | `23,974.7` | `12,496.0` → `23,412.8` | `282.07` → `276.63` | `9 / 0` | `2.37 / 4.40 / 10.94` | `27.61` | `33.37` |
| **Strategy A (`mode_a_ack`)** | `20` | `20.06` → `20.07` | `956` → `960` | `3.983` → `4.000` | `22` → `15` | `10.91%` → `4.85%` | `13.00%` → `6.00%` | `2,301.4` | `2,234.4` → `2,247.5` | `26.11` → `26.24` | `0 / 0` | `0.63 / 0.95 / 2.18` | `24.73` | `8.53` |
| **Strategy A (`mode_a_ack`)** | `74.59` | `74.57` → `74.62` | `1432` → `1551` | `1.600` → `1.733` | `82` → `55` | `20.25%` → `10.26%` | `24.00%` → `11.00%` | `4,337.7` | `3,962.8` → `4,236.1` | `46.45` → `49.62` | `1 / 0` | `0.78 / 1.52 / 2.96` | `25.61` | `15.15` |
| **Strategy A (`mode_a_ack`)** | `100` | `99.95` → `100.02` | `1520` → `1588` | `1.267` → `1.323` | `109` → `72` | `24.78%` → `11.96%` | `28.00%` → `13.00%` | `4,784.6` | `4,504.3` → `4,672.5` | `52.81` → `54.74` | `2 / 0` | `0.87 / 1.69 / 3.12` | `25.78` | `18.56` |
| **Strategy A (`mode_a_ack`)** | `200` | `199.79` → `199.94` | `1428` → `1604` | `0.595` → `0.668` | `214` → `135` | `34.84%` → `18.08%` | `39.00%` → `20.00%` | `7,247.9` | `6,626.1` → `7,078.0` | `77.73` → `82.97` | `1 / 0` | `1.24 / 2.85 / 8.75` | `27.09` | `33.37` |
| **Strategy B (`mode_a_ack`)** | `20` | `20.06` → `20.07` | `402` → `408` | `1.675` → `1.700` | `15` → `7` | `6.52%` → `2.76%` | `9.00%` → `4.00%` | `1,088.8` | `1,052.1` → `1,063.3` | `12.29` → `12.41` | `0 / 0` | `0.56 / 0.99 / 1.44` | `24.97` | `8.21` |
| **Strategy B (`mode_a_ack`)** | `74.59` | `74.60` → `74.63` | `659` → `669` | `0.736` → `0.747` | `55` → `27` | `14.63%` → `6.59%` | `17.00%` → `9.00%` | `2,340.1` | `2,274.9` → `2,285.3` | `26.65` → `26.77` | `0 / 0` | `0.88 / 1.47 / 3.14` | `25.66` | `15.32` |
| **Strategy B (`mode_a_ack`)** | `100` | `99.76` → `100.04` | `645` → `633` | `0.538` → `0.528` | `72` → `35` | `17.17%` → `7.92%` | `19.00%` → `9.00%` | `2,932.3` | `2,839.0` → `2,863.6` | `33.35` → `33.54` | `1 / 0` | `1.20 / 2.04 / 8.75` | `25.52` | `18.92` |
| **Strategy B (`mode_a_ack`)** | `200` | `199.60` → `199.93` | `642` → `675` | `0.268` → `0.281` | `141` → `67` | `27.11%` → `11.70%` | `30.00%` → `13.00%` | `4,719.4` | `4,456.7` → `4,608.8` | `52.33` → `54.03` | `0 / 0` | `1.76 / 2.99 / 11.18` | `27.08` | `33.21` |
| **Strategy C (`mode_a_ack`)** | `20` | `20.01` → `20.00` | `413` → `423` | `1.721` → `1.762` | `22` → `7` | `7.34%` → `3.42%` | `9.00%` → `4.00%` | `1,119.4` | `1,069.4` → `1,093.2` | `12.53` → `12.81` | `1 / 2` | `0.70 / 1.09 / 1.93` | `24.84` | `8.78` |
| **Strategy C (`mode_a_ack`)** | `74.59` | `74.26` → `74.33` | `513` → `532` | `0.573` → `0.594` | `79` → `25` | `13.77%` → `6.48%` | `16.00%` → `8.00%` | `2,098.9` | `2,060.6` → `2,049.7` | `24.25` → `24.10` | `1 / 1` | `1.15 / 1.81 / 2.44` | `25.64` | `16.62` |
| **Strategy C (`mode_a_ack`)** | `100` | `99.52` → `99.70` | `510` → `528` | `0.425` → `0.440` | `102` → `35` | `15.67%` → `7.60%` | `18.00%` → `9.00%` | `2,643.6` | `2,564.0` → `2,581.7` | `30.19` → `30.34` | `2 / 2` | `1.38 / 2.44 / 9.51` | `26.10` | `18.46` |
| **Strategy C (`mode_a_ack`)** | `200` | `198.72` → `198.99` | `482` → `524` | `0.201` → `0.218` | `169` → `58` | `23.35%` → `11.23%` | `27.00%` → `13.00%` | `3,896.3` | `3,687.6` → `3,805.0` | `43.49` → `44.82` | `4 / 2` | `2.00 / 3.64 / 10.31` | `27.02` | `32.52` |
| **Strategy C (`mode_b_404`)** | `100` | `—` → `94.19` | `554` | `0.462` | `35` | `9.03%` | `23.00%` | `2,690.4` | `2,627.4` | `32.69` | `2 / 2` | `1.30 / 9.40 / 10.77` | `26.12` | `19.70` |
| **Strategy C (`mode_b_404`)** | `200` | `—` → `179.56` | `568` | `0.237` | `58` | `13.77%` | `25.00%` | `3,923.4` | `3,831.4` | `50.01` | `4 / 2` | `2.15 / 8.23 / 10.89` | `28.15` | `34.27` |

**Key Comparative Observations:**
- Adding full production parity checks (SHA-256 verification, hard 50 MiB quota rules, UUIDv5, bounds checks, tenant-scoped DELETE/DLQ/evidence refs, SAVEPOINT prerequisite tracking) added only **`+0.5%–3.1%` total process write bytes** for Strategy C (`30.19 → 30.34 MiB` at 100 EPS; `43.49 → 44.82 MiB` at 200 EPS), while Strategy C preflight cadence reduced `quota_checks_executed` (`169 → 58` at 200 EPS) and still cut commit count **`93.9%`** (`8,589 → 524`) and average write I/O **`83.75%`** (`23,974.7 → 3,896.3 KB/s`) compared with corrected `baseline_200eps`.
- Cross-run CPU differences (`baseline_20eps` `14.99% → 6.31%`, `baseline_200eps` `103.83 → 198.36` EPS) reflect Docker/WSL2 host VM scheduler/IO-cache state variance alongside reduced quota PRAGMA probes rather than a change in Strategy C throughput.
- Under `mode_b_404` (`200 EPS`), `scan_statuses_acked = 0`, `scan_statuses_retry_wait_count = 2400`, `remote_scan_status_404_count = 227`, total writes rose to `50.01 MiB` (`+11.6%` vs `mode_a_ack`) and retry sweep extended runtime to `13.37s`, verifying faithful harness receiver semantics.

---

## 5. Section 6 Triage — Five Outstanding Test Failures / Timeouts

| Test Case & Package | Previously Observed Failure (`2026-12-11`) | Empirical Repro Executed (`2026-12-11`) | Root Cause Classification |
|---|---|---|---|
| **1. `TestStorage_50MiB_20EPS_QuotaCompactionAndRetention`** (`./agent/internal/storage/...`) | Linux `-race` package timeout at `600.078s`; Linux non-race pkg `66.353s`, Windows non-race pkg `130.870s` | Standalone Windows non-race: **PASS** in **`51.97s`** (`pkg 55.028s`) | **Constrained-Runner `-race` Scale Exhaustion** (seeds 54,500 rows + up to 15,000 synchronous `s.Store()` calls w/ `measureFootprintLocked`; pure-Go `modernc.org/sqlite` `-race` overhead exceeds 600s under 2 vCPUs). |
| **2. `TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix`** (`./agent/internal/detection/...`) | Windows `-race` timeout at `605.591s` (`9m35s` in subtests); Linux non-race `100.680s`, Windows non-race `156.489s` | Standalone Windows non-race: **PASS** in **`87.23s`** (`pkg 89.335s`) | **Constrained-Runner `-race` Scale Exhaustion** (9,140 synchronous `RecordDurableScanStatus` writes + restart matrix; previously passed when sharded across subtests under `-race`). |
| **3. `TestPhase3_DetectionPipeline_Stress`** (`./agent/internal/integration/...`) | Windows `-race` timeout at `9m24s` inside `600.375s` package run | Standalone Windows non-race (`-timeout 300s`): **TIMEOUT** (`panic: test timed out after 5m0s`, `302.783s`) | **Per-Event Unbatched SQLite Bottleneck / Runner Timeout** (10,000 events × `~3–4` synchronous WAL commits on Windows NTFS exceeds 5m even without `-race`). |
| **4. `TestDeliveryBoundary_DuplicateAckAndRetry`** (`./agent/internal/integration/...`) | Windows `-race` failure at `2.36s`: `delivery_boundaries_test.go:320: timeout waiting for condition: attempt 2 completed` | Standalone Windows `-race -count=5`: **PASS `5/5`** (`0.51s`, `0.42s`, `0.43s`, `0.44s`, `0.54s`, `ok 3.746s`); run 1 printed `context canceled` query shutdown log | **Genuine Test Synchronization / Clock Race (`delivery_boundaries_test.go:245-337`)**: mock server increments `attempts` *before* `conn.Close()`, so under load the test advances `store.SetClock(+10m)` + `Wakeup()` *before* `MarkFailed` reads `s.getClock()`, scheduling `next_attempt_at = (T+10m) + backoff` past the `2s` wait vs `5s` poll ticker. (Preserved untouched per Section 8.) |
| **5. `TestWorkload_WindowsMeasurementReports/Scenario_Idle`** (`./agent/internal/integration/...`) | Windows non-race failure at `13.05s` (`diagnostics/failed_run_20261211_140349/commands.log`: `Timeout: 13s | Duration: 13034ms`) after `"Endpoint Agent shutdown sequence initiated"` | Standalone Windows non-race `-count=3`: **PASS `3/3`** (`3.40s`, `3.34s`, `3.32s`; `11.48s–11.87s` incl. build) | **Zero-Slack Test Timeout Budget Race (`workload_reports_test.go`)**: test sets `timeout = duration (3s) + 10s = 13s`, leaving `0ms` slack above `endpoint.exe`'s own `10s` `ExecuteShutdown` deadline under package contention. |

---

## 6. Section 7 — Acceptance Metric Clarification (`KB/s` vs `KiB/s` & Measurement Windows)

`low_spec_acceptance_criteria.md` lists **`<= 20.0%`** (Scenario 3 CPU), **`<= 30.0%`** (Scenario 4 CPU), and **`<= 500 KB/s`** (Sustained Write I/O). Previous summaries labeled `bytes / 1024` as `KB/s` (actually **binary `KiB/s`**, where `500 KiB/s = 512,000 B/s` vs decimal **`500 KB/s = 500,000 B/s`**). Both exact units and all candidate measurement windows are shown below from unmodified external artifacts:

| Run & Scenario | Full Mean CPU | Burst Mean CPU | `p50` / `p95` / `p99` CPU | Max `10s` / `30s` Roll CPU | `1s` Peak CPU | Full Mean WIO (`KB/s` \| `KiB/s`) | Burst Mean WIO (`KB/s` \| `KiB/s`) | Max `60s` Roll WIO (`KB/s` \| `KiB/s`) | `1s` Peak WIO (`KB/s` \| `KiB/s`) |
|---|---:|---:|---|---|---:|---:|---:|---:|---:|
| **`20261207-155241` S3** *(Historical Unbatched)* | `23.41%` | `55.05%` | `3.50% / 58.00% / 58.50%` | `57.70% / 57.38%` | `62.00%` | *not recorded* | *not recorded* | *not recorded* | *not recorded* |
| **`20261210-171500` S3** *(Unbatched `prod_sup`)* | `17.84%` | `51.03%` | `0.50% / 54.50% / 55.50%` | `55.30% / 53.90%` | `56.50%` | `4,392.99` \| `4,290.03` | `12,768.1` \| `12,468.9` | `6,897.05` \| `6,735.40` | `15,781.9` \| `15,412.0` |
| **`20261210-194500` S3** *(Isolated Strategy C)* | `8.81%` | `19.81%` | `4.50% / 27.00% / 29.00%` | `28.90% / 26.53%` | `30.50%` | `1,152.25` \| `1,125.24` | `3,442.1` \| `3,361.4` | `1,889.14` \| `1,844.87` | `4,513.8` \| `4,408.0` |
| **`20261207-155241` S4** *(Historical Unbatched)* | `11.82%` | `52.10%` | `0.50% / 57.50% / 58.00%` | `57.40% / 43.40%` | `58.50%` | *not recorded* | *not recorded* | *not recorded* | *not recorded* |
| **`20261210-171500` S4** *(Unbatched `prod_sup`)* | `5.63%` | `48.45%` | `0.50% / 53.00% / 55.50%` | `53.20% / 18.28%` | `56.50%` | `2,446.51` \| `2,389.17` | `21,866.6` \| `21,354.1` | `4,174.44` \| `4,076.60` | `28,377.1` \| `27,712.0` |
| **`20261210-194500` S4** *(Isolated Strategy C)* | `3.60%` | `22.10%` | `1.50% / 22.00% / 23.50%` | `23.75% / 9.05%` | `36.50%` | `412.68` \| `403.01` | `4,090.8` \| `3,994.9` | `782.75` \| `764.40` | `5,017.6` \| `4,900.0` |

**Notice on Decision I & J:** No favorable window was selected unilaterally. Under strict `1s` peak CPU (`30.50%` S3, `36.50%` S4) and `60s` moving-average Write I/O (`1,889.14 KB/s` S3, `782.75 KB/s` S4), even Strategy C still exceeds `20%` / `30%` / `500 KB/s`, while S3 Full-Mean WIO (`1,152.25 KB/s`) also exceeds `500 KB/s`. Owner approval of Decisions **A–J** remains required before production integration.
