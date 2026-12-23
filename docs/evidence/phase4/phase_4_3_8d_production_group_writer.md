# Phase 4.3.8D — Authorized Production `SQLiteGroupWriter` Integration & Verification Evidence

- **Date:** `2026-12-12`
- **Branch / Baseline HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14` (`main = 82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, stashes `stash@{0}` & `stash@{1}` preserved; uncommitted)
- **Phase Status:** **Phase 4 OPEN** | **Phase 5 NOT STARTED** | Feature Default: **`Enabled = false` (`WriterModeDisabledLegacySync`)**
- **Preserved Production Invariants:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, zero SQLite schema migrations added, scan-status ACK isolation (`status_id` vs `source_event_id`), sequence-ledger bounds, PostgreSQL/Valkey semantics, and event conservation equations preserved.

---

## 1. Recorded Owner Authorization (`Decisions A–J`, 2026-12-12)

Recorded across [0008-sqlite-group-writer.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/architecture/decisions/0008-sqlite-group-writer.md), [PHASE4_3_8B_OWNER_DECISION_PACKET_AND_INTEGRATION_PLAN.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/decisions/PHASE4_3_8B_OWNER_DECISION_PACKET_AND_INTEGRATION_PLAN.md), [PHASE4_3_7_SQLITE_BATCHING_DESIGN.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/decisions/PHASE4_3_7_SQLITE_BATCHING_DESIGN.md), [DECISIONS_CONTEXT.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/context/DECISIONS_CONTEXT.md), and [phase_4_3_8_approval_gate_and_verification.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/evidence/phase4/phase_4_3_8_approval_gate_and_verification.md):

| ID | Decision | Authorization & Production Enforcement |
|---|---|---|
| **A** | Strategy C | **APPROVED.** Dedicated `SQLiteGroupWriter` behind `Enabled = false` default (`config.SQLiteGroupWriterEnabled`, `-sqlite-group-writer` CLI flag, runtime `SetGroupWriterEnabled`). |
| **B** | Writer mailbox capacity | **APPROVED.** `DefaultGroupWriterQueueCap = 256`. |
| **C** | Max transaction batch | **APPROVED.** `DefaultGroupWriterMaxBatchSize = 64` operations per group commit. |
| **D** | Coalescing linger | **APPROVED.** `DefaultGroupWriterLinger = 15ms`. |
| **E** | Accumulation window & latency | **MODIFIED.** `DefaultGroupWriterAccumulationWait = 50ms` measured from the oldest eligible operation (`BatchMetrics()` & `WriterDiagnostics()`); NOT an end-to-end SLA. `EventQueue.QueueWaitMetrics()` reports queue dwell separately (`queue_wait_avg_ms`, `queue_wait_max_ms`). |
| **F** | `SAVEPOINT` isolation | **APPROVED.** Per-operation `SAVEPOINT sp_op_%d` fallback with tenant-scoped prerequisite failure propagation (`tenantEventKey`, `tenantStatusKey`, `AND tenant_id = ?`). |
| **G** | Commit acknowledgement | **APPROVED.** Caller `nil` strictly after `tx.Commit() == nil`; caller `(DeviceID, StreamGenerationID, SeqNo)` snapshotted and restored on rollback; typed `ErrStoreFailedBeforeCommit` vs `ErrStoreUncertain`. |
| **H** | Shutdown lifecycle | **MODIFIED.** `DefaultGroupWriterShutdownDrainTimeout = 10s` bounded drain attempt deadline. Expiry stops new admissions (`ErrGroupWriterClosing`), sets `ShutdownIncomplete = true` / `ErrGroupWriterDrainIncomplete`, fails unstarted queued ops cleanly, waits unconditionally on `<-w.doneCh` before `s.db.Close()`, and never claims a complete drain. |
| **I** | CPU acceptance | **APPROVED.** Scenario 3: worst individual 30s burst mean `<= 20%`, `p99`/1s peak `<= 40%`; Scenario 4: worst individual 10s burst mean `<= 30%`, `p99`/1s peak `<= 45%`; zero governor starvation. |
| **J** | Write I/O acceptance | **APPROVED.** Decimal SI `KB/s` (`1,000 B/s`): max 60s rolling average `<= 500,000 B/s` (`500 KB/s`), also reporting `KiB/s`, cumulative bytes, and bytes/event; existing failures preserved visibly without threshold relaxation. |

---

## 2. Production Architecture & Implementation Summary

- **Storage Core (`agent/internal/storage/`):**
  - [batch_types.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/batch_types.go): Constants (`A–H`, `DefaultIngestBatchSize = 32`), `ErrGroupWriterClosing`, `ErrGroupWriterDrainIncomplete`, `GroupWriterConfig`, `GroupWriterDiagnostics`, and optional capabilities (`CoordinatedBatchStore`, `BatchEventRemover`, `BatchScanStatusStore`, `GroupWriterController`).
  - [group_writer.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/group_writer.go): Dedicated single-connection (`s.db.Conn`) writer with per-connection `PRAGMA busy_timeout=5000`, `synchronous=NORMAL`, `temp_store=MEMORY`, 6 cached prepared statements (`dupEvent`, `dupDLQ`, `insertEvent`, 15-param 8-reset-column `upsertScanStatus`, `selectEventPayload`, `deleteEvent`), pre-transaction amortized quota evaluation (`QuotaCheckEveryOps = 32` / `85%` threshold), per-item mixed-severity emergency split, fast group commit with rollback-safe identity snapshotting, `SAVEPOINT` isolation fallback, and Decision H shutdown barrier.
  - Refactored shared transactional helpers across [sqlite.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/sqlite.go), [loss_accounting.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/loss_accounting.go), [sequence_ledger.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/sequence_ledger.go), [scan_status_retention.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/scan_status_retention.go), [queue_loss_bridge.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/queue_loss_bridge.go), and [retention_readiness.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/retention_readiness.go) so legacy synchronous mode (`Enabled = false`) and active `SQLiteGroupWriter` mode (`Enabled = true`) execute identical SQL semantics.
- **Pipeline & Runtime Toggle Wiring:**
  - [config.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/config/config.go) & [endpoint/main.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/cmd/endpoint/main.go): Added `sqlite_group_writer_enabled` (default `false`) and `-sqlite-group-writer` flag; logs `SQLite storage writer mode: ...`; wires `PreStorageCloseFlush` to drain group writer + close `ExternalLossBridge` + drain sidecar receipts before retention inspection and `CloseWithContext`.
  - [eventqueue/queue.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/eventqueue/queue.go): Added independent `QueueWaitMetrics()` measuring full queue submission-to-handoff dwell time.
  - [ingestion/engine.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/ingestion/engine.go), [detection/engine.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/detection/engine.go), [detection/durable_status.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/detection/durable_status.go), & [forwarder/forwarder.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/forwarder/forwarder.go): Enabled dynamic bounded batching (`StoreBatch` <= 32 / <= 50ms -> `OnCommittedBatch` -> `EvaluateBatch` + `StoreScanStatusBatch` + `RemoveEventsBatch`) exclusively when `WriterEnabled()` returns `true`, automatically reverting to sequential single-op behavior if disabled or rolled back at runtime.
  - [resourcereport/types.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/resourcereport/types.go) & [resourcereport/shutdown_pipeline.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/resourcereport/shutdown_pipeline.go): Surfaces `queue_wait_avg_ms`, `queue_wait_max_ms`, `writer_mode`, and post-close `group_writer` diagnostics in machine-readable shutdown reports.

---

## 3. Eight Production Parity Gaps — Test Closure Matrix

| Parity Gap | Production Code Closure | Production Regression Test(s) | Status |
|---|---|---|---|
| **1. Scan-status integrity** | Exact 15-param UPSERT resetting all 8 transport/conflict columns on payload change; `markScanStatusTransportFailedInTx` (`%10s` jitter); writer-routed single/batch ACK, conflict, permanent failure, recovery. | `TestGroupWriter_ScanStatusIntegrity_PayloadResetJitterConflictAndPermanentFailure` | **PASS** (Win & Linux `-race`) |
| **2. Event idempotency & identity** | `verifyIdempotentEventMatch` against both `events` and `dead_letter_queue` before quota/sequence checks; strict `DeviceID` / `StreamGenerationID` mismatch rejection; writer-routed `MarkFailed`. | `TestGroupWriter_DuplicateEventAndDLQIdempotency_AndIdentityRejection` | **PASS** (Win & Linux `-race`) |
| **3. Emergency quota split** | Pre-tx `evaluateQuotaPreCommit` evaluates genuinely new/mutated items per item (`enforceQuotaOn`), letting `CRITICAL`/`FATAL` events & `FAILED` scan statuses bypass while rejecting non-critical items. | `TestGroupWriter_MixedSeverityQuotaEmergencySplit_AndOverflowAttribution` | **PASS** (Win & Linux `-race`) |
| **4. Loss ledger & telemetry** | Reuses `safeRecordRejectedLossOn`, `compactLossLedgerOnePairTx`, 98-row `telemetry_loss_unattributed_overflow`, attribution-degraded/rejected signals, Slice 3 rollups, and `ExternalLossBridge` writer routing. | `TestGroupWriter_MixedSeverityQuotaEmergencySplit_AndOverflowAttribution`, `TestGroupWriterCrash_ExternalLossBridgePreStorageFlushAndRestart` | **PASS** (Win & Linux `-race`) |
| **5. `SAVEPOINT` prerequisites & tenant scoping** | Tenant-scoped maps (`tenantEventKey`, `tenantStatusKey`), standalone finding `evidence_event_ids` check, tenant-scoped SQL prerequisite lookups across store/status/ACK/remove/DLQ, rollback snapshot restoration. | `TestGroupWriter_SavepointIsolation_PrerequisitePropagation_AndMultiTenant` | **PASS** (Win & Linux `-race`) |
| **6. Evidence indexing & sequence strictness** | `execStoreEventInTx` invokes `indexFindingEvidenceTx` on standalone `detection/finding`; `execStoreScanStatusInTx` uses `resolveScanStatusTargetOn` preserving explicit `"unknown sequence"` error. | `TestGroupWriter_StandaloneFindingEvidenceIndexing_AndExplicitUnknownSequence`, `TestDetection_EvaluateBatch_MatchesSingleEvaluateAndPersistsFindingsAndStatuses` | **PASS** (Win & Linux `-race`) |
| **7. Lock hierarchy (`writerLoop` free of `s.mu`)** | Dedicated `*sql.Conn`, `s.clockMu` for clock seam, `s.genMu` (`currentStreamGenerationID`/`setStreamGenerationID`), `GetPendingEvents`/`GetPendingScanStatuses` release `s.mu` before routing via `w`. | `TestGroupWriter_ConcurrentRetentionReadiness_LockHierarchyNoDeadlock` | **PASS** (Win & Linux `-race`) |
| **8. Shutdown & Decision H drain** | `PreStorageCloseFlush` drains writer before and after `ExternalLossBridge.CloseAndFlush`; `CloseWithContext` enforces 10s deadline, records `ShutdownIncomplete`, waits for `<-w.doneCh` before `s.db.Close()`. | `TestGroupWriter_ShutdownBoundedDrain_DecisionH_NeverClosesUnderActiveWriter`, `TestExecuteShutdown_GroupWriterFlushDiagnosticsAndQueueWaitMetrics` | **PASS** (Win & Linux `-race`) |
| **Flag default, runtime rollback & WAL crash** | `Enabled = false` everywhere by default; dynamic `SetGroupWriterEnabled(false)` drains safely without corruption; uncheckpointed WAL recovery & uncertain commit rollback preserve zero false ACKs. | `TestConfigSQLiteGroupWriterDefaultsFalseAndOptIn`, `TestResolveGroupWriterEnabled_DefaultsFalseAndHonorsOverrides`, `TestGroupWriter_DisabledByDefault_AndRuntimeRollback`, `TestGroupWriterCrash_WALReopenRecovery_NoFalseAcks`, `TestGroupWriterCrash_UncertainCommitRollback_ZeroFalseAcks`, `TestIngestion_GroupWriterCoalescingAndRuntimeRollback`, `TestForwarder_BatchRemoveEventsWhenGroupWriterEnabled` | **PASS** (Win & Linux `-race`) |

---

## 4. Verification Execution Summary (`2026-12-12`)

### Windows (`windows/amd64`, Go `go1.27.1`, MSYS2 MinGW64 `gcc.exe 16.1.0`)
- `gofmt -l ./agent`: empty (`0` unformatted files); `git diff --check`: exit `0`; `go vet ./agent/...` & `go vet -tags qualification ./agent/...`: exit `0`.
- **`go test -race -count=1` PASS (`exit 0`):** `endpoint` (`3.987s`), `config` (`1.844s`), `eventqueue` (`2.000s`), `ingestion` (`4.903s`), `forwarder` (`3.741s`), `resourcereport` (`4.830s`), `storage` (`-run TestGroupWriter`, `11.470s`), `detection` (`-run TestDetection_EvaluateBatch`, `4.302s`), and `go test -count=1 -tags qualification ./agent/internal/qualification/...` (`3.585s`).
- **Full non-race suites PASS (`exit 0`):** `detection` (`59.800s`), `storage` (`40.715s`), `integration` (`49.527s` with explicit `-skip TestPhase3_DetectionPipeline_Stress`), plus `endpoint`, `cgroup`, `collectors/*`, `health`, `identity`, `pkg/events`, `server/internal/{api,config}`.
- **Observed pre-existing failure (untouched `governor` package):** `TestQualification_SupervisorIdleAndStateOverheadComparison` (`audit_reliability_test.go:825`: `expected recovery back to NORMAL, got EMERGENCY`) failed under Windows execution; `TestPhase3_DetectionPipeline_Stress` was skipped during the bounded `120s` Windows integration run due to its known `>5m` unbatched commit runtime.

### Native Linux Container (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g --memory-swap=2g`, `go1.26.11 linux/amd64`, `CGO_ENABLED=1`, `libyara_x_capi 1.20.0`)
- `GOOS=linux GOARCH=amd64 CGO_ENABLED=0` cross-compile checks: `10/10` packages & binaries PASS (`exit 0`).
- Container `go vet ./agent/...` + `go vet -tags qualification ./agent/...`: PASS (`exit 0`).
- **Container `-race` CGO PASS (`exit 0`):** `endpoint` (`1.027s`), `config` (`1.016s`), `eventqueue` (`1.288s`), `ingestion` (`1.779s`), `forwarder` (`3.768s`), `resourcereport` (`1.679s`), `cgroup` (`1.012s`), `storage` (`-run TestGroupWriter`, `8.902s`), `detection` (`-run TestDetection_EvaluateBatch|TestDynamicRuleLoader_CGO|TestDynamicYaraX_LoadEval`, `1.486s`), `qualification` (`-tags qualification`, `1.638s`).
- **Container full non-race suites PASS (`exit 0`):** full `detection` (`67.374s`, incl. native YARA-X & capacity matrix) and full `storage` (`41.112s`, incl. 50 MiB 20 EPS soak).

---

## 5. Controlled Production Rate Benchmarks (`qualify_prod`, `12s` + drain, `5%` positive findings, `scan-statuses=true`)

All runs achieved `conserved = true` (`events_committed == generated`, `scan_statuses_committed == scan_statuses_acked == generated`, `pending == 0`, `shutdown_incomplete = false`).

### A. Constrained Linux Container (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`) — Production `SQLiteStorage`

| Configuration | Target EPS | Achieved EPS | Commits (`tx`) | `ops/tx` | `tx/ev` | Avg CPU | `p95` / `p99` / `1s` Peak CPU | Avg WIO (`KB/s` SI \| `KiB/s`) | Max 60s WIO (`KB/s` SI) | Total Written | `B/ev` | EQ Avg/Max (ms) | Ingest Accum (ms) | Writer Lat (ms) | Peak RSS | WAL Rec (ms) |
|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---|---|---|---:|---:|
| **Legacy (`disabled_legacy_sync`)** | `20` | `19.99` | `984` | `1.00` | `4.100` | `4.46%` | `6.00% / 6.00% / 6.00%` | `2,353.7` \| `2,298.5` | `2,357.4` | `28.26 MB` (`26.95 MiB`) | `117,743` | `0.02 / 0.61` | `0.00` | `—` | `24.80 MiB` | `4.52` |
| **Legacy (`disabled_legacy_sync`)** | `100` | `99.61` | `4,920` | `1.00` | `4.100` | `14.24%` | `15.00% / 15.00% / 15.00%` | `12,086.5` \| `11,803.2` | `12,128.9` | `145.60 MB` (`138.86 MiB`) | `121,334` | `1.00 / 56.33` | `0.00` | `—` | `26.02 MiB` | `10.20` |
| **Legacy (`disabled_legacy_sync`)** | `200` | `199.16` | `9,840` | `1.00` | `4.100` | `26.26%` | `29.00% / 30.00% / 30.00%` | `24,438.1` \| `23,865.4` | `24,537.0` | `294.50 MB` (`280.86 MiB`) | `122,708` | `5.18 / 74.55` | `0.00` | `—` | `27.36 MiB` | `16.62` |
| **`SQLiteGroupWriter` (`enabled`)** | `20` | `19.92` | `539` | `1.63` | `2.246` | `5.40%` | `7.00% / 7.00% / 7.00%` | `1,369.2` \| `1,337.1` | `1,370.8` | `16.49 MB` (`15.73 MiB`) | `68,727` | `7.05 / 50.23` | `50.37` | `1.77` | `25.23 MiB` | `6.03` |
| **`SQLiteGroupWriter` (`enabled`)** | `74.59` | `74.11` | `539` | `5.37` | `0.602` | `8.74%` | `9.00% / 10.00% / 10.00%` | `2,320.0` \| `2,265.7` | `2,321.4` | `28.02 MB` (`26.72 MiB`) | `31,304` | `11.73 / 58.52` | `50.39` | `2.90` | `25.52 MiB` | `8.64` |
| **`SQLiteGroupWriter` (`enabled`)** | `100` | `99.03` | `530` | `7.24` | `0.442` | `10.03%` | `11.00% / 12.00% / 12.00%` | `2,691.1` \| `2,628.0` | `2,690.7` | `32.61 MB` (`31.10 MiB`) | `27,174` | `13.96 / 66.18` | `50.16` | `3.51` | `26.02 MiB` | `11.84` |
| **`SQLiteGroupWriter` (`enabled`)** | `200` | `197.68` | `485` | `15.54` | `0.202` | `15.65%` | `17.00% / 17.00% / 17.00%` | `3,505.6` \| `3,423.5` | `3,495.2` | `42.56 MB` (`40.59 MiB`) | `17,734` | `22.19 / 83.90` | `50.05` | `6.15` | `27.71 MiB` | `24.97` |

**Comparison vs Legacy Baseline & Phase 4.3.8A Prototype (Linux `200 EPS`):**
- Production `SQLiteGroupWriter` cut commits **`-95.07%`** (`9,840 -> 485`), avg CPU **`-40.40%`** (`26.26% -> 15.65%`), peak CPU **`-43.33%`** (`30.00% -> 17.00%`), avg write I/O **`-85.66%`** (`24,438.1 -> 3,505.6 KB/s`), and cumulative written bytes **`-85.55%`** (`294.50 MB -> 42.56 MB`, `122,708 -> 17,734 B/ev`), outperforming Phase 4.3.8A isolated Strategy C (`44.82 MiB` / `524` tx / `3,896.3 KB/s`).

### B. Windows Host (`windows/amd64`) — Production `SQLiteStorage`

| Configuration | Target EPS | Achieved EPS | Commits (`tx`) | `ops/tx` | `tx/ev` | Avg / Peak CPU | Avg WIO (`KB/s` SI \| `KiB/s`) | Total Written | `B/ev` | EQ Avg/Max (ms) | Ingest Accum (ms) | Writer Lat (ms) | Peak RSS |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---|---|---|---:|
| **Legacy (`disabled_legacy_sync`)** | `20` | `20.00` | `984` | `1.00` | `4.100` | `0.47% / 1.17%` | `2,352.0` \| `2,296.8` | `28.23 MB` | `117,628` | `0.00 / 0.00` | `0.00` | `—` | `25.11 MiB` |
| **Legacy (`disabled_legacy_sync`)** | `100` | `99.63` | `4,920` | `1.00` | `4.100` | `2.54% / 3.51%` | `12,170.8` \| `11,885.5` | `146.59 MB` | `122,161` | `0.52 / 62.26` | `0.00` | `—` | `27.23 MiB` |
| **Legacy (`disabled_legacy_sync`)** | `200` | `199.75` | `9,840` | `1.00` | `4.100` | `4.55% / 5.47%` | `24,667.8` \| `24,089.6` | `296.39 MB` | `123,495` | `0.54 / 43.59` | `0.00` | `—` | `28.48 MiB` |
| **`SQLiteGroupWriter` (`enabled`)** | `20` | `19.91` | `536` | `1.63` | `2.233` | `0.57% / 0.98%` | `1,356.6` \| `1,324.8` | `16.35 MB` | `68,131` | `6.57 / 49.47` | `50.33` | `1.52` | `24.21 MiB` |
| **`SQLiteGroupWriter` (`enabled`)** | `74.59` | `74.12` | `542` | `5.35` | `0.606` | `1.11% / 1.95%` | `2,320.1` \| `2,265.8` | `28.02 MB` | `31,304` | `11.37 / 59.50` | `50.25` | `2.68` | `26.33 MiB` |
| **`SQLiteGroupWriter` (`enabled`)** | `100` | `98.95` | `545` | `7.05` | `0.454` | `1.22% / 2.15%` | `2,731.0` \| `2,667.0` | `33.12 MB` | `27,600` | `12.50 / 61.33` | `49.92` | `2.81` | `27.38 MiB` |
| **`SQLiteGroupWriter` (`enabled`)** | `200` | `198.20` | `493` | `15.29` | `0.205` | `2.29% / 4.10%` | `3,531.1` \| `3,448.3` | `42.76 MB` | `17,816` | `21.28 / 80.36` | `50.15` | `5.35` | `29.26 MiB` |

---

## 6. Full Unshortened 5-Minute Linux Scenario 4 Qualification (`extreme_burst_5m`)

Executed in `otsoc-linux-yarax:v1.20.0` (`--cpus=2 --memory=2g --memory-swap=2g`, `governor-mode=production_supervisor`, `-sqlite-group-writer=true`, `OTSOC_QUALIFY_OPT_IN=1`, `300.08s` actual duration, `301` 1s samples, `0` errors):

| Metric / Criterion | Unbatched Prod (`20261210-171500`) | Production `SQLiteGroupWriter` (`20261212T033955Z`) | Owner Gate Target (Decisions I & J) | Verdict |
|---|---:|---:|---|---|
| **Full-Run Mean CPU** | `5.63%` | **`1.83%`** (`-67.5%`) | Observational | Improved |
| **Worst 10s Burst Mean CPU** (`burst_1 / 2 / 3`) | `48.45%` | **`16.40%`** (`14.83% / 14.80% / 16.40%`) | `<= 30.0%` (Decision I) | **PASS** |
| **`p95` / `p99` / `1s` Peak CPU** | `53.00% / 55.50% / 56.50%` | **`16.50% / 19.50% / 21.00%`** | `<= 45.0%` tail (Decision I) | **PASS** |
| **Full-Run Mean Write I/O** | `2,446.51 KB/s` (`2,389.17 KiB/s`) | **`456.59 KB/s`** (`445.89 KiB/s`, `-81.3%`) | Observational | Improved |
| **Max 60s Rolling Mean Write I/O** | `4,174.44 KB/s` (`4,076.60 KiB/s`) | **`1,109.47 KB/s`** (`1,083.47 KiB/s`, `-73.4%`) | `<= 500,000 B/s` / `500 KB/s` (Decision J) | **FAIL (`2.22×` budget)** |
| **`1s` Peak Write I/O** | `28,377.1 KB/s` (`27,712.0 KiB/s`) | **`5,431.30 KB/s`** (`5,304.0 KiB/s`) | Observational | `-80.9%` |
| **Peak Queue Saturation / Episodes / Blocked** | `—` | **`5.5%`** (depth `11/200`), `0` episodes, `0` blocked | `< 50%` / `0` starvation (Decision I) | **PASS** |
| **EventQueue Wait (separate, Decision E)** | `—` | **`13.77 ms` avg / `88.97 ms` max** | Measured separately | Reported |
| **Peak Process RSS** | `—` | **`32.98 MiB`** | `<= 100 MB` | **PASS** |
| **SQLite Group Commits / `ops/tx`** | `—` | **`1,231` commits / `14.91 ops/tx`** | Observational | Active |
| **Event & Status Conservation** | `6,000 / 6,000` | **`6,000 / 6,000`**, `scan_status=6,000`, `next_seq_no=6001` | Exact conservation | **PASS** |
| **Derived Cumulative Write Volume** | `—` | **`~137.0 MB` (`~22,836 B/ev`, derived `456.59 KB/s × 300.08s`)** | Decision J telemetry | Reported |

**Governor Behavior Note:** Because `SQLiteGroupWriter` kept burst CPU peak at `21.00%` (`< 80%`) and queue depth peak at `5.5%` (`< 70%`), the governor correctly remained `NORMAL` (`11` supervisor steps, `8` supervisory beats, `1.64ms` max ceiling drift, `0` missed transitions). Note that local `qualify` harness records HTTP 202 `/v1/ingest` receipts (`pg_durability_verified: false`; central `/v1/scan-statuses` left unacked in `qualify` mock 404 mode).

---

## 7. Remaining Open Phase 4 Qualification Requirements

Phase 4 MUST remain **OPEN** (and Phase 5 **NOT STARTED**) because the following acceptance requirements are unresolved:
1. **Decision J (`<= 500,000 B/s` max 60s rolling write I/O)** is NOT met even with `SQLiteGroupWriter` (`1,109.47 KB/s` on Scenario 4; `1,370.8–3,495.2 KB/s` on Linux 12s rate runs).
2. **Full-duration Scenarios 1 (`1h` idle), 2 (`2h` @ 20 EPS), 3 (`15m` 30,000 events), 5 (`4h` offline/reconnect + live PG/Valkey), and 6 (`30m` YARA-X 50% positive)** remain unexecuted against the integrated production `SQLiteGroupWriter` path.
3. **Central PostgreSQL / Valkey durability** requires live DB / GitHub Actions verification (not proven by mock HTTP 202 receiver).
4. **Physical low-spec OT gateway hardware (ARM64/Atom, NAND eMMC flash wear & `fio`-free endurance)** remains unmeasured (WSL2/Docker container proxy is not physical eMMC qualification).
5. **Storage budget (`StorageBudgetBytes = 0`) and retention/compaction activation** remain intentionally unconfigured / inactive pending separate owner policy approval.
