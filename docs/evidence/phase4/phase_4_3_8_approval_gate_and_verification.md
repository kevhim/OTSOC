# Phase 4.3.8 — Owner-Approval Gate, Source Contract Verification & Baseline Verification Record

- **Date:** `2026-12-11`
- **Branch / Baseline HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14` (`main = 82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, stashes `stash@{0}` & `stash@{1}` preserved)
- **Phase Status:** **Phase 4 OPEN** | **Phase 5 NOT STARTED** | Historical Pre-Authorization Verification Record (Dec 11). **Note (2026-12-12):** Project-owner authorization for `A–J` (with `E` & `H` modified) was subsequently recorded on 2026-12-12 in `docs/decisions/PHASE4_3_8B_OWNER_DECISION_PACKET_AND_INTEGRATION_PLAN.md` and ADR `0008-sqlite-group-writer.md`, keeping production batching disabled by default behind a feature flag.
- **Unchanged Policies & Quotas:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, scan-status retention rules, sequence-ledger bounds, PostgreSQL/Valkey semantics, and event conservation equations remain untouched.

---

## 1. Section 2 Owner-Approval Gate Outcome

Section 2 requires explicit approval for Decisions **A–J** before modifying production transaction paths:

| ID | Decision Item | Status in Repo (`docs/architecture/decisions/`, `docs/decisions/`, `docs/context/`, `docs/evidence/`) |
|---|---|---|
| **A** | Strategy C (`SQLiteGroupWriter`) adoption | **ABSENT** |
| **B** | Writer mailbox queue capacity = `256` | **ABSENT** |
| **C** | Maximum group transaction batch = `64` operations | **ABSENT** |
| **D** | Writer linger window = `15 ms` | **ABSENT** |
| **E** | Caller micro-batch dequeue accumulation window `<= 50 ms` | **ABSENT** |
| **F** | `SAVEPOINT` per-operation isolation semantics | **ABSENT** |
| **G** | Synchronous SQLite commit completion before caller ACK | **ABSENT** |
| **H** | Shutdown drain ordering and bounded deadline behavior | **ABSENT** |
| **I** | CPU acceptance-window semantics (`<= 20%` S3, `<= 30%` S4) | **ABSENT** |
| **J** | Sustained write-I/O acceptance-window semantics (`<= 500 KB/s`) | **ABSENT** |

Because explicit approval is **absent** for Decisions **A–J**, Phase 4.3.8 stopped production activation at the Section 2 gate per specification, completed source/contract verification, computed all-window metrics, ran non-intrusive verification on the unmodified baseline + isolated `batchproto` prototype, and produced this approval checklist. Zero production Go files were modified.

---

## 2. Production Contract & Boundary Verification Findings

Full inspection of `agent/internal/storage/{sqlite,sequence_ledger,scan_status_retention,loss_accounting}.go`, `agent/internal/ingestion/engine.go`, `agent/internal/detection/{engine,durable_status}.go`, `agent/internal/forwarder/forwarder.go`, `agent/internal/resourcereport/shutdown_pipeline.go`, `agent/internal/qualification/harness.go`, and `agent/internal/batchproto/{common,store,pipeline}.go` identified six parity preconditions required once **A–J** are approved:

1. **`AckScanStatusBatch` SHA-256 & Conflict Guard (`scan_status_retention.go:900-960` vs `batchproto/store.go:1400-1420`):** Prototype `opAckScanStatuses` updates status rows without loading current transport state, verifying canonical `PayloadSHA256()`, or preserving `conflicted` / `acked` / `CONFLICT` immutability.
2. **Typed Commit-Boundary Error Preservation (`ingestion/engine.go:212-315` vs `batchproto/store.go:1091-1104`):** `ingestion.Engine.ProcessEvent` distinguishes ONLY `ErrStoreFailedBeforeCommit` (clean drop) vs `ErrStoreUncertain` (3 bounded retries -> `MoveToDLQ("uncertain_commit")` -> `appendEmergencySpill` -> fatal fallback); raw context errors or simulated storage errors without wrapping drop without retry/DLQ/spill (`"unknown_storage_error"`).
3. **`enforceQuotaLocked` (`50 MiB`) & `CRITICAL`/`FATAL` Bypass (`sqlite.go:904-933, 1176-1201, 1654-1923` vs `batchproto/store.go:619-635`):** `batchproto`'s `maybeEnforceQuotaLocked` (`32` ops / `>=85%` physical triad) is advisory only. Production requires hard non-`CRITICAL` rejection (`safeRecordRejectedLossLocked`, `SignalTypeStorageRejected`, `ErrStoreFailedBeforeCommit`) and `CRITICAL`/`FATAL` bypass tracking (`critical_emergency_writes_total`, `SignalTypeStorageEmergency`).
4. **Cross-Op Prerequisite Dependency in `SAVEPOINT` Mode (`batchproto/store.go:1278-1386`):** `BatchItem` isolates Event+Findings+ScanStatus atomically per savepoint and leaves `agent_state.next_seq_no` intact on rollback; however, mixed batches in `runIsolatedSavepointTx` must propagate failed `EventID`/`StatusID` keys to abort downstream dependent ops within that same tx.
5. **Identity, Bounds & Evidence Ref Parity (`sqlite.go:1022-1026, 2249-2285`, `durable_status.go:120-141`, `loss_accounting.go:1083-1133`):** Production must retain RFC 4122 UUIDv5 `DeterministicScanStatusID`, `DurableScanStatus.CheckBounds()`, `scanStatusQuotaSeverity()`, `compactEvidenceRefsTx` (`maxEvidenceLossRefRows = 256`), and tenant-scoped `finding_evidence_refs` updates on `RemoveEvent`.
6. **Shutdown & `resourcereport` Lock Contract (`shutdown_pipeline.go:66-248`):** `ExecuteShutdown` stops `Ingestion` and `Forwarder` (Steps 3–4), runs `PreStorageCloseFlush` (`ExternalLossBridge.CloseAndFlush`, Step 5b), `InspectDurableStorage` (Step 7), and `InspectRetentionReadiness` (`s.mu.TryLock()`, Step 8) before `Storage.Close()` (Step 9) under a `10s` deadline.

Additional mock alignment note observed in source (`qualification/harness.go:352-367`): the unmodified harness HTTP mock returns `404` on `/v1/scan-statuses` (`MarkScanStatusTransportFailed`), whereas `batchproto/pipeline.go:909-926` serves `200 OK` on `/v1/scan-statuses` (`scan_statuses_acked = 30,000` / `6,000`).

---

## 3. Multi-Window Metrics Recomputed From External Artifacts

Computed directly over per-second samples (`measurements.jsonl` in `20261207-155241` and `20261210-171500`; `samples.jsonl` in `20261210-194500`, discrete nearest-rank percentiles and 60-sample sliding write-I/O window):

| Run | Scenario | Full Mean CPU | Burst Mean CPU | `p50` / `p95` / `p99` CPU | `1s` Peak CPU | Full Mean WIO (`KiB/s`) | Max `60s` MovAvg WIO (`KiB/s`) | Burst Mean WIO (`MiB/s`) | `1s` Peak WIO (`MiB/s`) |
|---|---|---|---|---|---|---|---|---|---|
| `2026-12-07` Unbatched Baseline | S3 (`15m`, `n=900`, `n_burst=300`) | `23.41%` | `55.05%` | `3.50%` / `58.00%` / `58.50%` | `62.00%` | *n/a* | *n/a* | *n/a* | *n/a* |
| `2026-12-10` Unbatched `production_supervisor` | S3 (`15m`, `n=900`, `n_burst=300`) | `17.84%` | `51.03%` | `0.50%` / `54.50%` / `55.50%` | `56.50%` | `4,290.03` | `6,735.40` | `12.18` | `15.05` |
| `2026-12-10` Isolated Strategy C Prototype | S3 (`15m`, `n=900`, `n_burst=300`) | `8.81%` | `19.81%` | `4.50%` / `27.00%` / `29.00%` | `30.50%` | `1,125.24` | `1,844.87` | `3.28` | `4.30` |
| `2026-12-07` Unbatched Baseline | S4 (`5m`, `n=300`, `n_burst=30`) | `11.82%` | `52.10%` | `0.50%` / `57.50%` / `58.00%` | `58.50%` | *n/a* | *n/a* | *n/a* | *n/a* |
| `2026-12-10` Unbatched `production_supervisor` | S4 (`5m`, `n=300`, `n_burst=30`) | `5.63%` | `48.45%` | `0.50%` / `53.00%` / `55.50%` | `56.50%` | `2,389.17` | `4,076.60` | `20.85` | `27.06` |
| `2026-12-10` Isolated Strategy C Prototype | S4 (`5m`, `n=299`, `n_burst=30`) | `3.60%` | `22.10%` | `1.50%` / `22.00%` / `23.50%` | `36.50%` | `403.01` | `764.40` | `3.90` | `4.79` |

Key engineering observation: even in the isolated Strategy C prototype, Scenario 3 (`15m`, 30k events) still produces `1,125.24 KiB/s` full-scenario mean write I/O and `1,844.87 KiB/s` max 60s moving average (`> 500 KB/s`), and Scenario 4 (`5m`, 6k events) produces `764.40 KiB/s` max 60s moving average (`> 500 KB/s`) alongside `36.50%` 1s peak CPU (`> 30%`). Strategy C reduces write amplification markedly (`~3.8x–6.1x`), but semantics decisions **I** & **J** plus write-volume reduction during scan-status ACKs remain critical.

---

## 4. Verification Runs Executed on Unmodified Code (`2026-12-11`)

### Windows (`windows/amd64`, MSYS2 `mingw64` CGO, `CGO_ENABLED=1`)
- `go vet ./agent/...` -> **PASS** (exit `0`)
- `go test -race -count=1 -timeout 600s ./agent/internal/batchproto/...` -> **PASS** (`31.277s`, includes 12 crash-injection scenarios)
- `go test -race -count=1 -timeout 600s ./agent/internal/ingestion/... ./agent/internal/forwarder/... ./agent/internal/qualification/... ./agent/internal/resourcereport/...` -> **PASS** (`7.405s`, `5.639s`, `9.358s`, `7.094s`)
- `go test -race -count=1 -timeout 600s ./agent/internal/eventqueue/... ./agent/internal/governor/...` -> **PASS** (`2.582s`, `132.264s`)
- `go test -race -count=1 -timeout 300s -run TestClosedLoopGovernor ./agent/internal/integration/...` -> **PASS** (`13.650s`)
- `go test -count=1 -timeout 600s ./agent/internal/detection/...` -> **PASS** (`156.489s`, non-race)
- `go test -count=1 -timeout 600s ./agent/internal/storage/...` -> **PASS** (`130.870s`, non-race)
- `go build -o ... ./agent/cmd/endpoint` & `go build -tags="qualification" -o ... ./agent/cmd/qualify_proto` -> **PASS** (exit `0`)
- **Observed Windows Failures / Timeouts:**
  - `go test -race -count=1 -timeout 600s ./agent/internal/detection/...` -> **TIMEOUT** at `605.591s` in `TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix` (`9m35s` elapsed under `-race`).
  - `go test -race -count=1 -timeout 600s ./agent/internal/integration/...` -> **FAIL** (`600.375s`): `TestDeliveryBoundary_DuplicateAckAndRetry` failed at `delivery_boundaries_test.go:320: timeout waiting for condition: attempt 2 completed` (`2.36s`), plus `TestPhase3_DetectionPipeline_Stress` timed out at `9m24s` under `-race`.
  - `go test -count=1 -timeout 600s ./agent/internal/integration/...` (non-race) -> **FAIL** (`389.657s`): `TestWorkload_WindowsMeasurementReports/Scenario_Idle` exceeded its `13s` budget (`duration 3s + 10s slack`, `13.05s` elapsed) immediately after `Endpoint Agent shutdown sequence initiated`.

### Constrained Linux Container (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g --memory-swap=2g`, `go1.26.11 linux/amd64`, `yara_x_capi 1.20.0`, `:ro` workspace bind mount copied to `/work`)
- `go vet ./agent/...` -> **PASS**
- `go build -o /tmp/endpoint ./agent/cmd/endpoint` (`17,170,848 B`) & `go build -tags="qualification,yara_x" -o /tmp/qualify_proto ./agent/cmd/qualify_proto` (`17,148,344 B`) -> **PASS**
- `go test -race -count=1 -timeout 300s ./agent/internal/batchproto/... ./agent/internal/ingestion/... ./agent/internal/forwarder/... ./agent/internal/resourcereport/... ./agent/internal/qualification/... ./agent/internal/eventqueue/...` -> **PASS** (`31.433s`, `2.007s`, `5.986s`, `1.537s`, `10.168s`, `1.307s`)
- `go test -race -count=1 -timeout 600s ./agent/internal/governor/... ./agent/internal/cgroup/...` -> **PASS** (`127.215s`, `1.022s`)
- `go test -race -count=1 -timeout 300s -run TestClosedLoopGovernor ./agent/internal/integration/...` -> **PASS** (`9.102s`)
- `go test -count=1 -timeout 600s ./agent/internal/storage/...` -> **PASS** (`66.353s`, non-race)
- `go test -count=1 -timeout 600s ./agent/internal/detection/...` -> **PASS** (`100.680s`, non-race, native `yara_x_capi 1.20.0`)
- `go vet ./server/...` & `go test -race -count=1 -timeout 120s ./server/internal/api/... ./server/internal/config/... ./server/cmd/api/...` -> **PASS** (`1.447s`, `1.015s`, `1.020s`)
- **Observed Linux Timeout:**
  - `go test -race -count=1 -timeout 600s ./agent/internal/storage/...` -> **TIMEOUT** at `600.078s` inside `TestStorage_50MiB_20EPS_QuotaCompactionAndRetention`.

### Remaining Unverified / Blocked Scope
- Production Strategy C integration and post-integration Scenario 1/2/3/4/5 qualification (blocked on Decisions **A–J** approval).
- Live PostgreSQL + Valkey central verification and physical ARM64/x86 low-spec hardware eMMC endurance qualification.
