# Phase 4.3.8B — Final `SQLiteGroupWriter` Design Review, Authorization Preparation & Production Integration Plan

- **Date:** 2026-12-12
- **Authorization Status:** **AUTHORIZED BY PROJECT OWNER (2026-12-12, PROJECT CONVERSATION) FOR FEATURE-FLAGGED PRODUCTION INTEGRATION (DISABLED BY DEFAULT).** Decisions **A–D, F–G, I–J** are **APPROVED** and Decisions **E, H** are **APPROVED WITH MODIFICATION** below. Zero unresolved storage/retention/quota budget policies (`StorageBudgetBytes = 0`, `50 MiB` SQLite quota, retention/compaction, memory budgets, physical hardware criteria) are altered by this authorization.
- **Phase Posture:** **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**; `StorageBudgetBytes = 0`; `SQLiteStorage.quotaBytes = 50 MiB`; `PRAGMA journal_mode = WAL`; `PRAGMA synchronous = NORMAL`.
- **Related Documents & Evidence:**
  - `docs/decisions/PHASE4_3_7_SQLITE_BATCHING_DESIGN.md`
  - `docs/evidence/phase4/phase_4_3_6_closed_loop_qualification.md`
  - `docs/evidence/phase4/phase_4_3_7_sqlite_batching_evidence.md`
  - `docs/evidence/phase4/phase_4_3_8_approval_gate_and_verification.md`
  - `docs/evidence/phase4/phase_4_3_8a_prototype_parity_qualification.md`
  - `docs/evidence/phase4/low_spec_acceptance_criteria.md`
  - External evidence bundles (outside repo): `OTSOC-phase4-qualification-20261210-171500`, `OTSOC-phase4-qualification-20261210-194500`, `OTSOC-phase4-qualification-20261211-211000`.

---

## Section A — Independent Source-Level Parity Audit (Production vs `agent/internal/batchproto`)

An independent line-by-line source inspection of `agent/internal/batchproto/{common,quota,store}.go` against production `agent/internal/storage/{sqlite,scan_status_retention,sequence_ledger,loss_accounting,queue_loss_bridge,retention_readiness}.go`, `agent/internal/detection/{engine,durable_status}.go`, `agent/internal/ingestion/engine.go`, `agent/internal/forwarder/forwarder.go`, and `pkg/events/scan_status.go` verified that the major Phase 4.3.8A remediation goals hold structurally inside the prototype, **while uncovering 8 concrete remaining semantic deltas that MUST be closed during production integration**.

| Parity Area | Production Authority (`agent/internal/...`) | Prototype Implementation (`agent/internal/batchproto/...`) | Verification Verdict & Remaining Production-Integration Deltas |
|---|---|---|---|
| **A. Scan-status payload SHA-256 & conflict protection** | `scan_status_retention.go` (`GetPendingScanStatuses`, `loadScanStatusTransportStateTx`, `isTerminalTransportState`, `AckScanStatusBatch`, `MarkScanStatusTransportFailed`), `sqlite.go` (`stmtUpsertScanStatus`), `pkg/events/scan_status.go` (`DeterministicScanStatusID`, canonical hash) | `store.go` (`stmtUpsertScanStatus`, `AckScanStatusBatch` canonical payload SHA-256 verification, conflict & already-acked checks) | **PARTIAL / 2 DELTAS:**<br>1. `sqlite.go` `stmtUpsertScanStatus` `ON CONFLICT(tenant_id, source_event_id) DO UPDATE` resets **8** transport/ack columns (`status_acked`, `status_acked_at`, `transport_attempt_count`, `next_transport_attempt_at`, `last_transport_error`, `transport_conflict`, `transport_conflict_reason`, `transport_state`) when a rescan modifies payload; `batchproto` `stmtUpsertScanStatus` omits resetting the 5 middle retry/conflict columns.<br>2. `scan_status_retention.go` `MarkScanStatusTransportFailed` adds deterministic `%10s` retry backoff jitter absent in `batchproto`'s `execMarkScanStatusFailedTx`; `MarkScanStatusTransportConflict` & `MarkScanStatusTransportPermanentFailure` bypass `writerCh` via direct `s.mu` acquisition. |
| **B. Typed `ErrStoreFailedBeforeCommit` & `ErrStoreUncertain`** | `sqlite.go` (`Store`, `StoreScanStatus`, `RemoveEvent`), `ingestion/engine.go`, `detection/durable_status.go` | `common.go`, `store.go` (`awaitOp`, `runGroupCommitTx`, `runIsolatedSavepointTx`) | **PARTIAL / 2 DELTAS:**<br>1. `execEventsOnlyTx` invokes `verifyIdempotentEventMatch`, but `execCoordinatedAtomicBatchTx` (`stmtDupEvent`) only selects `event_id` without comparing payload/identity, omits `stmtDupDLQ` lookup on `it.Findings`, and `prepareEventPayload` keeps/overwrites `DeviceID`/`StreamGenerationID` instead of rejecting incoming non-empty stream/device mismatches (`ev.DeviceID != s.deviceID` or `ev.StreamGenerationID != activeGenID`).<br>2. Direct `MarkFailed` / mutation helpers bypass `writerCh` under `s.mu`. |
| **C. 50 MiB quota, loss accounting & `CRITICAL`/`FATAL` bypass** | `sqlite.go` (`enforceQuotaLocked`, `evaluatePrefixBlockageSignalLocked`, `StoreScanStatus` `delta >= 64 B` estimate), `loss_accounting.go` (`recordRejectedBeforeCommitLocked`, `recordLossGroupsTx`, `compactLossLedgerOnePairTx`, `upsertOverflowBucketTx`, 98-row `telemetry_loss_unattributed_overflow`), `queue_loss_bridge.go` (`RecordExternalLossBatch`) | `quota.go` (`QuotaBytes = 50 MiB`, `QuotaCheckEveryOps = 32`, `quota.go:454-460, 685, 756-764`), `store.go` (`executeWriterBatch`) | **PARTIAL / 3 DELTAS:**<br>1. Under `STORAGE_EMERGENCY`, `executeWriterBatch` rejects an entire `*writeOp` if any item in the op triggers rejection, rather than splitting heterogeneous batches per item (`CRITICAL`/`FATAL` admitted, non-critical rejected with loss accounting).<br>2. When `telemetry_loss_ranges > 256`, `quota.go` hard-deletes oldest rows instead of rolling counts into Slice 3's `telemetry_loss_attribution_rollups` + 98-row `telemetry_loss_unattributed_overflow`.<br>3. `quota.go` normalizes blank `tenantID`/`source` to `"unknown"` before checking attribution (suppressing `SignalTypeStorageAttributionDegraded`), logs `physical=0`, omits `StoreScanStatus` `delta >= 64 B` size tracking, omits post-commit `evaluatePrefixBlockageSignalLocked`, and `ExternalLossBridge.RecordExternalLossBatch` bypasses `writerCh`. |
| **D. `SAVEPOINT` prerequisite dependency propagation** | Sequential synchronous transactions in `sqlite.go` guarantee parent `Store()` precedes `StoreScanStatus()` / `RemoveEvent()` / `AckScanStatusBatch()` / `MoveToDLQ()` | `store.go` (`expandBatchForIsolation`, `runIsolatedSavepointTx`, `unitPrerequisiteFailure`, `recordUnitFailureDeps`) | **PARTIAL / 1 DELTA:**<br>1. `unitPrerequisiteFailure` checks `extractEvidenceIDs` only on `it.Findings` (not on standalone `it.Event` where `Category == "detection/finding"`), and its prerequisite SQL check omits `AND tenant_id = ?` tenant scoping. |
| **E. UUIDv5 identity, bounds, severity & evidence refs** | `pkg/events/scan_status.go` (`DeterministicScanStatusID`, `DurableScanStatus.CheckBounds`), `sequence_ledger.go` (`validatePartialScanStatusIdentity`, `resolveScanStatusTargetLocked`), `detection/engine.go` (`Store(finding)`), `sqlite.go` (`indexFindingEvidenceTx`), `loss_accounting.go` (`maxEvidenceLossRefRows = 256`) | `common.go`, `store.go` | **CRITICAL INTEGRATION DELTA:**<br>1. **Production `detection.Engine.Evaluate` persists findings individually via `e.db.Store(ctx, finding)`** (not via `BatchItem.Findings`). In `batchproto`, `execCoordinatedAtomicBatchTx` calls `indexFindingEvidenceBatchTx` only for `it.Findings` and skips indexing when `it.Event.Category == "detection/finding"`. Production integration **MUST** run `indexFindingEvidenceTx` for all `detection/finding` events regardless of entry method.<br>2. `resolveScanStatusTargetInTx` in `batchproto` falls back to accepting unknown/unattributed `(dev, gen, seq)` instead of enforcing production's `"unknown sequence"` rejection when explicit sequence coordinates do not match `events`/DLQ/ledger. |
| **F. Shutdown flush, retention inspection, lock ordering & close** | `resourcereport/shutdown_pipeline.go` (Steps `1–10`), `retention_readiness.go` (`tryLockContext` polling `s.mu.TryLock()` every `2ms` for `2s`), `queue_loss_bridge.go` (`CloseAndFlush`) | `store.go` (`ShutdownTimeout = 10s`), `pipeline.go`, `parity_and_receiver_test.go` | **DESIGN INVARIANT IDENTIFIED:**<br>Production `InspectRetentionReadinessForTenant` acquires `s.mu.TryLock()`. Therefore, production **`writerLoop` MUST NOT acquire `s.mu`** (eliminating AB-BA lock inversion when `Flush()`/`Close()` or readiness inspection interacts with `s.mu`), `PreStorageCloseFlush` (Step 5b) must drain `writer.Flush(ctx)` before Steps 7–8, and Step 9 (`Storage.Close()`) must join `writerWg.Wait()` before `s.db.Close()`. |

---

## Section B — Strategy C Transaction-Boundary Audit

Inspected `batchproto/store.go` (`WriterQueueCap = 256`, `MaxBatchSize = 64`, `WriterLinger = 15ms`, caller `MaxBatchWait = 50ms`, `QuotaCheckEveryOps = 32`), `commitSequenceBatchTx`, `advanceWatermarkContiguousTx`, and `crash_matrix_test.go`:

1. **Operation Ordering & Group Commit (`runGroupCommitTx`):**
   - `writerLoop` accumulates up to `64` pending `*writeOp` units within `WriterLinger = 15ms` and attempts a single fast group `BEGIN IMMEDIATE ... COMMIT` transaction across all units in the batch.
   - Reads remain outside the batch mailbox or happen synchronously against WAL consistency (`MaxOpenConns(1)` serialization must be handled carefully so concurrent read helpers cannot starve or contend with `writerLoop`).
2. **Outer Transaction Abort vs `SAVEPOINT` Fallback (`runIsolatedSavepointTx`):**
   - If the fast group transaction succeeds and commits, every operation in the group receives commit confirmation **strictly after `tx.Commit()` returns `nil`** — never on channel enqueue or linger pickup.
   - If the group transaction returns a non-fatal / item-level error (rather than unrecoverable outer failure like read-only/corrupt/uncommitted `Commit()`), Strategy C rolls back the failed fast group tx, marks outer state unpersisted, and invokes `runIsolatedSavepointTx`, which executes `expandBatchForIsolation` (`opCoordinated` atomic units vs individual `SAVEPOINT` units).
   - If the outer `COMMIT` itself returns an error (`ErrStoreUncertain`), Strategy C must **never** return success for any operation inside that batch; uncertainty must surface as `ErrStoreUncertain` (covered by crash matrix uncertain-commit tests).
3. **Failed Prerequisite Propagation (`unitPrerequisiteFailure` + `recordUnitFailureDeps`):**
   - Tracks failed `EventID` and `StatusID` within the same isolated batch so that if `Store(event)` or `MoveToDLQ` fails at its `SAVEPOINT`, dependent `opStoreScanStatuses`, `opRemoveEvents`, `opAckScanStatuses`, and `opMoveToDLQ` entries referencing the failed prerequisite do **not** advance downstream state (e.g., cannot remove an event whose finding/scan-status prerequisite failed, nor ACK a scan status whose upstream record failed).
   - **Required Production Fix Before Activation:** Extend prerequisite evidence/tenant checks to `detection/finding` events arriving via standalone `Store()` (`Event.Category == "detection/finding"`) and enforce `tenant_id = ?` in all SQL prerequisite lookups.
4. **Independence of Remote ACKs (`RemoveEvent` vs `AckScanStatusBatch`):**
   - Forwarding event removal (`RemoveEvent` after ingest receipt) and scan-status ACK (`AckScanStatusBatch` after `/v1/scan-statuses` persistence confirmation) remain **logically decoupled transitions** driven by independent forwarder loops (`ingest` path vs `scan-status` path). Grouping them into the same physical SQLite WAL commit does **not** couple their domain triggers: `RemoveEvent` fires only on ingest acceptance, and `AckScanStatusBatch` fires only on explicit remote scan-status acknowledgement (`conflict`/`retry` states preserved independently).
5. **Watermarks (`advanceWatermarkContiguousTx`), DLQ, & Emergency Spill:**
   - Contiguous sequence watermarks advance inside the transaction only when sequence records commit monotonically without gaps; uncommitted/rolled-back savepoints hold the watermark at the contiguous prefix.
   - `Store()` callers handle storage rejection / emergency spill (`CRITICAL`/`FATAL` bypass) according to `ErrStoreFailedBeforeCommit` vs `ErrStoreUncertain`; per-item critical filtering must be added before production integration so non-critical items reject cleanly without blocking co-batched `CRITICAL`/`FATAL` events.
6. **Cancellation After Pickup:**
   - Once `writerLoop` pops an op from `writerCh`, cancelling the caller's `ctx` after transaction pickup must **not** abort the in-flight group commit for sibling callers (the SQLite commit completes cleanly for siblings while respecting deterministic shutdown/context boundaries in the caller wait helper).

---

## Section C — Receiver Semantics Audit (Modes A–F & Four-Tier Durability Boundary)

Inspected `agent/internal/batchproto/receiver.go` (`QualificationReceiver`, Modes A–F, `ReceiverAccounting`), `agent/internal/forwarder/forwarder.go`, `agent/internal/qualification/harness.go`, and `server/internal/api/{ingest,scan_status}.go`:

### 1. Four-Tier Durability Boundary Model

| Tier | Component & Action | What It Guarantees | What It Does **NOT** Guarantee |
|---|---|---|---|
| **1. Local SQLite Commit** | Edge `SQLiteGroupWriter` `tx.Commit()` returns `nil` (`events`, `detection_scan_status`, `sequence_ledger`) | Crash-safe WAL persistence on edge storage; safe for edge retry and local watermark tracking | Does **not** imply central transmission, remote HTTP receipt, or central PostgreSQL persistence |
| **2. Remote HTTP Receipt** | Edge receives HTTP `200`/`202` (or queued `202` receipt later queried) from receiver/API | Transport delivery reached the receiver HTTP handler and passed request parsing (`ReceiverAccounting.RemoteScanStatusHTTPRequests`) | HTTP `202` or transport-only receipt alone does **not** prove central PostgreSQL commit unless backed by durable central persistence |
| **3. Central Database Durable Commit** | PostgreSQL `COMMIT` succeeds on `server/cmd/api` / `worker` (`scan_status_acks`, `events`) | Durable central RDBMS storage surviving central process restart (**currently `central_durability_verified: false` in `batchproto` mock**) | **UNVERIFIED** in isolated local qualification (`QualificationReceiver` is in-memory HTTP mock; live PG/Valkey requires CI / Docker integration stack) |
| **4. Explicit Remote ACK** | Edge calls `AckScanStatusBatch` **after** remote persistence confirmation / authoritative ACK payload | Safe local state transition to `status_acked = 1`, payload SHA-256 lock, and retry/backoff completion | Must **never** fire on HTTP `404`, network timeout, disconnect without receipt confirmation, or unconfirmed HTTP `202` |

### 2. Receiver Modes A–F Verification

- **Mode A (`mode_a_ack`):** Mock HTTP `/v1/ingest` (`202`) and `/v1/scan-statuses` (`200` after in-memory commit tracking, `central_durability_verified: false`) confirm explicit ACK (`2,400/2,400` in 200 EPS benchmark). Still marked `central_durability_verified: false` to prevent over-claiming PostgreSQL durability.
- **Mode B (`mode_b_404`):** Returns HTTP `404` on `/v1/scan-statuses`, reproducing the existing `qualification/harness.go` 404 gap so retry/backoff paths stay exercised (`scan_statuses_acked = 0`, `remote_scan_status_404_count > 0`, events still conserved without premature local ACK or loss).
- **Mode C (`timeout`):** Simulates request timeout; forwarder retains pending status for retry without ACK corruption.
- **Mode D (`disconnect_after_receipt`):** Mock drops TCP connection after recording receipt; forwarder sees transport failure, retries idempotently without duplicate data loss.
- **Mode E (`duplicate_ack`):** Re-delivers ACK responses for already-acked statuses; `AckScanStatusBatch` canonical SHA-256 verification treats matching replays idempotently while flagging payload divergence as `transport_conflict`.
- **Mode F (`ambiguous_202_and_receipt`):** Returns HTTP `202` initially without claiming completion until explicit receipt confirmation resolves outcome (`remote_scan_status_202_queued_count` & `remote_scan_status_receipt_queries` tracked separately in `ReceiverAccounting`).

> **Mandatory Claim Constraint:** Central PostgreSQL / Valkey end-to-end durability **MUST remain marked `UNVERIFIED`** for `batchproto` and local qualification until executed against real PostgreSQL + Valkey containers (e.g., CI integration workflow or live Compose stack).

---

## Section D — 200 EPS Performance Evidence Reconciliation & Cross-Rate Normalization

Reconciled Phase 4.3.7 (`OTSOC-phase4-qualification-20261210-194500`, Dec 10) against Phase 4.3.8A (`OTSOC-phase4-qualification-20261211-211000`, Dec 11), both executed in Linux Docker CGO (`--cpus=2 --memory=2g`, `go1.26.11`, `12s` target window, `-finding-every=20`, `-forward-statuses=true`):

### 1. Exact 200 EPS Comparison (`194500` vs `211000`)

| Metric | `194500` Baseline | `211000` Baseline | `194500` Strategy C | `211000` Strategy C | `211000` C vs `194500` C | `211000` C vs `211000` Base |
|---|---:|---:|---:|---:|---:|---:|
| Wall Duration (`s`) | `23.114` | `12.099` | `12.077` | `12.061` | `-0.13%` | `-0.31%` |
| Achieved EPS | `103.83` (saturated) | `198.36` | `198.72` | `198.99` | `+0.14%` | `+0.32%` |
| Committed / Acked Rows (`ev+f+ss+rem+ack`) | `9,840` | `9,840` | `9,840` | `9,840` | `0.00%` (identical) | `0.00%` |
| Total Process Write Bytes (`B`) | `295,768,064` (`282.07 MiB`) | `290,070,528` (`276.63 MiB`) | `45,604,864` (`43.49 MiB`) | `46,993,408` (`44.82 MiB`) | **`+3.04%` (`+1.32 MiB`)** | **`-83.80%`** |
| Avg Write I/O (`KB/s`, `1,000 B/s`) | `12,795.9` | `23,974.7` | `3,776.1` | `3,896.3` | **`+3.18%` (`+120.2 KB/s`)** | **`-83.75%`** |
| Avg Write I/O (`KiB/s`, `1,024 B/s`) | `12,496.0` | `23,412.8` | `3,687.6` | `3,805.0` | `+3.18%` | `-83.75%` |
| Normalized Write (`B / event`) | `123,236.7` | `120,862.7` | `19,002.0` | `19,580.6` | **`+3.04%`** (`+578.6 B`) | `-83.80%` |
| Normalized Write (`B / DB row`) | `30,057.7` | `29,478.7` | `4,634.6` | `4,775.8` | `+3.05%` | `-83.80%` |
| Commit Count (`tx/ev`) | `7,502` (`3.1258`) | `8,589` (`3.5788`) | `482` (`0.2008`) | `524` (`0.2183`) | **`+8.71%` (`+42` tx)** | **`-93.90%`** |
| Bytes / Commit (`B / tx`) | `39,425` | `33,772` | `94,616` | `89,682` | `-5.21%` | `+165.55%` (more ops/tx) |
| Coalesced Group Batches | `0` | `0` | `22` | `1` | `-21` batches | N/A |
| Quota Checks Executed | `4,920` | `4,920` | `169` | `58` | **`-65.68%`** | `-98.82%` |
| Avg / Peak CPU (`%`) | `54.08 / 57.00` | `52.65 / 56.00` | `23.35 / 27.00` | `11.23 / 13.00` | **`-51.9%` / `-51.9%`** | `-78.67%` / `-76.79%` |
| Commit Latency `p50` / `p99` (`ms`) | `5.965 / 26.603` | `2.369 / 10.935` | `3.341 / 21.289` | `1.997 / 10.312` | `-40.2%` / `-51.6%` | `-15.7%` / `-5.7%` |
| Peak WAL / Final DB (`MiB`) | `3.98 / 1.43` | `3.97 / 1.36` | `4.11 / 1.34` | `4.12 / 1.34` | `+0.01 / 0.00 MiB` | `+0.15 / -0.02 MiB` |

### 2. Root-Cause Reconciliation of the `43.49 MiB -> 44.82 MiB` (`+3.04%`) Delta & Rate Discrepancy

1. **Clarification on Write-I/O Rate (`3,896.3 KB/s` vs `3,776.1 KB/s`):**
   - Relative to **`211000` Baseline `200 EPS` (`23,974.7 KB/s`)**, Strategy C reduced write I/O rate by **`83.75%`** (`23,974.7 -> 3,896.3 KB/s`) and total bytes by **`83.80%`** (`276.63 -> 44.82 MiB`).
   - However, relative to **`194500` Strategy C (`3,776.1 KB/s`, `43.49 MiB`)**, **`211000` Strategy C (`3,896.3 KB/s`, `44.82 MiB`) did NOT improve write rate — both total bytes (`+3.04%`) and average write rate (`+3.18%`, `+120.2 KB/s`) increased together** over virtually identical ~`12.06–12.08s` runs. (Meanwhile, Baseline `200 EPS` appeared to jump from `12,795.9 KB/s` to `23,974.7 KB/s` because `194500` Baseline stalled over `23.114s` at `103.83 EPS`, whereas `211000` Baseline completed in `12.099s` at `198.36 EPS` with slightly fewer total bytes: `282.07 -> 276.63 MiB`.)
2. **Factors Verified Not Responsible:**
   - **Workload / Drain Duration:** Virtually identical (`12.077s` vs `12.061s`; `-0.016s`), and identical row counts (`2,400` events, `120` findings, `2,400` scan statuses, `2,520` removals, `2,400` acks).
   - **WAL / DB Final Checkpoint Growth:** `final_db_bytes` (`1.34 MiB`) and `peak_wal_bytes` (`4.11` vs `4.12 MiB`) changed by less than `8 KiB`.
3. **Actual Cause (Identical Effect Observed Across Strategies A, B, and C):**
   - Lower host/container scheduling contention and reduced quota check frequency (`169 -> 58` quota checks in Strategy C, `avg_cpu: 23.35% -> 11.23%`, `p50 commit: 3.341ms -> 1.997ms`) allowed `writerLoop` to commit slightly faster with less queue accumulation (`group_coalesced_batches: 22 -> 1`), yielding **`+42` more SQLite transactions (`482 -> 524`, `+8.71%`)** plus 4.3.8A `scan_status_transport_state` / SHA-256 verification work inside Mode A ACK transactions.
   - Across all three strategies on `211000` vs `194500`, CPU dropped (`~48–52%`), commit counts rose (`A: 1428->1604`, `B: 642->675`, `C: 482->524`), and total bytes written rose proportionally (`A: +6.7%`, `B: +3.2%`, `C: +3.04%`) because each SQLite WAL commit appends commit frames and dirty B-tree/index pages even as `bytes/tx` decreased (`94,616 -> 89,682 B/tx`).
4. **Full Cross-Rate Comparison (`211000` Corrected Suite, `12s` Windows, Mode A ACK):**
   - `20 EPS`: Baseline `2,364.4 KB/s` (`26.96 MiB`, `984` commits, `117,811 B/ev`, `6.31%` CPU) -> Strategy C `1,119.4 KB/s` (`12.81 MiB`, `423` commits, `55,979 B/ev`, `3.42%` CPU).
   - `74.59 EPS`: Baseline `9,038.7 KB/s` (`103.39 MiB`, `3,658` commits, `121,127 B/ev`, `22.18%` CPU) -> Strategy C `2,098.9 KB/s` (`24.10 MiB`, `532` commits, `28,237 B/ev`, `6.48%` CPU).
   - `100 EPS`: Baseline `12,139.4 KB/s` (`138.91 MiB`, `4,881` commits, `121,382 B/ev`, `29.38%` CPU) -> Strategy C `2,643.6 KB/s` (`30.34 MiB`, `528` commits, `26,515 B/ev`, `7.60%` CPU).
   - `200 EPS` (Mode B 404): `179.56 EPS` (`13.366s`), `50.01 MiB`, `3,923.4 KB/s`, `568` commits, `0` scan-status ACKs, `0` dropped events.

> **Physical Flash Disclaimer:** All write-I/O measurements reflect Linux OS process `write_bytes` / page-cache WAL activity inside Docker/overlay2. Physical NAND flash write amplification factor (WAF), FTL erase counts, and eMMC wear **cannot** be claimed reduced without direct hardware SMART / `ext_csd` testing on target industrial storage.

---

## Section E — Acceptance-Window Decision Document (Metrics, Windows & Units)

Measured Scenario 3 and Scenario 4 telemetry from `OTSOC-phase4-qualification-20261210-194500/scenarios/.../samples.jsonl` (`strategy_c`, `production_supervisor`, `--cpus=2 --memory=2g`) exposes why selecting an arbitrary averaging window creates misleading PASS/FAIL verdicts:

### 1. Empirical Window Comparison (Scenario 3 & Scenario 4 under Strategy C)

| Scenario & Proposed Criterion | Full-Run Mean | Max 60s Moving Avg | Scheduled Burst-Window Mean | Active (`>100 KB/s`) Mean | `p95` | `p99` | `1s` Peak |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Scenario 3 CPU (`<= 20%`)** (`10 × 30s` @ `100 EPS`, `900s`) | `8.82%` *(PASS)* | `16.21%` *(PASS)* | `19.81%` (`n=300`) *(PASS, thin margin)* | `19.25%` (`n=311`) *(PASS)* | `27.00%` *(FAIL)* | `29.00%` *(FAIL)* | `30.50%` *(FAIL)* |
| **Scenario 4 CPU (`<= 30%`)** (`3 × 10s` @ `200 EPS`, `300s`) | `3.59%` *(PASS — 10:1 dilution)* | `5.33%` *(PASS — 6:1 dilution)* | `22.10%` (`n=30`) *(PASS)* | `20.32%` (`n=33`) *(PASS)* | `22.00%` *(PASS)* | `23.00%` *(PASS)* | `36.50%` *(FAIL)* |
| **Scenario 3 Write I/O (`<= 500 KB/s`)** (`SI 1,000 B/s`) | `1,152.2 KB/s` (`1,125.2 KiB/s`) *(FAIL)* | `1,889.1 KB/s` (`1,844.9 KiB/s`) *(FAIL)* | `3,442.1 KB/s` (`3,361.4 KiB/s`) *(FAIL)* | `3,334.3 KB/s` (`3,256.2 KiB/s`) *(FAIL)* | `4,116.5 KB/s` (`4,020.0 KiB/s`) *(FAIL)* | `4,292.6 KB/s` (`4,192.0 KiB/s`) *(FAIL)* | `4,513.8 KB/s` (`4,408.0 KiB/s`) *(FAIL)* |
| **Scenario 4 Write I/O (`<= 500 KB/s`)** (`SI 1,000 B/s`) | **`411.3 KB/s` (`401.7 KiB/s`) *(MISLEADING PASS!)*** | `782.7 KB/s` (`764.4 KiB/s`) *(FAIL)* | `4,090.8 KB/s` (`3,994.9 KiB/s`) *(FAIL)* | `3,738.8 KB/s` (`3,651.2 KiB/s`) *(FAIL)* | `4,210.7 KB/s` (`4,112.0 KiB/s`) *(FAIL)* | `4,862.0 KB/s` (`4,748.0 KiB/s`) *(FAIL)* | `5,017.6 KB/s` (`4,900.0 KiB/s`) *(FAIL)* |

### 2. Unit Distinction (`KB/s` vs `KiB/s`)

- **`1 KB/s` (SI decimal):** `1,000 B/s` -> `500 KB/s = 500,000 B/s` (matches Linux `KB`/datasheet bandwidth and `low_spec_acceptance_criteria.md` spelling `500 KB/s`).
- **`1 KiB/s` (IEC binary):** `1,024 B/s` -> `500 KiB/s = 512,000 B/s` (`2.4%` higher byte allowance than `500,000 B/s`).
- Reports must always publish exact bytes/s alongside SI `KB/s` (primary) and IEC `KiB/s` (parenthetical) so unit conversion cannot shift a boundary verdict.

### 3. Trade-Off Analysis & Defensible Recommendations (Awaiting Owner Sign-Off in Decisions I & J)

- **Why Full-Run Mean Is Indefensible for Bursts:** Scenario 4 generates `10s` bursts across `300s` (`10%` duty cycle). Full-run averaging yields `3.59%` CPU and **`411.3 KB/s` Write I/O**, masking `4,090.8 KB/s` (`8.18x` target) during actual bursts and `782.7 KB/s` over 60s. Selecting full-run mean would merely cherry-pick idle padding to manufacture a PASS.
- **Why Raw `1s` Peak Alone Is Overly Noisy for CPU Scheduling:** Single-second `procfs` spikes (`30.50%` on S3, `36.50%` on S4) include WAL checkpoint flushes and Go runtime GC cycles rather than sustained CPU saturation; meanwhile the governor itself remains safely below `80%` (`RESOURCE-SAVER`) with zero queue starvation.
- **Recommended Defensible Policy for Owner Approval:**
  1. **Decision I — Scenario 3 (`<= 20%`) & Scenario 4 (`<= 30%`) CPU Window:** Evaluate **`Worst-Individual-Burst Mean` (mean across each scheduled `30s` burst in S3 and `10s` burst in S4) <= threshold (`20%` / `30%`)** paired with a **secondary tail guardrail (`p99` / `1s` peak <= `40%` S3, `<= 45%` S4; `0` governor starvation)**, and report all windows (`full`, `max-60s`, `burst mean`, `p95`, `p99`, `peak`) transparently.
  2. **Decision J — Sustained Write I/O (`<= 500 KB/s`, SI `500,000 B/s`):** Define **two explicit, un-gamed metrics**:
     - **Sustained I/O Rate Ceiling:** `Max 60-second rolling average <= 500 KB/s` (`500,000 B/s`) for continuous flash-queue protection (**currently FAILS** on both S3 `1,889.1 KB/s` and S4 `782.7 KB/s` — honestly showing Strategy C alone does not achieve `500 KB/s` under continuous `100–200 EPS` telemetry + ACK churn).
     - **Burst-Only Write Rate** (`3,442.1 KB/s` S3, `4,090.8 KB/s` S4) + **Cumulative Bytes/Event** (`~19.0–28.2 KB/event`) tracked diagnostically so hardware eMMC/flash endurance decisions rely on true workload duty cycle (`daily EPS * bytes/event`) rather than 5-minute idle dilution.

---

## Section F — Minimal, Non-Wholesale Production Integration Plan (Contingent on Decisions A–J)

The integration preserves `agent/internal/interfaces/interfaces.go` (`Storage`, `ScanStatusStore`, `ScanStatusAckStore`, `ScanStatusTransportStore`, `StreamIdentityProvider`) unchanged so existing mock stores, CLI tools, and unit tests compile without disruption, while introducing optional batch interfaces modeled on the repository's existing capability type-assertion pattern.

### 1. Files to Modify vs New Files

- **New Production Files (minimal, localized inside `agent/internal/storage/`):**
  1. `agent/internal/storage/batch_types.go`: Batch operation types (`CoordinatedBatchItem`, `BatchMutationResult`, capability interfaces `CoordinatedBatchStore` / `GroupWriterController` / `GroupWriterMetrics`), configuration structs (`GroupWriterConfig` with `QueueCap = 256`, `MaxBatchSize = 64`, `WriterLinger = 15ms`, `MaxBatchWait = 50ms`, `QuotaCheckEveryOps = 32`, `Enabled bool`), and health/diagnostic counters.
  2. `agent/internal/storage/group_writer.go`: Production `SQLiteGroupWriter` (mailbox loop, group commit tx, `SAVEPOINT` fallback + tenant-scoped prerequisite dependency tracking, deterministic `Flush(ctx)` & `Close()` lifecycle, closing all 8 Section A deltas).
  3. `agent/internal/storage/group_writer_test.go` + `agent/internal/storage/group_writer_crash_test.go`: Production unit, race, parity, and 12-case crash/disk-full tests running directly against `SQLiteStorage`.
- **Modified Production Files:**
  1. `agent/internal/storage/sqlite.go`: Attach optional `*SQLiteGroupWriter` (`writer`), route `Store()`, `StoreScanStatus()`, `RemoveEvent()`, `MoveToDLQ()`, and `MarkFailed()` through `writer` **when enabled** (single-op wait helper preserving `ErrStoreFailedBeforeCommit` / `ErrStoreUncertain`); update `Close()` to flush + `writer.Close()` (`writerWg.Wait()`) **before** `s.db.Close()`; reuse existing `enforceQuotaLocked`, `indexFindingEvidenceTx`, `verifyIdempotentEventMatch`, `prepareEventPayload`, `stmtUpsertScanStatus` (all 8 conflict columns), and `evaluatePrefixBlockageSignalLocked` directly (zero duplicate SQLite helper code!).
  2. `agent/internal/storage/scan_status_retention.go`: Route `AckScanStatusBatch()`, `MarkScanStatusTransportFailed()`, `MarkScanStatusTransportConflict()`, and `MarkScanStatusTransportPermanentFailure()` through `writer` when enabled, preserving `%10s` retry jitter and canonical payload SHA-256 verification.
  3. `agent/internal/storage/sequence_ledger.go`: Expose internal tx-scoped sequence helpers (`recordStoredSequenceStateTx`, `resolveScanStatusTargetTx`, `markSequenceScannedTx`, `advanceWatermarkTx`) directly to `group_writer.go` so "unknown sequence" and sequence-ledger invariants execute from one shared implementation.
  4. `agent/internal/storage/loss_accounting.go` & `agent/internal/storage/queue_loss_bridge.go`: Share `recordRejectedBeforeCommitTx` + Slice 3 `compactLossLedgerOnePairTx` (`98-row` overflow ledger) cleanly; ensure `RecordExternalLossBatch` either enqueues onto `writer` or coordinates safely around `SetMaxOpenConns(1)` and `s.mu` without AB-BA inversion; preserve attribution-degraded signal without `"unknown"` masking.
  5. `agent/internal/ingestion/engine.go`: Add bounded optional batch dequeue (up to `32` items within `<= 50ms`) **only when storage implements `CoordinatedBatchStore`**; emit per-item commit confirmations only after batch `tx.Commit()` succeeds; fall back cleanly to existing single-event `Store` loop otherwise.
  6. `agent/internal/detection/engine.go`: Ensure `detection/finding` persistence triggers shared `indexFindingEvidenceTx` inside both single `Store(finding)` and coordinated batch paths.
  7. `agent/internal/forwarder/forwarder.go`: Optional batch ACK / event removal dispatch when `writer` is enabled, keeping remote ingest receipt vs scan-status persistence ACK strictly decoupled.
  8. `agent/internal/resourcereport/shutdown_pipeline.go`: Ensure Step 5b/6 (`PreStorageCloseFlush`) flushes `GroupWriterMetrics` / pending writer queue **before** Step 7 (`InspectDurableStorage`) and Step 8 (`inspectShutdownRetentionReadiness`), and before Step 9 (`Storage.Close()`).
  9. `agent/internal/config/config.go` & `agent/cmd/endpoint/main.go`: Opt-in flag/env control for `SQLiteGroupWriter` (explicit toggle + clean fallback to existing synchronous path if rollback is needed), runtime metrics/health exposure (`MetricsSnapshot`), keeping `StorageBudgetBytes = 0` and `50 MiB` quota unchanged.

### 2. Migration, Rollback & Instrumentation Strategy

- **Schema Migration:** **None required.** Production batching uses the existing V6/Phase 4 SQLite schema (`WAL`, `synchronous = NORMAL`, existing indexes, sequence ledger, `detection_scan_status`, and loss ledger tables).
- **Safe Rollback Strategy:** Feature-gated `GroupWriterEnabled` toggle (explicit rollback to unbatched synchronous `SQLiteStorage` via config flag with zero schema downgrade, zero data loss, and full on-disk WAL compatibility).
- **Performance Instrumentation:** Export writer queue max depth, queue wait histograms, `commit_count`, `tx_per_event`, `group_coalesced_batches`, `savepoint_fallbacks`, `quota_checks_executed` (cached every `<= 32` ops with immediate re-check near `90%` / `STORAGE_EMERGENCY`), and commit latency `p50/p95/p99` inside endpoint/qualification reports.
- **Post-Integration Qualification Plan (after Decisions A–J sign-off):**
  1. Port & pass the full 12-case crash/fault matrix + 8 parity regression tests directly on production `SQLiteStorage` (`go test -race` on both Windows & native Linux CGO `libyara_x_capi`).
  2. Re-run isolated 20 / 74.59 / 100 / 200 EPS matrix & unshortened Scenario 3 (`15m`) and Scenario 4 (`5m`) in constrained Linux `--cpus=2 --memory=2g` against production `agent/cmd/endpoint` + `qualification/harness`.
  3. Archive or retire `agent/internal/batchproto/` and `agent/cmd/qualify_proto/` once production parity tests pass, keeping permanent production regression suites in `agent/internal/storage/`.
  4. Verify central PostgreSQL/Valkey durability in CI / live integration stack before removing any `central_durability_verified: false` caveat.

---

## Section G — Formal Owner Decision Packet (Decisions A–J)

> **Authorization Record (2026-12-12, Project Conversation):** The project owner explicitly authorized the Phase 4.3.8B decision package on December 12, 2026 with Decisions **E** and **H** modified as recorded below. This record reflects only the exact decisions authorized by the project owner; no signature or ungranted approval (`StorageBudgetBytes`, `50 MiB` quota change, retention/compaction, memory budgets, or physical hardware acceptance) is implied.

| ID | Decision Item | Authorized Value & Owner Modification Terms | Evidence & Risk Summary | Owner Decision |
|---|---|---|---|---|
| **A** | **Strategy C Adoption** | Adopt dedicated production `SQLiteGroupWriter` mailbox + coordinated atomic commits in `SQLiteStorage` (closing Section A deltas); **disabled by default behind a feature flag** | `-83.8%` write bytes, `-78.7%` CPU, `-93.9%` tx at 200 EPS vs Baseline in prototype; writer goroutine (`writerLoop`) must never take `s.mu` so `InspectRetentionReadiness` stays deadlock-free. | `[x] APPROVE` |
| **B** | **Max Writer Queue Capacity** | `WriterQueueCap = 256` pending write ops | Caps heap backlog while allowing concurrent ingestion, detection, and forwarder ACKs with `ctx`-aware backpressure. | `[x] APPROVE` |
| **C** | **Max Transaction Batch Size** | `MaxBatchSize = 64` writer ops per group transaction | Matches WAL frame locality without multi-hundred-ms commit stalls. | `[x] APPROVE` |
| **D** | **Writer Linger Window** | `WriterLinger = 15ms` | Balances cross-goroutine coalescing against local commit latency. | `[x] APPROVE` |
| **E** | **Batch Accumulation Window** | **Modified:** Maximum batch accumulation window of **`50ms` measured from the oldest eligible operation**. **NOT an end-to-end event latency guarantee.** Measure and report total event queue wait separately. | Prevents misrepresentation of accumulation timers as end-to-end event SLA; requires separate instrumentation of batch accumulation wait vs total event queue wait. | `[x] MODIFY: 50ms from oldest eligible op; not end-to-end SLA; report queue wait separately` |
| **F** | **`SAVEPOINT` Per-Op Isolation + Prereq Tracking** | Per-operation `SAVEPOINT` isolation with failed `EventID`/`StatusID` prerequisite propagation and strict `tenant_id` scoping (across standalone findings and `BatchItem.Findings`) | Ensures single malformed/conflicted row does not discard valid sibling events, and failed parent `Store` blocks downstream `StoreScanStatus`/`RemoveEvent`/`AckScanStatus`/`MoveToDLQ`. | `[x] APPROVE` |
| **G** | **Synchronous Commit Acknowledgement Semantics** | Caller success **strictly after `tx.Commit() == nil`**; return `ErrStoreFailedBeforeCommit` for known pre-commit failures and `ErrStoreUncertain` for uncertain commit outcomes | Preserves zero-false-ACK durability invariant; HTTP receiver `202`/`200` remains distinct from PostgreSQL durability (`central_durability_verified` explicit). | `[x] APPROVE` |
| **H** | **Shutdown Drain Lifecycle Ordering** | **Modified:** **`10s` is the bounded shutdown drain attempt deadline**, **not** permission to close a database underneath an active writer. On expiry, report incomplete shutdown, stop accepting new work, preserve database safety, and never claim a successful drain. **Never call `s.db.Close()` until the writer has exited.** Drain writer before storage/retention inspection. | Guarantees `s.db.Close()` can never race an unwinding `writerLoop`; failed/timed-out drain propagates explicit incomplete-shutdown error cleanly. | `[x] MODIFY: 10s attempt deadline; fail/report incomplete on expiry; wait for writer exit before s.db.Close()` |
| **I** | **CPU Acceptance-Window Definition** | **Scenario 3:** worst individual `30s` burst mean `<= 20%`. **Scenario 4:** worst individual `10s` burst mean `<= 30%`. **Tail guardrails:** `p99`/`1s` peak `<= 40%` (Scenario 3) and `<= 45%` (Scenario 4), with **zero governor starvation**. | Prevents 10:1 idle dilution while bounding tail spikes and verifying zero governor starvation across burst tests. | `[x] APPROVE` |
| **J** | **Sustained Write-I/O Window & Unit Definition** | **SI decimal `KB/s`** (`1 KB/s = 1,000 B/s`). **Maximum 60-second rolling average `<= 500,000 B/s` (`500 KB/s`)**. Also report `KiB/s`, burst-only rate, cumulative bytes, and bytes/event. **Existing prototype failures must remain visible; never weaken threshold to manufacture a PASS.** | Exposes idle dilution (`411.3 KB/s` S4 full mean vs `782.7 KB/s` max-60s and `4,090.8 KB/s` burst mean) and keeps S3/S4 prototype ceiling exceedances visible. | `[x] APPROVE` |

---

## Section H — Non-Activation & Safety Confirmation

- **Production SQLite Untouched:** Zero edits to `agent/internal/storage/*.go`, `agent/internal/ingestion/*.go`, `agent/internal/detection/*.go`, `agent/internal/forwarder/*.go`, `agent/internal/resourcereport/*.go`, `agent/cmd/endpoint/*.go`, `server/`, or `agent/internal/batchproto/*.go` during Phase 4.3.8B.
- **Unchanged Invariants:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `WAL` + `synchronous = NORMAL`, scan-status retention, sequence-ledger bounds, forwarder delivery guarantees, PostgreSQL/Valkey semantics, and passive OT safety remain untouched.
- **Phase Status:** **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**.
