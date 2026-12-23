# Phase 4.3.7 — SQLite Durable Transaction Batching Architecture & Throughput Optimization Design

**Date:** 2026-12-10  
**Branch / Baseline:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14` (with Phase 4.3.5 / 4.3.6 qualification context)  
**Status:** **DESIGN & ISOLATED PROTOTYPE EVALUATION** — Zero production SQLite, ingestion, detection, forwarder, quota, or governor thresholds have been altered. **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**.

---

## 1. Current Production SQLite Write Pipeline & Transaction Audit

Inspected line-by-line across `agent/internal/storage/sqlite.go`, `sequence_ledger.go`, `scan_status_retention.go`, `loss_accounting.go`, `agent/internal/ingestion/engine.go`, `agent/internal/detection/engine.go`, `durable_status.go`, `agent/internal/forwarder/forwarder.go`, and `agent/cmd/endpoint/main.go`.

### 1.1 Connection & Durability Configuration (`agent/internal/storage/sqlite.go`)
- **Driver:** `modernc.org/sqlite` (Pure Go, single `*sql.DB` pool per `SQLiteStorage`).
- **PRAGMAs applied on `Init(ctx)` (`sqlite.go:155-224`):**
  - `PRAGMA busy_timeout = 5000;`
  - `PRAGMA integrity_check;`
  - `PRAGMA auto_vacuum = INCREMENTAL;` (when `page_count == 0`, or guarded legacy `VACUUM` conversion)
  - `PRAGMA journal_mode = WAL;`
  - `PRAGMA synchronous = NORMAL;` (WAL frame writes fsynced on commit/checkpoint; zero relaxed durability)
  - `PRAGMA temp_store = MEMORY;`
- **Concurrency Serialization:** All exported storage methods serialize on a single coarse `s.mu sync.Mutex`.
- **Periodic Checkpointing (`sqlite.go:1945-1985`):** `maintenanceTask` wakes every `5m` and acquires `s.mu` / runs `PRAGMA wal_checkpoint(PASSIVE);` (also executed before close).

### 1.2 Exact Per-Event Transaction & Statement Trace (Normal Scannable Event, 0 Findings)

| Stage | Call Site | Lock / TX Boundary | SQL Statements Executed | Sync WAL Commit? | Durability Invariant Protected |
|---|---|---|---|---|---|
| **1. Event Store** | `ingestion.Engine.Run` -> `SQLiteStorage.Store(ctx, ev)` (`sqlite.go:858-1039`) | `s.mu.Lock()`, pre-tx reads + `BeginTx(Serializable)` | 1–2 pre-tx dup checks (`events`, `dead_letter_queue`); `enforceQuotaLocked` (`3× os.Stat` + **4 PRAGMAs** `page_count/page_size/freelist_count/auto_vacuum` + `SELECT agent_state`); inside tx: dup `SELECT`, `SELECT agent_state (next_seq_no, stream_generation_id)`, `INSERT INTO events`, `UPDATE agent_state (next_seq_no+1)`, `recordStoredSequenceStateTx` (`INSERT OR IGNORE watermark`, `INSERT detection_sequence_states`, optional `advanceWatermarkTx`) | **YES (Commit #1)** | Monotonic `(device_id, stream_generation_id, seq_no)` bound atomically to durable `events` row + `PENDING_SCAN` sequence state before `Store()` returns or `OnCommitted` fires |
| *(1b. Per Finding)* | `detection.Engine.Evaluate` -> `db.Store(ctx, finding)` (`detection/engine.go`, `sqlite.go:858`) | Additional `s.mu.Lock()`, `BeginTx(Serializable)` per finding | Repeats full Stage 1 (`4 PRAGMAs` + duplicate checks + `indexFindingEvidenceTx` `SELECT` per evidence ID + `INSERT finding_evidence_refs` + `compactEvidenceRefsTx` `SELECT COUNT(*)`) | **YES (+F Commits)** | Finding event + `finding_evidence_refs` `ACTIVE` lineage durable before scan status closes |
| **2. Scan Status & Watermark** | `OnCommitted` -> `detEngine.Evaluate` -> `RecordDurableScanStatus` -> `StoreScanStatus(ctx, rec)` (`sqlite.go:1040-1344`) | `s.mu.Lock()`, 4 pre-tx reads + `BeginTx(Serializable)` + post-tx query | `resolveScanStatusTargetLocked` (`SELECT` across `detection_sequence_states`, `events`, `dead_letter_queue`); `SELECT detection_scan_status`; `enforceQuotaLocked` (**4 PRAGMAs** + `SELECT agent_state`); inside tx: `INSERT/ON CONFLICT UPDATE detection_scan_status`, `markSequenceScannedTx` (`UPDATE detection_sequence_states`), `advanceWatermarkTx` (`SELECT watermark`, `SELECT gaps`, `SELECT sequence_states`, `UPDATE watermark`, `DELETE detection_sequence_states <= curW`); post-tx `evaluatePrefixBlockageSignalLocked` | **YES (Commit #2)** | Terminal scan completeness + payload digest recorded atomically with `SCANNED` disposition and contiguous prefix watermark retirement |
| **3. Forwarder Event ACK Delete** | `Forwarder.processPending` (`GetPendingEvents(50)`) -> `POST /v1/ingest` (202) -> `RemoveEvent(ctx, id)` (`sqlite.go:2218-2290`) | `GetPendingEvents` locks `s.mu`; then for EACH accepted event: `s.mu.Lock()`, `BeginTx(Serializable)` | `SELECT payload FROM events WHERE event_id = ?`; `DELETE FROM events WHERE event_id = ?`; (if finding: `UPDATE`/`DELETE`/`UPDATE` `finding_evidence_refs`, `compactEvidenceRefsTx`) | **YES (Commit #3 per event)** | Accepted event removed only after central HTTP `202`/`200` confirmation while preserving `finding_evidence_refs` terminal audit rows |
| **4. Scan-Status Transport ACK / Retry** | `Forwarder.processPendingScanStatuses` (`GetPendingScanStatuses(50)`) -> `/v1/scan-statuses` -> `AckScanStatusBatch` OR `MarkScanStatusTransportFailed` (`scan_status_retention.go:704-1057`) | `GetPendingScanStatuses` locks `s.mu`; batch response locks `s.mu`, `BeginTx(Serializable)` | `loadScanStatusTransportStateTx` (`SELECT` + canonical SHA-256 recompute) + `UPDATE detection_scan_status` for up to 50–100 items in ONE tx (~`0.02 tx/event`) | **YES (Batched ~0.02 tx/ev)** | Scan-status ACK (`status_acked = 1`) requires confirmed central PostgreSQL `DBCommitted` receipt strictly isolated from `RemoveEvent` |

### 1.3 Other Write & Recovery Paths Audited
- **`AckScanStatus(ctx, statusID)` (`scan_status_retention.go:316-373`):** Standalone serializable tx per `status_id` when single-ACK API is called directly.
- **`MarkFailed(ctx, eventID, ...)` / `MoveToDLQ(...)` (`sqlite.go:2292-2460`):** Serializable tx updating `retry_count` / `next_retry_at` / `state = 'PENDING'`, or moving permanent failures to `dead_letter_queue` while keeping `finding_evidence_refs` (`FINDING_IN_DLQ` / `SOURCE_IN_DLQ`) and `detection_sequence_states` accurate.
- **`ResetStreamGeneration(ctx, reason)` (`sqlite.go:1997-2052`):** Serializable tx rotating `stream_generation_id`, resetting `next_seq_no = 1`, creating the new `detection_status_watermarks` row while preserving prior generation rows.
- **`enforceQuotaLocked` -> `pruneQuotaBatchDetailedLocked` (`sqlite.go:1402-1925`):** Triggers when footprint exceeds `90%` of `50 MiB`; deletes `PENDING` FIFO rows by severity (`DEBUG -> INFO -> WARNING`, never `CRITICAL`), records `PRUNED_UNSCANNED` / `QUOTA_PRUNED*` loss ranges, and updates `finding_evidence_refs`.
- **Crash Recovery:** On `Init()`, SQLite automatically replays valid WAL frames back to the last committed transaction (`WAL` + `synchronous = NORMAL`), validates `PRAGMA integrity_check`, runs `backfillFindingEvidenceRefsLocked` and `reconcilePendingQueueLossSidecarLocked`, and resumes cleanly with zero lost committed transactions.

---

## 2. Root Cause & SQLite WAL Write Amplification Breakdown

1. **Per-Event Commit Multiplication (`>= 3.02` Synchronous Commits / Event):**
   During `100–200 eps` bursts (with `0` findings), each incoming event triggers at least **3 serialized transactions** (`Store`, `StoreScanStatus`, `RemoveEvent`) plus `~0.02` scan-status batch transactions = `302–604 transactions/sec`. With SQLite `page_size = 4096` and `journal_mode = WAL`, every tiny single-row transaction dirties:
   - `Store`: `agent_state` page + `events` leaf/index pages (`2–3` pages) + `detection_sequence_states` leaf/index (`2` pages) = **~5–6 pages (`20–24 KiB` + 24 B WAL frame headers)**.
   - `StoreScanStatus`: `detection_scan_status` leaf/index (`2–3` pages) + `detection_sequence_states` leaf + `detection_status_watermarks` row page = **~4–6 pages (`16–24 KiB`)**.
   - `RemoveEvent`: `events` leaf/index (`2–3` pages) = **~2–4 pages (`8–16 KiB`)**.
   Combined with WAL header/checksum frames, unbatched OS filesystem page writes, and `/proc/self/io write_bytes` accounting, empirical Scenario 3/4 measurements in `OTSOC-phase4-qualification-20261210-171500` recorded **`~117–126 KiB` written per `~1 KiB` event** (**`2.34–4.19 MiB/s` avg**, **`15.05–27.06 MiB/s` peak** vs proposed `<= 500 KB/s` sustained eMMC target) and saturated 2 vCPUs at **`74.59 eps`** ceiling (`TestPhase3_DetectionPipeline_Stress`).
2. **Avoidable Non-Durable Overhead Inside Every Write Lock Acquisition:**
   - **8 PRAGMA queries/event:** `measureFootprintLocked` executes `4 PRAGMA` statements + `3 os.Stat` calls on *every* `Store` AND *every* `StoreScanStatus`, even when cumulative writes since last check are `< 100 KiB` inside a `50 MiB` quota.
   - **Pre-transaction duplicate `SELECT`s outside TX + double-check inside TX.**
   - **Unprepared dynamic SQL compilation (`modernc.org/sqlite` SQL parse/compile) repeated for every single row.**
   - **Single-row loop inside `Forwarder.processPending`:** `GetPendingEvents(50)` already retrieves 50 events at once, yet `sendEvent` executes 50 separate `RemoveEvent` serializable commits instead of coalescing accepted HTTP `202` deletions.
   - **Important Structural Constraint Discovered During Audit:** Because `ingestion.Engine.Run` consumes `eventQ.Out()` from **one single goroutine** blocking synchronously on `Store(ev)` -> `detEngine.Evaluate(ev)` -> `StoreScanStatus()`, merely wrapping `SQLiteStorage` in a passive group-commit queue without also supporting bounded ingestion dequeue batching (`max=32`, `wait=25-50ms`) or cross-goroutine forwarder ACK coalescing would see queue depth `1` on the ingestion path at `Store` time!

### 2.1 Batching Crash-Consistency Hazards Identified
Any optimization MUST prevent:
1. **Uncommitted Durable Acceptance:** Returning success from `Store`/`Enqueue` batch before `tx.Commit()` completes on disk (loses events on `SIGKILL`).
2. **Event <-> Scan-Status Split-Brain:** Committing `events` without `detection_scan_status` (or advancing `detection_status_watermarks` before `detection_scan_status` is durable) could skip unscanned events on recovery.
3. **Watermark Prefix Skipping:** Advancing `contiguous_prefix_seq` past any `PENDING_SCAN` row or `detection_sequence_gaps` entry during batch retirement.
4. **Premature `RemoveEvent` Before HTTP ACK:** Deleting from `events` before receiving `202 Accepted` on `/v1/ingest` (or conflating `RemoveEvent` with `AckScanStatusBatch`).
5. **Head-of-Line Slow YARA-X Scan Stall:** Holding 31 healthy telemetry events uncommitted in RAM while event #2 runs a `2.0s` artifact YARA-X scan.

---

## 3. Comparison of Three Safe Batching Strategies

All three strategies keep **`PRAGMA journal_mode = WAL`**, **`PRAGMA synchronous = NORMAL`**, **`50 MiB` quota**, **`StorageBudgetBytes = 0`**, existing scan-status/watermark schemas, and exact event conservation rules untouched.

### Summary Comparison Matrix (All 16 Design Criteria)

| Criterion | Strategy A: Bounded Multi-Event Transaction Batching (Per Stage) | Strategy B: Coordinated Event + Scan-Status Atomic Batching | Strategy C: Dedicated Bounded SQLite Writer + Group Commit (**RECOMMENDED**) |
|---|---|---|---|
| **1. Max Batch Size** | `32` events/batch (`StoreBatch` & `StoreScanStatusBatch`), `50` deletes (`RemoveEventBatch`) | `32` events + paired findings/scan statuses atomically (`RemoveEventBatch = 50`) | **`64` queued write ops/commit** (`StoreBatch <= 32`, `RemoveEventBatch <= 50` coalesced with `AckScanStatusBatch` / `MarkFailed` / `ExternalLoss`) |
| **2. Max Batch Wait** | `25 ms` ingestion wait; `50 ms` forwarder ACK flush window | `50 ms` ingestion collect window before rule evaluation + atomic commit | **Caller ingest `<= 50 ms` + Writer linger `<= 15 ms`** (`0 ms` immediate flush once `>= 32` ops or on shutdown/flush) |
| **3. Queue Capacity** | Reuses `EventQueue (200 slots)` + `50`-item forwarder batch slice | `EventQueue (200 slots)` + `32`-item pre-tx staging buffer | `EventQueue (200 slots)` + **bounded `WriterQueue = 256` op batches** (`~2–4 MiB` worst-case bound) |
| **4. Backpressure Policy** | Producers block/saturate at `EventQueue (200)` with `EXTERNAL_QUEUE_DROP` telemetry if full | Producers block at `EventQueue (200)`; pre-tx batch caps strictly at `32` | Submit blocks on `WriterQueue (256)` respecting `ctx.Done()`; upstream `EventQueue (200)` absorbs bursts naturally; fail-closed if shutting down |
| **5. Flush-on-Shutdown** | Ingestion drains remaining `<32` batch cleanly; Forwarder commits partial `RemoveEventBatch` before `Storage.Close()` | Partial in-memory batch evaluated with bounded `drainCtx` and atomically committed; forwarder flushes remaining ACKs before close | `Drain()` signal bypasses `15 ms` linger (`0 ms` wait), commits all pending queued ops in FIFO order, joins writer goroutine strictly before `PreStorageCloseFlush` / `Storage.Close()` |
| **6. Crash Recovery (`SIGKILL`)** | Standard WAL replay to last committed batch; gap between Commit #1 (`events`) & Commit #2 (`scan_status`) leaves `PENDING_SCAN` rows recoverable via forwarder/re-scan | Zero split-brain after commit: `events`, findings, `detection_scan_status`, and watermarks commit all-or-nothing in one tx | WAL replays to exact last group commit; `op.Wait()` never completes before `tx.Commit()`, so every acknowledged event, scan status, or deletion is 100% durable on disk |
| **7. Partial Failure Handling** | If dup/bad event fails pre-validation in batch, isolate valid rows or fall back cleanly per-item without dropping whole batch; rollback tx on DB error without advancing seq | Roll back entire atomic tx on SQLite error (caller keeps items / records failure accounting per item); isolate invalid rules into `PARTIAL`/`FAILED` `DurableScanStatus` inside same tx | Each `WriteOp` inside the group tx uses **SQLite `SAVEPOINT op_i`** (only when multi-op isolate fallback is triggered on constraint/validation error; zero-overhead fast path when clean, isolating bad row without failing innocent neighbors) |
| **8. Idempotency** | Duplicate `event_id` ignored inside tx via existing `events`/`dlq` check; duplicate `RemoveEvent` no-ops safely | Duplicate `event_id` skipped before sequence allocation (`ON CONFLICT` idempotent for `scan_status` preserving `status_acked`) | Identical idempotency + `PayloadSHA256` verification preserved inside single writer owner (`tx` sees deterministic sequential state) |
| **9. Event Ordering** | Preserves FIFO arrival -> monotonic `next_seq_no` across batch | Preserves FIFO order; findings assigned sequence immediately after source event (or deterministic sub-order) | Strictly FIFO writer channel submission; assigns `seq_no` monotonically in dequeue order within `tx` |
| **10. Sequence Ledger Consistency** | Two-phase (`PENDING_SCAN` -> `SCANNED` + `advanceWatermarkTx`); safe but pays ledger `INSERT` then `DELETE` row churn on every batch | Single-phase fast path for contiguous scanned sequences without prior gaps + exact `advanceWatermarkTx` guard when prior gaps/`PENDING_SCAN` exist | Handles both contiguous atomic batches **and** independent late `StoreScanStatus` / `NON_SCANNABLE` / `PRUNED_UNSCANNED` updates safely with exact watermark prefix lock |
| **11. Scan-Status Integrity** | `StoreScanStatusBatch` commits in Commit #2; crash between #1 and #2 leaves `PENDING_SCAN` until re-eval | `Store` + `StoreScanStatus` always atomic in 1 tx (no unbacked `events` without `scan_status`) | Supports both coordinated atomic Event+ScanStatus ops **and** async YARA-X late `StoreScanStatus` ops without blocking non-artifact ingestion |
| **12. Evidence Reference Preservation** | `indexFindingEvidenceTx` inside `StoreBatch`; `RemoveEventBatch` transitions `ACTIVE` -> `ACKED_NORMAL` cleanly | Findings indexed in same atomic tx as source event (`ACTIVE` lookup hits in-tx row immediately); `RemoveEventBatch` updates terminal refs safely | Single writer guarantees zero race between `indexFindingEvidenceTx` and `RemoveEventBatch` `ACKED_NORMAL` updates |
| **13. WAL Behavior** | Cuts commit count by `~10–25×`, but Ingestion + Detection + Forwarder still serialize on `s.mu` and ping-pong WAL writes across locks | Cuts commits cleanly (`~2` tx/batch), minimal WAL growth (`1` write cycle for ingest+detect); slow YARA-X rules hold batch before tx | **Single writer = zero lock ping-pong**, sequential page appending, `4–50×` fewer WAL sync/header writes, configurable passive checkpoint between bursts (never blocking active write tx) |
| **14. Storage Capacity Impact** | Slightly lower transient WAL peak during bursts; `50 MiB` quota unchanged (PRAGMA check amortized once/batch) | Eliminates transient `PENDING_SCAN` `detection_sequence_states` churn + shrinks WAL peak under burst | Lowest transient WAL spike because ACK deletes coalesce *into* incoming write transactions (`events` shrinks inline with inserts) under `50 MiB` quota |
| **15. CPU Overhead** | Moderate reduction (`~3–6×` fewer tx setups/PRAGMAs), remaining SQL prepare & lock contention overhead | High reduction (`~8–12×` fewer tx/locks on ingest+detect), minor stall risk if YARA-X runs slow inside batch | **Highest CPU efficiency:** prepared statements reused inside dedicated writer, zero mutex thrashing across goroutines, `1` quota PRAGMA check per group commit (`~15–30×` tx reduction) |
| **16. eMMC Write Amplification** | Good (`~6–10×` lower page rewrites at `100–200 eps`; weak `~1–2×` gain at `20 eps` due to 2 separate tx stages) | Very good (`~10–18×` lower page rewrites at `100–200 eps`; skips `PENDING_SCAN` insert/delete churn) | **Optimal (`~15–30×` lower WAL page rewrites under burst AND eliminates cross-subsystem duplicate page dirtying on `agent_state` & WAL headers)** |

### 3.1 Why Selection Is Not Throughput-Only
Although **Strategy C** leads raw throughput on synthetic inserts, its architectural justification for an industrial OT gateway rests equally on **durability & safety**:
1. **No Split-Brain / No Delayed Durability:** `Store`, `StoreScanStatus`, and `RemoveEvent` remain **synchronous (`op.Wait()`)** on committed WAL bytes (`PRAGMA synchronous = NORMAL`).
2. **Decouples Slow YARA-X Scans from Ingestion Durability:** Unlike Strategy B alone (which delays an entire batch commit if event #4 requires a `1.5s` YARA-X file scan), Strategy C allows fast telemetry events (`events` + deterministic rule `scan_status`) to commit immediately in group commits while heavyweight artifact scans post their late `StoreScanStatus` op asynchronously into the same writer!
3. **Eliminates Lock Contention Across Goroutines:** Forwarder ACKs (`RemoveEventBatch`, `AckScanStatusBatch`), LossBridge (`RecordExternalLossBatch`), and Ingestion no longer contend on `s.mu` or stall each other's WAL commits.

---

## 4. Section 7 — Acceptance Threshold Semantics & Owner-Decision Table

Current `docs/evidence/phase4/low_spec_acceptance_criteria.md` lists numerical targets without specifying whether **CPU** and **Write I/O** apply to instantaneous `1s` peaks, burst-window averages, percentiles (`p95`), or full-scenario averages, causing ambiguous comparisons when momentary garbage-collection/WAL spikes hit `56.5%` while `5m`/`15m` scenario averages are `5.6%–17.8%`. **Numerical limits below are NOT modified.**

| Metric & Proposed Limit | Candidate Measurement Window / Statistic | Empirical Constrained Baseline (`2026-12-10` `production_supervisor`) | Engineering Pros & Cons for OT Gateways | Owner Decision Required |
|---|---|---|---|---|
| **Scenario 3 CPU `<= 20.0%`** *(15 min: 10×30s @ 100 eps, 60s gaps)* | **Opt 1: 1s Instantaneous Peak** *(strictest)*<br>**Opt 2: 30s Burst-Window Mean** *(matches 30s PLC/SCADA overload budget)*<br>**Opt 3: p95 of 1s Samples**<br>**Opt 4: Full-15m Mean** | `1s Peak = 56.50%`<br>`Provider Step Max = 55.30%`<br>`Full 15m Avg = 17.84%` | `Opt 1` rejects single-tick Go GC / SQLite WAL checkpoint blips.<br>`Opt 2` directly measures sustained CPU pressure during the `30s` burst without conflating `60s` idle recovery gaps (`Opt 4` dilutes 30s burst by `3×`).<br>`Opt 3` allows brief `1–2s` scheduler jitter while bounding tail utilization. | Approve normative definition: **`30s` burst-window mean `<= 20%`** (with e.g. `p99`/peak ceiling guardrail) vs **`1s` peak `<= 20%`** |
| **Scenario 4 CPU `<= 30.0%`** *(5 min: 3×10s @ 200 eps, 60s gaps)* | **Opt 1: 1s Instantaneous Peak**<br>**Opt 2: 10s Burst-Window Mean**<br>**Opt 3: p95 of 1s Samples**<br>**Opt 4: Full-5m Mean** | `1s Peak = 56.50%`<br>`Provider Step Max = 18.00%`<br>`Full 5m Avg = 5.63%` | At `200 eps`, SQLite batch commits + HTTP loopback serialization concentrate into the `10s` burst window; `Opt 4` (`5m` avg) dilutes `30s` active load across `270s` idle (`9×`). `Opt 2` (`10s` burst mean) or `Opt 3` (`p95`) accurately captures burst saturation without false-passing idle time. | Approve normative definition: **`10s` burst-window mean `<= 30%`** vs **`1s` peak `<= 30%`** |
| **Sustained Write I/O `<= 500 KB/s`** *(protects pSLC/eMMC 7–10 yr flash endurance)* | **Opt 1: `60s` Moving Average / Scenario Mean** *(flash TBW / DWPD endurance model)*<br>**Opt 2: `10s–30s` Burst-Window Mean**<br>**Opt 3: `1s` Instantaneous Peak** | **Scenario 4:** `Peak = 27.06 MiB/s`, `Avg = 2.34 MiB/s`<br>**Scenario 3:** `Peak = 15.05 MiB/s`, `Avg = 4.19 MiB/s` | Physical flash wear (TBW / erase-block cycling) depends on **cumulative bytes written per minute/hour/day** (`Opt 1`), NOT single-second WAL fsync bursts (`Opt 3` fails ANY `wal_checkpoint` flush of buffered pages even at `1 eps`!). Measuring `1s` peak write I/O (`500 KB/s`) mathematically forbids periodic WAL commits/checkpoints, whereas **`60s` rolling mean `<= 500 KB/s`** (or Scenario-level avg during sustained 20 eps & burst workloads) directly protects 7–10 year eMMC TBW budgets. | Approve **`60s` sustained mean (or scenario sustained rate) `<= 500 KB/s`** vs instantaneous `1s` ceiling; plus authorize safe SQLite batching Phase 4.3.8 implementation |

---

## 5. Phase 4.3.8 Production Integration Readiness & Owner-Approval Gate (`2026-12-11`)

Per the **Phase 4.3.8 Section 2 Owner-Approval Gate**, production transaction paths (`agent/internal/storage/`, `agent/internal/ingestion/`, `agent/internal/detection/`, `agent/internal/forwarder/`, `agent/cmd/endpoint/`) **MUST NOT** activate `SQLiteGroupWriter` until every decision **A–J** receives explicit project-owner approval. Independent repository inspection across all ADRs (`0001`–`0007`), `ARCHITECTURE_RULES.md`, `DEFINITION_OF_DONE.md`, `PHASE4_STORAGE_AND_MEMORY_POLICY.md`, `low_spec_acceptance_criteria.md`, and context documents confirms **zero prior owner approvals exist** (`Status: ABSENT / PENDING`). Production batching remains **UNMERGED / INACTIVE**.

### 5.1 Owner-Approval Checklist (`A–J`) — **Authorized 2026-12-12 (Project Conversation; See Phase 4.3.8B Packet §G)**

> **Historical Note:** Prior to 2026-12-12, `A–J` were `ABSENT`. On **2026-12-12** in the project conversation, the project owner authorized `A–D, F–G, I–J` (**APPROVED**) and `E, H` (**APPROVED WITH MODIFICATION**), keeping production `SQLiteGroupWriter` **disabled by default behind a feature flag**.

| Decision ID | Proposed Value / Behavior | Source Proposal | Approval Status (`2026-12-12`) | Production Integration Constraint |
|---|---|---|---|---|
| **A** | Adopt **Strategy C** (`SQLiteGroupWriter` single writer goroutine + group commit) | §2–§3 above | **APPROVED** | Disabled by default behind a feature flag |
| **B** | Writer mailbox queue capacity = `256` operations | §2–§3 above | **APPROVED** | `WriterQueueCap = 256` |
| **C** | Maximum group transaction size = `64` operations | §2–§3 above | **APPROVED** | `MaxBatchSize = 64` |
| **D** | Writer linger window = `15 ms` | §2–§3 above | **APPROVED** | `WriterLinger = 15ms` |
| **E** | Maximum batch accumulation window = `50 ms` from oldest eligible operation | §2–§3 above | **MODIFIED / APPROVED** | **Not** an end-to-end event latency SLA; measure & report total event queue wait separately |
| **F** | `SAVEPOINT` per-operation isolation with failed `EventID`/`StatusID` prerequisite propagation & tenant scoping | §2–§3 above | **APPROVED** | Tenant-scope all prerequisite checks + inspect standalone findings |
| **G** | Synchronous commit ACK (`tx.Commit() == nil`); `ErrStoreFailedBeforeCommit` vs `ErrStoreUncertain` | §2–§3 above | **APPROVED** | Caller unblocked strictly after `tx.Commit() == nil` |
| **H** | Shutdown drain ordering & `10s` bounded drain attempt deadline | §2–§3 above | **MODIFIED / APPROVED** | `10s` is drain attempt deadline only; on expiry stop new work, report incomplete shutdown, wait for writer exit before `s.db.Close()`, never close DB underneath active writer |
| **I** | CPU acceptance window: S3 worst 30s burst mean `<= 20%`, S4 worst 10s burst mean `<= 30%`, guardrails `p99/1s <= 40%` (S3) / `<= 45%` (S4), `0` governor starvation | §4 above | **APPROVED** | Applies across full qualification |
| **J** | Sustained Write-I/O: SI decimal `KB/s` (`1,000 B/s`), max `60s` rolling avg `<= 500,000 B/s`, also report `KiB/s`, burst-only rate, cumulative bytes, `bytes/event` | §4 above | **APPROVED** | Existing prototype failures remain visible; never weaken threshold |

### 5.2 Verified Production Contract Gaps (Closed in Isolated Prototype `4.3.8A`; Pending Future Integration)

Source comparison between `agent/internal/storage/`, `agent/internal/ingestion/`, `agent/internal/detection/`, `agent/internal/forwarder/`, `agent/internal/resourcereport/`, and `agent/internal/batchproto/` identified **six mandatory parity requirements** which are now **resolved and verified inside the isolated `agent/internal/batchproto/` & `agent/cmd/qualify_proto/` prototype** (Phase 4.3.8A, `0` production transaction paths modified; must be preserved identically if Decisions **A–J** are approved for future production wiring):

1. **`AckScanStatusBatch` Payload Integrity & Conflict Guard (`scan_status_retention.go:900-960` vs `batchproto/store.go` & `common.go`):** Prototype now loads current transport state (`loadScanStatusTransportStateProtoTx`), enforces canonical `PayloadSHA256` match, validates non-empty `tenant_id`/`device_id`, preserves `conflicted`/`acked`/`CONFLICT` terminal immutability, and routes `MarkScanStatusTransportFailed` through Strategy C (`TestParity_Gap1_ScanStatusAckIntegrityAndConflictGuard`).
2. **Typed Commit-Boundary Error Semantics (`ingestion/engine.go:212-315` vs `batchproto/store.go`):** Prototype preserves multi-`%w` `storage.ErrStoreFailedBeforeCommit` and `storage.ErrStoreUncertain` boundaries via atomic operation states (`opStateQueued`/`opStateAbortedBeforePickup`/`opStatePickedUp`/`opStateFinished`), preventing `"unknown_storage_error"` drops and exercising DLQ/emergency-spill recovery (`TestParity_Gap2_TypedCommitBoundaryErrorsAndIngestionRecovery`).
3. **50 MiB Quota Enforcement & `CRITICAL`/`FATAL` Bypass Parity (`sqlite.go:904-933, 1176-1201, 1654-1923` vs `batchproto/quota.go`):** Added `enforceQuotaAdmissions` across Strategies A/B/C (`85%` physical preflight + `<= 32`-op cadence, incremental vacuum + checkpoint, bounded non-critical pruning, loss accounting, hard rejection, outside-lock health alerts, and `CRITICAL`/`FATAL` emergency bypass) (`TestParity_Gap3_Gap5_HardQuotaRejectionAndCriticalBypass`).
4. **Intra-Batch Dependency Tracking Across Mixed Operations (`batchproto/store.go`):** `runIsolatedSavepointTx` tracks `unitPrerequisiteFailure` across `failedEvents`/`failedStatuses` in expanded batches (`expandBatchForIsolation`) and maps outer `tx.Commit()`/`AfterCommitBeforeAck` failures to `ErrStoreFailedBeforeCommit`/`ErrStoreUncertain` (`TestParity_Gap4_SavepointPrerequisitePropagationAndOuterTxFailure`).
5. **Status/Finding Identity, Bounds & Evidence Ref Parity (`common.go`, `store.go`, `quota.go`):** Enforced RFC 4122 UUIDv5 `events.DeterministicScanStatusID`, `DurableScanStatus.CheckBounds()`, `scanStatusQuotaSeverity`/`isCriticalSeverity`, `compactEvidenceRefsBatchTx` (`maxEvidenceLossRefRows = 256`), tenant-scoped `RemoveEvent`/`MoveToDLQ`/`finding_evidence_refs`, and payload-change transport resets (`TestParity_Gap5_BoundsValidationAnd256EvidenceCompaction`).
6. **Shutdown Ordering & `resourcereport` Lock Safety (`shutdown_pipeline.go:66-248` vs `batchproto/store.go`):** `ProtoStore` implements `PreStorageCloseFlush`, `InspectRetentionReadiness`, and bounded `CloseWithContext` (`ShutdownTimeout = 10s`), draining pending writer operations and attached `ExternalLossBridge` before storage inspection and DB close (`TestParity_Gap6_ShutdownLifecycleAndRetentionReadiness`).

### 5.3 All-Window Qualification Comparison (Pending Semantics Decisions I & J)

Computed directly from unmodified external qualification artifacts (`20261207-155241`, `20261210-171500` unbatched `production_supervisor`, and `20261210-194500` isolated Strategy C prototype; `2 vCPU / 2 GiB` Linux WSL2 Docker container):

| Scenario & Metric | Window / Statistic | Historical Baseline (`2026-12-07`) | Unbatched `production_supervisor` (`2026-12-10`) | Isolated Strategy C Prototype (`2026-12-10`) | Threshold Status (`<=20%` S3 CPU / `<=30%` S4 CPU / `<=500 KB/s` WIO) |
|---|---|---|---|---|---|
| **Scenario 3 CPU (`15m`, 30k ev)** | Full-Scenario Mean | `23.41%` (`n=900`) | `17.84%` (`n=900`) | `8.81%` (`n=900`) | S3 Full Mean `< 20%` in `171500` & Proto (**unapproved window**) |
| | Burst-Window Mean (`n=300`) | `55.05%` | `51.03%` | `19.81%` | Proto `19.81%` marginal under Burst Mean (**unapproved window**) |
| | `p50` / `p95` / `p99` | `3.50%` / `58.00%` / `58.50%` | `0.50%` / `54.50%` / `55.50%` | `4.50%` / `27.00%` / `29.00%` | `p95` & `p99 > 20%` in all runs |
| | `1s` Peak | `62.00%` | `56.50%` | `30.50%` | `1s` Peak `> 20%` in all runs |
| **Scenario 3 Write I/O** | Full-Scenario Mean | *not recorded* | `4,290.03 KiB/s` (`4,392.99 KB/s`) | `1,125.24 KiB/s` (`1,152.25 KB/s`) | **Exceeds `500 KB/s`** across ALL runs (`-73.8%` vs `171500`) |
| | Max `60s` Moving Avg | *not recorded* | `6,735.40 KiB/s` (`6,897.05 KB/s`) | `1,844.87 KiB/s` (`1,889.14 KB/s`) | **Exceeds `500 KB/s`** across ALL runs |
| | Burst Mean / `p95` / `1s` Peak | *not recorded* | `12.18` / `13.42` / `15.05 MiB/s` | `3.28` / `3.93` / `4.30 MiB/s` | **Exceeds `500 KB/s`** across ALL runs |
| **Scenario 4 CPU (`5m`, 6k ev)** | Full-Scenario Mean | `11.82%` (`n=300`) | `5.63%` (`n=300`) | `3.60%` (`n=299`) | `< 30%` under Full Mean in all runs (**unapproved window**) |
| | Burst-Window Mean (`n=30`) | `52.10%` | `48.45%` | `22.10%` | Proto `22.10% < 30%` under Burst Mean (**unapproved window**) |
| | `p50` / `p95` / `p99` | `0.50%` / `57.50%` / `58.00%` | `0.50%` / `53.00%` / `55.50%` | `1.50%` / `22.00%` / `23.50%` | Proto `p95`/`p99 < 30%`; `171500 > 30%` |
| | `1s` Peak | `58.50%` | `56.50%` | `36.50%` | **`1s` Peak `> 30%` in all runs** |
| **Scenario 4 Write I/O** | Full-Scenario Mean | *not recorded* | `2,389.17 KiB/s` (`2,446.51 KB/s`) | `403.01 KiB/s` (`412.68 KB/s`) | Proto Full Mean `< 500 KB/s`, **but:** |
| | Max `60s` Moving Avg | *not recorded* | `4,076.60 KiB/s` (`4,174.44 KB/s`) | `764.40 KiB/s` (`782.75 KB/s`) | **Exceeds `500 KB/s`** across ALL runs |
| | Burst Mean / `p95` / `1s` Peak | *not recorded* | `20.85` / `23.00` / `27.06 MiB/s` | `3.90` / `4.02` / `4.79 MiB/s` | **Exceeds `500 KB/s`** across ALL runs |

*Note on Units & Prototype Caveats:* Above, `KB/s` (`1,000 B/s` decimal SI per `low_spec_acceptance_criteria.md`) is distinguished explicitly from `KiB/s` (`1,024 B/s`). `194500` Strategy C prototype exercised HTTP `200` ACK (`mode_a_ack`, `central_durability_verified=false`), whereas `171500` mock returned `404` on `/v1/scan-statuses` (`mode_b_404`). Phase 4.3.8A added explicit `QualificationReceiver` modes `A–F` (`-receiver-mode`), reconciled `mode_a_ack` vs `mode_b_404` rate benchmarks (`OTSOC-phase4-qualification-20261211-211000`), and closed all 6 parity gaps inside `batchproto` — while **Decisions A–J remain ABSENT / UNAPPROVED**, keeping production batching inactive (`Phase 4 OPEN`, `Phase 5 NOT STARTED`). Neither `batchproto` nor Docker WSL2 host storage substitutes for production Strategy C qualification or physical industrial low-spec eMMC flash media. See [`phase_4_3_8_approval_gate_and_verification.md`](../evidence/phase4/phase_4_3_8_approval_gate_and_verification.md) and [`phase_4_3_8a_prototype_parity_qualification.md`](../evidence/phase4/phase_4_3_8a_prototype_parity_qualification.md).

