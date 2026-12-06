# Phase 4 Decision & Architecture Document — Storage Retention, Quota Safety & Aggregate Artifact-Memory Policy

- **Status**: **DECISION DOCUMENT (PARTIAL INFRASTRUCTURE REMEDIATED; POLICY VALUES AWAITING OWNER APPROVAL)**
- **Branch**: `feature/phase-4-rules-governor-completion`
- **Baseline HEAD**: `58ed320793b69ae89099bf13df53d4d34edb6bda` (uncommitted Slice 4C Stage 1 readiness & dry-run preview foundation on branch; prior policy baseline `92ffae2e71920a748b79e2ec4ff16ee0afad170d`)
- **Phase Gate**: Phase 4 remains **OPEN**; Phase 5 is **NOT STARTED**
- **Unchanged Approved Constants**:
  - `StorageBudgetBytes` remains `0` in [`agent/cmd/endpoint/main.go`](../../agent/cmd/endpoint/main.go#L187).
  - `MaxArtifactSizeBytes` remains `50 * 1024 * 1024` (`50 MiB`) in [`agent/internal/detection/artifact_cache.go`](../../agent/internal/detection/artifact_cache.go#L15).
  - Existing [`ARCHITECTURE_RULES.md`](../../ARCHITECTURE_RULES.md) and ADRs (`0001`–`0007`) are preserved untouched.

---

## 0. Clear Separation of Status (Implemented vs Proposed vs Unapproved)

| Component | Production Status Today | Location | Owner Sign-Off Still Required? |
| :--- | :--- | :--- | :--- |
| Durable `detection_scan_status` recording & `safeRuleID` logging | **IMPLEMENTED & VERIFIED** | [`durable_status.go`](../../agent/internal/detection/durable_status.go), [`engine.go`](../../agent/internal/detection/engine.go) | No (core correctness fix complete) |
| SQLite `auto_vacuum=INCREMENTAL`, legacy `VACUUM` migration, non-destructive `TRUNCATE` + `incremental_vacuum`, freelist reuse check, busy-WAL abort, stall termination, & transactional `DELETE`+`dropped_*` counter pruning | **IMPLEMENTED & VERIFIED** | [`agent/internal/storage/sqlite.go`](../../agent/internal/storage/sqlite.go) | No (quota safety & crash-atomic pruning complete; see Section 3.3 & Sections 6–10) |
| Detection evidence dependency tracking (`finding_evidence_refs`, DLQ/pruned-source/pruned-finding/ACK transitions, tenant isolation, bounded terminal ref compaction <= 256) | **IMPLEMENTED & VERIFIED** | [`loss_accounting.go`](../../agent/internal/storage/loss_accounting.go), [`sqlite.go`](../../agent/internal/storage/sqlite.go) | Policy options A/B/C for auto-protecting unexported source rows remain open for owner sign-off (Section 7) |
| Bounded durable telemetry-loss accounting (SQL `CHECK` constraints, `telemetry_loss_ranges <= 256`, per-stream `telemetry_loss_attribution_rollups <= 256`, 98-row `telemetry_loss_unattributed_overflow` keyed by `(device_bucket, loss_kind, severity)`, central `canonicalLossKind`/`canonicalLossSeverity`, `RotateActiveDeviceID` folding, `telemetry_rejected_events <= 256`, 49-cell `ExternalLossBridge` overflow preservation + `saturated_overflow_total`, single-in-flight SHA-256 sidecar batch idempotency & `.corrupt.<ts>` quarantine, Go-merging legacy migration) | **IMPLEMENTED & VERIFIED** | [`loss_accounting.go`](../../agent/internal/storage/loss_accounting.go), [`queue_loss_bridge.go`](../../agent/internal/storage/queue_loss_bridge.go), [`sqlite.go`](../../agent/internal/storage/sqlite.go) | No (approved 98-row overflow bound, canonicalization & crash-safe sidecar idempotency complete in Slice 3) |
| Non-blocking post-unlock storage health notifications (`PRUNING`, `RECOVERED`, `EMERGENCY`, `REJECTED_BEFORE_COMMIT`, `EVIDENCE_LOSS`, per-signal log-spam suppression, pending state retry & startup emission) | **IMPLEMENTED & VERIFIED** | [`health.go`](../../agent/internal/health/health.go), [`health_signals.go`](../../agent/internal/storage/health_signals.go), [`main.go`](../../agent/cmd/endpoint/main.go) | No (signal channel wired without SQLite lock holding) |
| Unified SQLite quota across events & `detection_scan_status` (`interfaces.ScanStatusStore` + `critical_emergency_writes_total` saturation accounting) | **IMPLEMENTED & VERIFIED** | [`interfaces.go`](../../agent/internal/interfaces/interfaces.go), [`sqlite.go`](../../agent/internal/storage/sqlite.go), [`durable_status.go`](../../agent/internal/detection/durable_status.go) | Yes for Option C clean-status rollup/cap policy |
| Legacy `auto_vacuum=0` migration preflight (`2 * dbSize + 1 MiB` DB dir & `1 * dbSize + 1 MiB` OS VFS temp dir under `PRAGMA temp_store = FILE`, busy WAL reader check, non-destructive preservation) | **IMPLEMENTED & VERIFIED** | [`preflight.go`](../../agent/internal/storage/preflight.go), [`preflight_windows.go`](../../agent/internal/storage/preflight_windows.go), [`preflight_unix.go`](../../agent/internal/storage/preflight_unix.go) | No |
| Option C Hybrid scan-status retention (`detection_status_rollups`, `protected_status_evidence`, clean-ring TTL) | **PROPOSED ONLY (NOT IMPLEMENTED)** | Benchmark model in `storage_policy_bench_test.go` | **YES** (clean ring window, protected cap, export/saturation policy, combined offline target) |
| Byte-weighted lease cache `AcquireArtifactBytes()` | **PROPOSED ONLY (NOT IMPLEMENTED)** | Proposed replacement for [`artifact_cache.go`](../../agent/internal/detection/artifact_cache.go) `GetArtifactBytes()` | **YES** (`MaxAggregateArtifactBytes`, lowered `MaxArtifactSizeBytes`, `GOMEMLIMIT`) |
| YARA-X Consolidated Single-Bundle Compiler (`NewNamespace` bundling) | **EXPERIMENTAL BENCHMARK ONLY (NOT IN PRODUCTION)** | Tested in [`yara_policy_bench_test.go`](../../agent/internal/detection/yara_policy_bench_test.go) | **YES** (bundle-level timeout isolation trade-off / `ErrTimeout` fallback) |
| Governor Autonomous Disk Budget (`StorageBudgetBytes`) | **DISABLED (`0`)** | [`agent/cmd/endpoint/main.go#L187`](../../agent/cmd/endpoint/main.go#L187) | **YES** (after physical low-spec hardware qualification) |

---

## 1. Current Measured Problems & Root Cause Summary

### 1.1 Resolved Root Cause: SQLite Quota Loop Deleting All 43,790 `INFO` Events
Prior to this remediation (`test1.6.3`), `QUOTA_50MIB` hit `STORAGE_EMERGENCY` at `43,791` events (`36.5 min` @ 20 eps) and wiped all `43,790` buffered `INFO` events while leaving `43,790` `detection_scan_status` rows intact. Root causes confirmed in [`agent/internal/storage/sqlite.go`](../../agent/internal/storage/sqlite.go):
1. `getTotalSize()` sums `os.Stat` physical sizes (`agent.db` + `-wal` + `-shm`).
2. `Init()` never configured `PRAGMA auto_vacuum = INCREMENTAL;` (`auto_vacuum = 0` / `NONE`).
3. `enforceQuota()` never checked `PRAGMA freelist_count`, never ran `PRAGMA incremental_vacuum`, and never ran `PRAGMA wal_checkpoint(TRUNCATE)`. Every `DELETE ... LIMIT 50` moved pages to SQLite's internal freelist while `DELETE` + `UPDATE agent_state` appended to `-wal`, so `os.Stat` size stayed `>= 50 MiB` (`52.53 MiB`) through every iteration until `0` `INFO` events remained, and then still entered `STORAGE_EMERGENCY`.
4. **Applied Correction**: `SQLiteStorage.Init()` now configures `PRAGMA auto_vacuum = INCREMENTAL` on new DBs before table creation and runs a guarded checkpoint + `VACUUM` migration on existing legacy (`auto_vacuum = 0`) DBs. `enforceQuota()` now (a) checks reusable internal `freelist_count * page_size` below physical quota, (b) runs non-destructive compaction (`incremental_vacuum` + `wal_checkpoint(TRUNCATE)`) **before** deleting any row, (c) halts with **0 deletes** and explicit `STORAGE_EMERGENCY` if `wal_checkpoint(TRUNCATE)` returns `busy != 0` (active WAL reader), and (d) enforces bounded stall (`maxStalledBatches = 3`) and per-call (`maxBatchesPerCall = 250`) progress termination so non-shrinking physical files never wipe buffered history.

### 1.2 Open Resource Gaps Requiring Owner Approval
1. **Unreclaimable Scan-Status Accumulation & Offline CanonicalEvent Volume**: Unbounded `detection_scan_status` grows at **`20.66–20.67 MB/hr`** net DB (`316.19` gross B/row; `287.12` net B/row) and combined unforwarded `events + findings + status` grows at **`71.82–71.91 MB/hr` net** (`92.88–93.04 MB/hr` pre-checkpoint). Scan-status retention alone cannot yield `<= 10 MB/hr` during long WAN outages because raw JSON `CanonicalEvent` persistence itself consumes **`47.14 MB/hr`** at 20 eps.
2. **Conventional Native YARA-X Memory + Unbounded Buffer Slices**: 64 separate `YaraRule` instances occupy **`90.05 MiB` (`94.43 MB`)** RSS before scanning (`+76.55 MiB`), breaching **`<= 100 MB` RSS** at **`8 MiB` (`96.07 MiB` / `100.73 MB`)** and peaking at **`138.19 MiB` (`144.90 MB`)** on one `50 MiB` scan.

---

## 2. Governing Acceptance Criteria (`low_spec_acceptance_criteria.md`)

From [`docs/evidence/phase4/low_spec_acceptance_criteria.md`](../evidence/phase4/low_spec_acceptance_criteria.md):
- **Hardware Profile A**: 2 vCPU, 2 GB RAM, industrial eMMC/DOM flash.
- **Resident Memory (RSS)**: `<= 100 MB` (`<= 95.37 MiB`) steady-state & burst peak (`WorkingSetSize`/`VmRSS`).
- **Storage Growth Rate**: `<= 10 MB/hour` sustained at 20 eps (`agent.db` + `-wal` + `-shm`).
- **Event Integrity & Visibility Honesty**: Zero unplanned silent event drops; critical events never silently sampled away; blind spots explicit (Architecture Rules #4, #11, #12).
- **Anti-Extrapolation Rule**: All numbers here are `windows/amd64` development workstation measurements (`13th Gen Intel i7-13620H`); Linux 2-vCPU/2GB low-spec hardware qualification remains an **OPEN** Phase 4 gate.

---

## 3. Storage Quota Before/After Evidence & Combined Capacity Model (Sections 1 & 2)

### 3.1 Measured Before vs After `50 MiB` / 20 eps Quota Benchmark (`BenchmarkPhase4_StorageCombined_20EPS_2HourSimulation`)

| Metric (Sequential `SQLiteStorage.Store` + `StoreScanStatusSQL` @ `50 MiB` Quota) | BEFORE Fix (`test1.6.3`) | AFTER Fix (`sqlite.go`) | Improvement / Status |
| --- | --- | --- | --- |
| Quota Exceeded / First Prune Event | `src = 43,791` (`36.5 min`) | `src = 47,500` (`39.6 min`) | Clean compaction delays threshold |
| `auto_vacuum` Mode | `0` (`NONE`) | `2` (`INCREMENTAL`) | Shrinks DB pages on OS disk |
| `INFO` Events Deleted in Quota Event | **`43,790` (100% wiped)** | **`6,500`** (bounded target `0.9 * quota`) | **85% reduction in pruned events** |
| Buffered `INFO` Events Retained | **`0`** | **`41,000`** | **Buffer preserved instead of wiped** |
| Terminal `storage_pressure_state` / Outcome | `EMERGENCY` (`STORAGE_EMERGENCY` err) | `PRUNING` (`Store` succeeded, `emergencyAt=0`) | Graceful recovery |
| Physical Footprint (`db + wal + shm`) | `52,531,136 B` (`48.30M + 4.20M + 0.03M`) | Recovered to `47,144,960 B` (`47.14 MB`); post-ckpt sample `50,494,552 B` (`47.11M db + 3.35M wal + 0.03M shm`) | Physically reclaimed below `50 MiB` |
| Logical DB Pages / Freelist Pages | Uncompacted freelist | `pages = 11,520`, `freelist = 0` | Reclaimed back to filesystem |

Additional post-fix deterministic regression measurements (`sqlite_test.go`, `-race`):
- **`TestStorage_50MiB_20EPS_QuotaCompactionAndRetention`**: Deliberately bulk-preloads `seedCount = 54,500` `INFO` events + statuses in a single raw SQL `Tx` bypassing `s.Store()` / `enforceQuota()`, producing an initial uncheckpointed footprint of `108,303,224 B` (`db=53,882,880 B + wal=54,289,272 B + shm=131,072 B`); the first live `s.Store()` call (`54,501`) immediately invokes `enforceQuota()`, compacts WAL to `24,752 B` and DB to `11,485` pages (`freelist=0`), retains **`45,851`** `INFO` events (`prunedEvents=8,650`) and all `54,500` scan statuses inside `47,198,384 B`.
- **`TestStorage_QuotaEnforcement_MaxOvershootBoundedUnderRepeatedWrites`**: Exercises `1,800` sequential live `s.Store()` calls (`~2.2 MiB` raw telemetry across `14` prune cycles over a `1,048,576 B` / `1 MiB` quota with no bulk preload and periodic WAL reads): max physical footprint = `1,094,936 B` (**max overshoot = `46,360 B` / `4.42%`** above quota), `dropped=1,400`, `retainedINFO=394`, `retainedCRITICAL=6/6`, `endPhysical=1,020,272 B`, `endFreelist=0`.
- **`TestStorage_QuotaPruning_TransactionalCounterConsistency`**: Verifies `pruneQuotaBatchLocked()` selects `state = 'PENDING'` only (`ACKED` sentinel untouched) and atomically rolls back `DELETE FROM events` if updating `agent_state` aborts (`0` deleted, `dropped_total = 0`).
- **`TestStorage_QuotaEnforcement_StalledPhysicalSizeDoesNotWipeHistory`**: Forced `auto_vacuum=0` (550 INFO events over `1 MiB` quota): halt after 3 non-shrinking batches (`150` rows pruned), **retaining `400/550` (`73%`) buffered `INFO` events**, returning explicit `STORAGE_EMERGENCY`.
- **`TestStorage_QuotaEnforcement_BusyCheckpointPreservesBufferedEvents`**: External read txn blocking `wal_checkpoint(TRUNCATE)` (`busy=1`): **`0` rows pruned**, `126` INFO events 100% preserved, `state=EMERGENCY`, returns `STORAGE_EMERGENCY`; after reader closes, `compactLocked()` drops `-wal` from `185,432 B` to `0 B`.

### 3.2 Combined Storage Capacity Model under `50 MiB` (`52,428,800 B`) Quota

*(Authoritative single clean-DB run: `firstPruneAt=47,500`, `dropped=6,500`, `events=41,000`, `statuses=47,500`, `db=47,112,192`, `wal=3,349,592`, `shm=32,768`, `total=50,494,552`, `pages=11,520`, `freelist=0`, `logicalUsedPages=11,520`.)*

Measured component footprints from 144,000 mixed events (2h @ 20 eps):

| Storage Component | Measured Unbounded / Active Footprint | Rate @ 20 eps | Bounded Behavior under Current Code vs Option C |
| --- | ---: | ---: | --- |
| **Canonical Events (`events` + 2 indexes)** | `94.29 MB` / 2h (~636 B JSON + B-tree) | **47.14 MB/hr** *(offline)* | FIFO priority pruning (`DEBUG->INFO->WARNING`, keep `CRITICAL`) when `events + status + WAL >= 50 MiB`. When online & Forwarder drains, approaches ~0. |
| **Derived Findings (`events`, `CRITICAL`)** | ~2.6% of `events` at 3% hit rate (~2.5 MB/2h) | **~1.25 MB/hr** | Never auto-pruned before `WARNING`/`INFO`/`DEBUG`; triggers `STORAGE_EMERGENCY` if findings alone fill disk. |
| **Scan Statuses (`COMPLETE_NO_FINDINGS`)** | Unbounded: ~38.8 MB/2h | **~19.4 MB/hr** | Current production: **unbounded**. Option C (5m ring, `5,644` rows): capped `~1.6 MB` steady. |
| **Protected Statuses (`FINDINGS`/`PARTIAL`/`FAILED`)** | Unbounded: `~2.5 MB/2h` @ 6% non-clean | **~1.25 MB/hr** | Requires dedicated cap + export/ACK lifecycle (Section 5.3). |
| **Option C Clean Rollup Buckets** | `120` 1-min rollup rows (`< 0.1 MB/2h`) | **`< 0.05 MB/hr`** | Transactional watermarked summaries; negligible flash footprint. |
| **WAL & SHM Overhead** | `3.35–4.20 MB` active WAL + `0.03–0.10 MB` SHM | Fixed working band | Bounded via periodic/threshold `wal_checkpoint(TRUNCATE)` to `0` (`busy=0`). |
| **Hysteresis & Temp / Freelist Band** | `5.0 MiB` (`0.9 -> 1.0 × 50 MiB`) | Fixed buffer margin | Reused cleanly via `freelist_count` checks or returned to OS via `incremental_vacuum`. |

**Realistic `50 MiB` Offline Capacity Conclusion**:
- After reserving `~4.2 MiB` active WAL/SHM + `~2.5 MiB` protected/status headroom, **`~43.3 MiB` (`45.4 MB`)** remains for unforwarded `events + findings`.
- At **20 eps** (`47.14 MB/hr` uncompressed raw JSON `events`), **the existing `50 MiB` quota CANNOT sustain 2 hours (`~94 MB` events alone) or 4 hours offline (`10 eps * 2h = ~47 MB` raw events + status)** without pruning oldest buffered `INFO` telemetry around **`~39.6 minutes` (`~47,500` events @ 20 eps)**!
- Even with Option C reducing scan-status growth from `20.67 MB/hr` to **`2.15 MB/hr`**, meeting an offline `<= 10 MB/hr` *combined* budget requires **EITHER** (1) compressed/normalized telemetry payloads (~5x compression on repeated fields), **OR** (2) sizing the approved offline disk budget (e.g., `>= 100–200 MiB` for 2–4h raw offline JSON retention) and defining `10 MB/hr` strictly as net residual steady-state growth when online or under payload compaction.

### 3.3 Audited Pruning Semantics, Quota Bounds & Migration Safety (`agent/internal/storage/sqlite.go`)

1. **Event Pruning Selection & Priority Reality**:
   - **Unacknowledged selection**: Production `RemoveEvent` deletes `202 Accepted` events immediately, DLQ moves remove invalid events, and `pruneQuotaBatchLocked()` explicitly restricts `DELETE` to `WHERE severity = ? AND state = 'PENDING' ORDER BY seq_no ASC LIMIT ?`.
   - **`WARNING` vs `CRITICAL`/`FATAL` protection (Audit Gap for Owner Decision)**: Currently `prunableSeverities = []string{"DEBUG", "INFO", "WARNING"}`, so **`WARNING` IS eligible as Tier-3 FIFO prune data** (not protected), whereas `CRITICAL` and `FATAL` are excluded from pruning and allowed to attempt persistence even in `STORAGE_EMERGENCY`. Retention priorities were **not** silently changed.
   - **Findings & source evidence**: `detection/finding` rows of `CRITICAL` severity (such as built-in `RealIOCExecRule`) are never pruned by `enforceQuota()`, though `DELETE` filters by `severity` rather than `category != 'detection/finding'` (so custom `INFO`/`WARNING` rules would be prunable) and older `INFO` source events referenced by `evidence_event_ids` **are** pruned FIFO once disk pressure hits.
   - **Accounting & crash atomicity**: `pruneQuotaBatchLocked()` commits each 50-row `DELETE` and `UPDATE agent_state SET dropped_total = ..., dropped_<sev> = ..., storage_pressure_state = 'PRUNING'` inside a single serializable `sql.Tx`. Counters are aggregate per-severity counts (not sequence-range watermarks).
   - **Health signaling gap**: Quota pruning logs diagnostics (`"Disk pressure: pruned ..."`, `"STORAGE_EMERGENCY: ..."`) and updates `agent_state.storage_pressure_state`, but **`SQLiteStorage` does not emit a `health.Signal` to `health.Manager` / `healthCh`** today.
2. **Production Overshoot Analysis (`50 MiB` Quota)**:
   - Normal sequential `s.Store()` calls run `enforceQuota()` before each commit (`~10–64 KiB` single-event+status+WAL frame overshoot per cycle, bounded at `46,360 B` over `1,800` live writes / `14` cycles at `1 MiB`). `StoreScanStatusSQL()` writes outside `s.Store()` (bounded on the next `s.Store()`), and `CRITICAL`/`FATAL` stores intentionally proceed past `STORAGE_EMERGENCY` without silent drops.
3. **`migrateToIncrementalAutoVacuum()` Safety & Upgrade/Rollback**:
   - **New DBs**: `Init()` sets `PRAGMA auto_vacuum = INCREMENTAL;` when `page_count == 0 && auto_vacuum != 2` **before** `PRAGMA journal_mode = WAL` and table creation.
   - **Existing DBs**: `Init()` runs `PRAGMA integrity_check;` first (corrupt DBs rename via `degradeStorage`), then if `page_count > 0 && auto_vacuum != 2`, runs `PRAGMA wal_checkpoint(TRUNCATE);` -> aborts cleanly with `busy=%d` before touching data if an active WAL reader exists -> executes `PRAGMA auto_vacuum = INCREMENTAL;` + `VACUUM;` (requiring `~1x–2x` DB size free temporary disk space) -> verifies `auto_vacuum == 2` -> restores `WAL` + `NORMAL`.
   - **Crash & Failure Behavior**: Interrupted `VACUUM` rolls back atomically via SQLite rollback journal and retries on next startup; migration failure closes `db` and exits `endpoint` via `log.Fatalf` **without** renaming `agent.db` to `.corrupt.*`. Forward-upgraded `auto_vacuum = 2` DBs remain readable/writable on older binaries (which simply leave freed pages on the freelist instead of incrementally vacuuming).

---

## 4. Production Memory-Lease & YARA-X Readiness Clarifications (Sections 3 & 4)

### 4.1 Clarifying `AcquireArtifactBytes()` Status (`Section 3`)
1. **Experimental / Design Proposal Only**: `AcquireArtifactBytes()` has **0 references** in any `.go` file (`Select-String` verified across `agent/`, `pkg/`, `server/`). It is **NOT** part of production code.
2. **Production Caller (`GetArtifactBytes`)**: Only `YaraRule.evaluateFile` ([`yara_rule.go:125`](../../agent/internal/detection/yara_rule.go#L125)) calls `GetArtifactBytes(tenantID, eventID, path)`.
3. **No `release()` Function in Production**: `YaraRule.evaluateFile` receives a bare `[]byte`; cache cleanup relies solely on `defer ClearArtifactCache(ev.TenantID, ev.EventID)` in [`engine.go:216`](../../agent/internal/detection/engine.go#L216).
4. **Live Slice Accounting & `ClearArtifactCache`**: Currently, `ClearArtifactCache` and `evictOldestLocked` delete map keys **only**. As measured in `yara_policy_bench_test.go`, slices held outside the cache remain pinned in heap (`104.40 MiB` / `170.21 MiB` RSS) with zero byte tracking.
5. **Production Concurrency**: [`agent/cmd/endpoint/main.go:149`](../../agent/cmd/endpoint/main.go#L149) runs `detEngine.Evaluate` strictly sequentially (1 goroutine in `ingestion.Engine.Run`, max 1 artifact buffer per event). However, `Engine.Evaluate` and `GetArtifactBytes` are exported symbols, so concurrent external/test calls across distinct `(tenantID, eventID)` keys can accumulate multiple 50 MiB allocations concurrently today without reservation checks.
6. **Constants Preserved**: `MaxArtifactSizeBytes = 50 * 1024 * 1024` (`50 MiB`) remains unchanged pending owner approval of aggregate lease caps.

### 4.2 YARA-X Consolidated Bundle Readiness Comparison (`Section 4`)

Verified via **`TestExperiment_YaraXConventionalVsConsolidated_Readiness`** (`PASS 4.04s`, `READINESS_EXP_EXIT=0`) on identical inputs (`yara-x v1.20.0`, `ErrorOnSlowPattern(true)`, `ErrorOnSlowLoop(true)`, `EnableIncludes(false)`, `PerRuleScanTimeout = 2s`):

| Test Criterion (Identical Inputs) | Conventional (`N × YaraRule` + `Engine.Evaluate`) | Consolidated (`1 × yara_x.Rules` Bundle) | Verdict |
| --- | --- | --- | --- |
| 1 & 7. Valid rule + invalid syntax / slow compile (`EXT-INVALID-SYNTAX`, `EXT-SLOW-COMPILE`) | Isolates both errors as warnings; compiles 2 valid rules | Isolates both errors via `AddSource`; compiles 2 valid rules (`Count() == 2`) | **Equivalent** |
| 2. Duplicate YARA names (`rule duplicate_rule_id`) | Isolated separate `Rules` structs | Isolated per-manifest `compiler.NewNamespace(id)` | **Equivalent** |
| 3 & 8. Deterministic `RuleID`, `RuleVersion`, manifest integrity | Preserved per `YaraRule` struct | Preserved via `Namespace() -> manifestMeta[ns]` | **Equivalent** |
| 4, 5 & 6. Pathological runtime rule (`SEQ-SLOW-MIDDLE`) between `[SEQ-VALID-BEFORE, SEQ-VALID-AFTER]` (`slow_ab.bin`) | `SEQ-VALID-BEFORE` matched (`Finding 1`); `SEQ-SLOW-MIDDLE` hit `ErrRuleScanTimeout` (`1.96s`); **`SEQ-VALID-AFTER` STILL RAN and matched (`Finding 2`)** -> Status `PARTIAL_SCAN_RULE_TIMEOUT`, **`findings = 2`**. | Single `Scanner.Scan` hit `yara_x.ErrTimeout` -> **`scanErr = timeout`, `matchedNamespacesOnTimeout = []`!** **Neither `SEQ-VALID-BEFORE` nor `SEQ-VALID-AFTER` produced matches on timeout.** | **CRITICAL DIFFERENCE — Do NOT switch blindly** |
| Baseline / 64-rule RSS & 5 MiB Latency | `90.05 MiB` RSS; `126.00 ms` latency | `21.44 MiB` RSS (`9.4x` lower native); `2.82 ms` latency (`44.6x` faster) | **Massive RAM/CPU gain** |

**Readiness Conclusion**: Do **not** replace `YaraRule` in production until the owner approves the timeout trade-off **or** adopts a **Consolidated Primary + Individual Fallback on `ErrTimeout`** pattern (run consolidated scan normally at `~2.8 ms` / `21 MiB`; *only* if `Scanner.Scan` returns `yara_x.ErrTimeout`, fall back to sequentially scanning per-rule rules/sources for that event or quarantine the timing-out rule so valid rules never go blind).

---

## 5. Recommended Policy & Governance Resolution (Sections 2 & 5)

### 5.1 Storage Policy Options & Recommendation (**Option C — Hybrid Retention**)
*(All measured on the identical 144k mixed stream after `TRUNCATE`; NO unapproved policy code implemented yet.)*

- **Option A (Stratified 15m Clean Window + Non-Clean + 120 Rollups)**: `7.53 MB/2h` (`3.77 MB/hr`).
- **Option B (Rollups Only: 0 Clean Rows + Non-Clean + 120 Rollups)**: `2.74 MB/2h` (`1.37 MB/hr`), loses all individual clean audit lookups.
- **Option C (Hybrid: Bounded Hot Clean Ring + Separate `protected_status_evidence` + Transactional Clean Rollups)**: `4.30 MB/2h` (`2.15 MB/hr`). **Recommended**.

### 5.2 Resolving Protected-Status Exhaustion (No Contradictory Infinite Guarantees)
Protected evidence (`COMPLETE_WITH_FINDINGS`, `PARTIAL_*`, `FAILED`) **cannot** simultaneously have infinite lifetime and a finite flash cap. Explicit saturation lifecycle:
1. **Export/ACK Priority**: Every protected row tracks `exported_at` / `acked_at`. While **offline** (un-acked) and below `MaxProtectedStatusBytes` *(unapproved value)*, protected rows are never deleted ahead of clean rows. Once **confirmed exported/acknowledged** by central SOC (or locally archived), aged protected rows become reclaimable under quota pressure (`COMPLETE_WITH_FINDINGS` metadata already exists on central SOC; local retention retains only un-acked or bounded window).
2. **Offline Protected Cap Exhaustion**: When prolonged WAN loss causes un-acked protected evidence *itself* to reach `MaxProtectedStatusBytes`:
   - Step 1: Compact all clean hot-ring rows into `detection_status_rollups` first.
   - Step 2: Increment deterministic overflow counters (`overflow_partial_count`, `overflow_failed_count`, `overflow_findings_status_count`) inside a watermark row (`protection_evidence_saturated = 1`), log an explicit critical blind-spot alert, and emit a `CRITICAL` health signal before evicting oldest **un-linked `PARTIAL_*`** rows first, then oldest **`FAILED`**, preserving `COMPLETE_WITH_FINDINGS` status rows last (note: derived `detection/finding` `CRITICAL` events remain protected separately in `events`).

### 5.3 Transactional, Idempotent Watermarked Clean-Status Rollups
To prevent silent confusion between unrecorded failures (`ErrScanStatusNotFound`) and pruned clean scans:
1. Assign a monotonic local sequence or `source_seq_no` to evaluated status rows and store `clean_rollup_watermark_seq` in `agent_state` / `detection_rollup_state`.
2. Rollups execute inside **one serializable SQLite transaction**:
   - Select oldest contiguous batch `source_seq_no <= targetSeq` of `COMPLETE_NO_FINDINGS` rows (grouped by `(tenant_id, site_id, minute_bucket)`).
   - `INSERT INTO detection_status_rollups (...) ON CONFLICT(tenant_id, site_id, bucket_start) DO UPDATE SET clean_count = clean_count + excluded.clean_count ... WHERE excluded.max_seq > detection_status_rollups.last_seq_no;` (strictly idempotent!).
   - Advance `clean_rollup_watermark_seq = targetSeq`.
   - `DELETE FROM detection_scan_status WHERE scan_status = 'COMPLETE_NO_FINDINGS' AND source_seq_no <= ?` in the **same transaction**.
   - Any missing event *outside* `[0, clean_rollup_watermark_seq]` returns explicit `ErrScanStatusNotFound` (never implicitly clean).

### 5.4 Decisions Requiring Explicit Owner Approval
1. **Approved `Option C` Parameters**: clean hot-ring window/row cap, `MaxProtectedStatusBytes` cap, and offline export/overflow order (`PARTIAL_*` before `FAILED` vs halt ingest).
2. **Offline Telemetry Budget Alignment**: Confirm how `<= 10 MB/hr` applies given raw JSON `CanonicalEvent` rate of `47.14 MB/hr` @ 20 eps offline (compressed batching vs increased `StorageBudgetBytes` / `quotaBytes` vs online-only steady-state interpretation).
3. **Approved Memory Ceilings**: Whether to implement `AcquireArtifactBytes()` with lowered `MaxArtifactSizeBytes` (recommended `<= 16 MiB` or `25 MiB`), `MaxAggregateArtifactBytes` (recommended `<= 32 MiB`), and `GOMEMLIMIT` (`~70–80 MiB`) to enforce `<= 100 MB` RSS.
4. **Approved YARA-X Compilation Mode**: Whether to adopt Consolidated Bundle + **Sequential Per-Rule Fallback on `ErrTimeout`**, solving both `+76 MiB` native RSS bloat and single-rule timeout blinding.

---

## 6. Implementation & Test Plan Upon Owner Approval

1. **Storage Policy Rollout**: Add `detection_status_rollups` & `protected_status_evidence` tables + transactional watermark rollup job; verify idempotency across simulated crash/restart mid-compaction and protected overflow signaling.
2. **Memory & Compiler Rollout**: Add `AcquireArtifactBytes()` + `pinCount` release tests (`-race`), optionally pair consolidated YARA-X bundle + timeout fallback test proving `SEQ-VALID-BEFORE` & `SEQ-VALID-AFTER` survive `SEQ-SLOW-MIDDLE` timeout while keeping idle RSS `~21 MiB`.
3. **Target Hardware Gate**: Run `scripts/verify-linux.sh` and physical/container-constrained 2-vCPU / 2 GB Linux tests per `low_spec_acceptance_criteria.md`.

---

## 7. Detection Evidence Preservation Audit & Design Options

### 7.1 Dependency Audit Across Storage & Detection Tables
1. **`events` (source telemetry)**: Stored with `state IN ('PENDING', 'ACKED')` (removed immediately on HTTP 202 via `RemoveEvent`) and `severity IN ('DEBUG', 'INFO', 'WARNING', 'CRITICAL', 'FATAL')`. Quota pruning executes `DELETE FROM events WHERE severity = ? AND state = 'PENDING' ORDER BY seq_no ASC LIMIT ?` in `['DEBUG', 'INFO', 'WARNING']` priority order.
2. **Derived Findings (`category = 'detection/finding'` stored inside `events`)**: Created synchronously by `detection.Engine.Evaluate` via `GenerateFinding` (`agent/internal/detection/engine.go`), storing `tenant_id`, `severity` (inherited from `rule.Severity()`), `source = 'local_detection'`, deterministic UUIDv5 `event_id`, and `Metadata["evidence_event_ids"] = []string{ev.EventID}`.
   - Built-in rules (`RealIOCExecRule`, `YaraRule`) emit `CRITICAL` findings, which are exempt from quota pruning.
   - Custom rules with `INFO`/`WARNING` severity emit `INFO`/`WARNING` findings that share `events` severity pruning eligibility.
3. **`detection_scan_status`**: Keyed by `(tenant_id, source_event_id)` (`status_id` primary key). Survives `RemoveEvent` and source-event quota pruning so scans do not silently disappear into clean assumptions. Missing rows return `interfaces.ErrScanStatusNotFound` (`FAILED`/`COMPLETE_WITH_FINDINGS`/`PARTIAL_*` are never guessed as `COMPLETE_NO_FINDINGS`).
4. **Immediate Integrity Remediation & Lifecycle (`finding_evidence_refs`, Implemented Without Changing Priorities)**:
   - Durable dependency table `finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason, updated_at)` populated transactionally whenever a `detection/finding` event commits (plus startup backfill). Cross-tenant source references are rejected and stored explicitly as `SOURCE_TENANT_MISMATCH`.
   - All transitions filter by `tenant_id` (preserving multi-tenant isolation) and keep non-`ACTIVE` terminal rows bounded at **`maxEvidenceLossRefRows = 256`** via `compactEvidenceRefsTx` (compacting oldest resolved/terminal loss rows while atomically incrementing `agent_state.compacted_evidence_refs_total` and setting `evidence_refs_saturated = 1`; `ACTIVE` refs are never compacted).

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: Finding stored & source in events (same tenant)
    [*] --> SOURCE_NOT_IN_EVENTS: Finding stored, source absent
    [*] --> SOURCE_TENANT_MISMATCH: Cross-tenant source_event_id rejected
    [*] --> SOURCE_IN_DLQ: Source already in DLQ at index time
    [*] --> PRUNED_UNEXPORTED: Source already quota-pruned at index time
    ACTIVE --> FORWARDED_ACKED: RemoveEvent(source_event_id)
    ACTIVE --> SOURCE_IN_DLQ: MoveToDLQ(source_event_id)
    ACTIVE --> PRUNED_UNEXPORTED: pruneQuotaBatch(source_event_id)
    ACTIVE --> FINDING_PRUNED: pruneQuotaBatch(finding_event_id)
    ACTIVE --> FINDING_IN_DLQ: MoveToDLQ(finding_event_id)
    FORWARDED_ACKED --> FINDING_IN_DLQ: MoveToDLQ(finding_event_id)
    SOURCE_IN_DLQ --> FINDING_IN_DLQ: MoveToDLQ(finding_event_id)
    PRUNED_UNEXPORTED --> ACKED_AFTER_EVIDENCE_LOSS: RemoveEvent(finding_event_id)
    SOURCE_IN_DLQ --> ACKED_AFTER_EVIDENCE_LOSS: RemoveEvent(finding_event_id)
    FORWARDED_ACKED --> [*]: RemoveEvent(finding_event_id) cleanup
    ACTIVE --> [*]: RemoveEvent(finding_event_id) cleanup
```

| Current State | Trigger | Next State | Loss Marker Impact |
| :--- | :--- | :--- | :--- |
| `ACTIVE` | `RemoveEvent(source_event_id)` (HTTP 202) | `FORWARDED_ACKED` | No loss recorded |
| `ACTIVE` | `MoveToDLQ(source_event_id)` | `SOURCE_IN_DLQ` (`loss_reason='source_in_dlq'`) | Source preserved in `dead_letter_queue` |
| `ACTIVE` | Quota prune deletes source row | `PRUNED_UNEXPORTED` (`QUOTA_PRUNED_FINDING_EVIDENCE`) | Increments `evidence_loss_total`, writes `QUOTA_PRUNED_EVIDENCE` range |
| `ACTIVE` | Quota prune deletes `INFO`/`WARNING` finding | `FINDING_PRUNED` (`QUOTA_PRUNED_FINDING`) | Increments `evidence_loss_total`, writes `QUOTA_PRUNED_FINDING` range, keeps `detection_scan_status` |
| `ACTIVE`, `FORWARDED_ACKED`, `SOURCE_NOT_IN_EVENTS`, `SOURCE_IN_DLQ` | `MoveToDLQ(finding_event_id)` | `FINDING_IN_DLQ` (`finding_in_dlq`) | Finding preserved in `dead_letter_queue`; `PRUNED_UNEXPORTED` refs remain preserved |
| `ACTIVE`, `FORWARDED_ACKED`, `SOURCE_NOT_IN_EVENTS`, `SOURCE_TENANT_MISMATCH` | `RemoveEvent(finding_event_id)` | *[Deleted / cleaned up]* | Resolved ref cleaned cleanly |
| `PRUNED_UNEXPORTED`, `SOURCE_IN_DLQ` | `RemoveEvent(finding_event_id)` | `ACKED_AFTER_EVIDENCE_LOSS` | Evidence-loss history preserved durably; terminal rows bounded `<= 256` |

### 7.2 Comparative Options for Avoiding Source-Evidence Loss (Awaiting Owner Decision)
Because severity pruning tiers (`DEBUG`/`INFO`/`WARNING` prunable; `CRITICAL`/`FATAL` protected) cannot be modified unilaterally without owner approval, three architectural options were evaluated:

| Criterion | Option A: Protect Source Event Referenced by Unexported Finding | Option B: Snapshot Minimal Evidence Payload inside Derived Finding | Option C: Export/ACK-Linked Retention Across Evidence & Findings |
| :--- | :--- | :--- | :--- |
| **Mechanism** | Exclude `events.event_id` present in `finding_evidence_refs(evidence_state='ACTIVE')` from quota pruning until finding is ACKed or emergency cap reached. | Copy bounded canonical source fields (`metadata`, `src`, `dst`, `action`, `occurred_at`, hash/path) into finding `Metadata["evidence_snapshot"]` at match time. | Promote referenced source + finding into an export-coupled unit; retain both while offline un-acked up to approved `MaxEvidenceReserveBytes`, then age/overflow explicitly. |
| **Storage Cost** | `0` duplicate bytes when finding & source coexist; holds 1 full source row (~0.6–16 KB) unpruned per active finding. | `+0.6 KB` to `+16 KB` duplicated inside every finding (~`2x` per hit even during normal online operation unless capped). | `0` duplicate bytes online (`RemoveEvent` clears both); configurable offline pin budget. |
| **Query Behavior** | Existing finding/evidence joins work directly via `source_event_id` with full source fidelity while protected. | Self-contained `finding` event immediately readable on central SOC even if source `INFO` row was dropped locally during prolonged WAN loss. | Requires consulting export state (`FORWARDED_ACKED`) + `finding_evidence_refs` during local inspection. |
| **Crash Recovery** | Transactional via existing `finding_evidence_refs` table; zero stale locks after restart. | Crash-atomic inside single `Store(finding)` insert; zero extra orphan-ref cleanup needed. | Needs idempotent ACK state synchronization between `RemoveEvent` and finding export. |
| **Offline Behavior** | Under prolonged WAN loss + high finding rate, protected source + finding rows together reach `STORAGE_EMERGENCY` slightly sooner (~3% faster @ 3% hit rate). | Allows normal FIFO pruning of source `INFO` telemetry immediately under flash pressure while keeping forensic context inside the `CRITICAL` finding. | Best combined model if paired with Option B snapshot fallback upon `MaxEvidenceReserveBytes` exhaustion. |

---

## 8. Complete Telemetry-Loss Path Audit & Bounded Durable Accounting

### 8.1 Audit of All 7 Telemetry & Event-Loss Paths
1. **SQLite quota pruning (`agent/internal/storage/sqlite.go:pruneQuotaBatchDetailedLocked`)**: Durably accounted inside single `sql.Tx` updating `events`, `finding_evidence_refs`, `telemetry_loss_ranges` (`QUOTA_PRUNED`, `QUOTA_PRUNED_EVIDENCE`, `QUOTA_PRUNED_FINDING`), and `agent_state` (`dropped_total`, `dropped_debug`, `dropped_info`, `dropped_warning`, `evidence_loss_total`, `storage_pressure_state = 'PRUNING'`).
2. **Pre-commit rejected writes on `STORAGE_EMERGENCY` (`Store`, `StoreScanStatus`)**: Recorded transactionally inside `recordRejectedBeforeCommitLocked` using `telemetry_rejected_events` (bounded durable `maxRecentRejectedDedup = 256` window tracking exact `event_id`, `tenant_id`, `source`, `severity`, `loss_reason` without fabricating `seq_no` -> `SeqStart=0, SeqEnd=0`). Failed or uncertain pre-commit transactions roll back atomically without poisoning deduplication state, retries across restarts within the 256-entry window are idempotent, and older IDs evicted beyond 256 increment `rejected_dedup_evicted_total` so table growth stays bounded $O(1)$.
3. **In-memory queue & collector overflow (`agent/internal/eventqueue/queue.go`, `collectors/filesystem/collector.go`, `storage/queue_loss_bridge.go`)**: Overflows (`ErrQueueAtCapacity`, `TryEnqueue` full, filesystem `StateEmergency`/`StateResourceSaver` throttling) invoke `ExternalLossSink` (`ExternalLossBridge`) strictly **outside** queue/collector locks into a bounded `64`-bucket accumulator flushed asynchronously and on shutdown (`PreStorageCloseFlush` in `ExecuteShutdown`) to SQLite (`LossKindExternalQueueDrop`, `agent_state.external_queue_dropped_total`). When SQLite is unavailable, failed flushes retain deltas, increment `FlushErrorsTotal`, log `ERROR`, and write an atomic `<dbPath>.queue_loss_unrecorded.json` sidecar reconciled automatically by `SQLiteStorage.Init()` on restart. **Exact Limitation**: if both SQLite and filesystem sidecar writes fail simultaneously or abrupt `SIGKILL` occurs during the brief sub-second async window while SQLite is down before the sidecar writes, in-memory delta counts cannot be guaranteed across hard process death.
4. **Database write failure before commit (`ErrStoreFailedBeforeCommit` / `ErrStoreUncertain`)**: Non-quota DB write errors return `ErrStoreFailedBeforeCommit` / `ErrStoreUncertain` to `ingestion/engine.go`, which retries uncertain errors `3x`, routes recoverable items to `dead_letter_queue`, spills to `agent_emergency_spill.log`, or records `OutcomeDropped` in `resourcereport` when SQLite itself is unhealthy/unwritable.
5. **Forwarding failures / retry exhaustion (`agent/internal/forwarder/forwarder.go`)**: Retryable `429`/`5xx`/transport failures call `MarkFailed` with capped exponential backoff (`maxBackoffSeconds = 3600s`) and **do not auto-delete rows**; invalid `400`/marshal rows move to `dead_letter_queue` (`MoveToDLQ`).
6. **Normal HTTP `202 Accepted` deletions (`RemoveEvent`)**: Executed transactionally: removes `event_id`, updates `finding_evidence_refs` (`ACTIVE -> FORWARDED_ACKED` / cleans resolved finding refs / transitions loss-bearing finding refs to `ACKED_AFTER_EVIDENCE_LOSS`), and **explicitly never** increments `dropped_*` or writes `telemetry_loss_ranges`.
7. **Abrupt process kill / crash during pruning**: All pruning state transitions execute inside one serializable `sql.Tx`. Kill before commit rolls back `DELETE`, ref updates, loss range updates, and `agent_state` counters together (`TestStorage_QuotaPruning_TransactionalCounterConsistency`).

### 8.2 Bounded Attribution-Preserving Loss Ledger Schema
- **`telemetry_loss_ranges` (`<= 256` rows)**: Contiguous per-stream ranges `(device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, related_finding_ids, finding_ids_truncated)`. Same-stream pairs fold cleanly on compaction preserving exact `tenant_id`, `source`, and sequence bounds.
- **`telemetry_loss_attribution_rollups` (`<= 256` rows)**: When >256 distinct ranges exceed `telemetry_loss_ranges` without a same-stream pair, oldest rows promote into per-`(device_id, tenant_id, source, loss_kind, severity)` attribution rollups (`AttributionDegraded = false`), preserving exact tenant/source identity, meaningful per-stream `[seq_start, seq_end]`, and explicit `finding_ids_truncated` tracking without cross-tenant merging or `<SATURATED_MULTIPLE>` strings.
- **`telemetry_loss_unattributed_overflow` (keyed by `device_id, loss_kind, severity`)**: Only when >256 unique `(tenant, source, kind, severity)` streams overflow `telemetry_loss_attribution_rollups` does compaction move the oldest stream to the unattributed overflow table (`SeqRangeLost = true`, `SeqStart = 0, SeqEnd = 0`), setting `agent_state.attribution_degraded = 1` explicitly while keeping exact summed `event_count == DroppedTotal + RejectedBeforeCommitTotal + ExternalQueueDroppedTotal` and bounded `related_finding_ids` (`<= 16`, explicit `FindingIDsTruncated`).
- Preserves existing `resourcereport` compatibility (`resourcereport.Sample.DurableStorage.PrunedEventsTotal` remains `null` per `resourcereport/report_test.go:481` until explicit telemetry-report field rollout is approved).

---

## 9. Storage Health Signal Architecture (`health.Notifier`, Failure Suppression & Startup)
1. **Interfaces & Constants (`agent/internal/health/health.go`)**: Added `Notifier` (`Notify(*Signal) error`), non-blocking `(*Manager).Notify` (returning `ErrHealthChannelFull` or `ErrHealthSinkUnavailable` while incrementing `DeliveryFailures()` atomically and deduplicating repeated identical failure log lines via `loggedFailKeys`), and distinct states/types: `NORMAL`, `PRUNING`, `RECOVERED`, `EMERGENCY`, `REJECTED_BEFORE_COMMIT`, `EVIDENCE_LOSS`.
2. **Deadlock-Free Post-Unlock Dispatch & Bounded Pending Retry (`agent/internal/storage/health_signals.go`)**: `Store`, `StoreScanStatus`, `CheckPressureRecovery`, and `Init` collect candidate signals inside `s.mu` and dispatch outside all locks. `storageHealthTracker` suppresses repeated identical error logs across interleaving signal types using per-signal `loggedFailureKeys` while retaining latest pending state/rejected/evidence-loss slots (`O(1)`) so delivery retries automatically once channel capacity frees up (`FlushHealthSignals()` or subsequent operations).
3. **Startup Persisted Pressure & Recovery**: `Init()` restores persisted `PRUNING`/`EMERGENCY` state and dispatches the startup notification at `Init()` completion (or immediately upon `SetHealthNotifier(n)` when wired afterward in `endpoint/main.go`). Recovery `< 0.9 * quotaBytes` (including reusable-freelist fast path) clears `storage_pressure_state = 'OK'`, emits `RECOVERED`, and resets `rejectedAlerted` so subsequent emergency episodes alert cleanly.

---

## 10. Unified Scan-Status Quota Enforcement & Legacy Migration Preflight

### 10.1 Unified SQLite Quota Across `events` & `detection_scan_status`
- All production scan-status writes route via `Engine.Evaluate` -> `RecordDurableScanStatus` -> `interfaces.ScanStatusStore` (`SQLiteStorage.StoreScanStatus`) under `s.mu` + `enforceQuotaLocked` (`FAILED`/`COMPLETE_WITH_FINDINGS` -> `CRITICAL`, `PARTIAL_*` -> `WARNING`, `COMPLETE_NO_FINDINGS` -> `INFO`). `StoreScanStatusSQL` is restricted to unit benchmarks and raw `*sql.DB` helpers without direct bypasses in production.
- Repeated `CRITICAL` scan-status writes above quota set `storage_pressure_state = 'EMERGENCY'`, emit `SignalTypeStorageEmergency`, and increment `critical_emergency_writes_total` (`EmergencySaturationWritesTotal`), while prunable `COMPLETE_NO_FINDINGS` / `PARTIAL_*` status writes reject cleanly with `ErrStoreFailedBeforeCommit`. Missing statuses return `ErrScanStatusNotFound` (never `COMPLETE_NO_FINDINGS`).

### 10.2 Hardened Legacy Migration Preflight & SQLite VFS Temp-Dir Resolution (`agent/internal/storage/preflight*.go`)
1. **Busy WAL Reader Check**: Before touching `auto_vacuum`, `migrateToIncrementalAutoVacuumWithPreflight` runs `PRAGMA wal_checkpoint(TRUNCATE)`. If `busy != 0`, migration aborts cleanly with `ErrMigrationBusyWAL` (`BLOCKED_BUSY_WAL`) without renaming the DB.
2. **Platform-Accurate VFS Temp-Directory Selection (Verified Against `modernc.org/sqlite@v1.57.0`)**:
   - **Windows (`_winGetTempname` in `sqlite_windows.go`)**: Checks `PRAGMA temp_store_directory` first if explicitly configured; otherwise invokes Win32 **`GetTempPathW()`** (`preflight_windows.go`), ignoring POSIX `SQLITE_TMPDIR`.
   - **Unix (`_unixTempFileDir` in `sqlite_g_0000000000000003.go`)**: Checks writable `PRAGMA temp_store_directory`, then tests existing writable directory precedence: `SQLITE_TMPDIR` -> `TMPDIR` -> `/var/tmp` -> `/usr/tmp` -> `/tmp` -> effective working directory -> DB dir fallback.
3. **Why `PRAGMA temp_store = MEMORY` Needed Explicit Override During `VACUUM`**: Inspection of `_sqlite3RunVacuum` (`ATTACH '' AS vacuum_XXXXXX`) and `_sqlite3BtreeOpen` (`BTREE_MEMORY` when `isTempDb && sqlite3TempInMemory(db)`) proved that while `PRAGMA temp_store = MEMORY` is active, SQLite allocates the transient `vacuum_XXXXXX` copy in heap RAM instead of `tempDir`, risking OOM on low-spec 2 GB devices while leaving `tempDir` disk preflight unused for the transient DB. `migrateToIncrementalAutoVacuumWithPreflight` therefore temporarily executes `PRAGMA temp_store = FILE;` for `VACUUM;` (ensuring `VACUUM` actually writes to the preflighted `tempDir` with `>= dbBytes + 1 MiB` free alongside `>= 2 * dbBytes + 1 MiB` on `dbDir`) and restores `PRAGMA temp_store = MEMORY;` immediately afterward.

---

## 11. Final Acceptance Review & Evidence Reconciliation (`test1.6.7`)

### 11.1 Rejected-Write Idempotency Guarantee (`telemetry_rejected_events`)
- **Bounded Window Only**: Idempotency for pre-commit `STORAGE_EMERGENCY` rejections is guaranteed **only while `event_id` remains inside the newest `256` committed entries** (`maxRecentRejectedDedup = 256`, FIFO-evicted by `dedup_seq ASC`). Never claim unlimited exactly-once accounting across a finite 256-row window.
- **Post-Eviction Replay Behavior**: Once `event_id` is evicted (`rejected_dedup_evicted_total` incremented), replaying that same `event_id` treats it as unseen, inserts it back into `telemetry_rejected_events` (evicting one older row), and increments both `rejected_before_commit_total` and `telemetry_loss_ranges` (`REJECTED_BEFORE_COMMIT`) by `+1` (`TestStorage_RejectedBeforeCommit_PostEvictionReplayIncrementsCount`).
- **Unique Key & Global vs Tenant/Source Identity**:
  - `telemetry_rejected_events` enforces `event_id TEXT NOT NULL UNIQUE` (`dedup_seq` PK) matching global `event_id PRIMARY KEY` on `events` and `dead_letter_queue`.
  - `tenant_id` and `source` are stored as attribution metadata columns on `telemetry_rejected_events` (propagated directly into `telemetry_loss_ranges`), rather than columns of its SQL `UNIQUE` index.
  - Therefore, regular `CanonicalEvent.EventID` must be globally unique across tenants/sources (enforced identically by `events.event_id PRIMARY KEY`). `StoreScanStatus()` achieves tenant-scoped uniqueness within the same `UNIQUE(event_id)` key via deterministic UUIDv5 `status_id = SHA1(tenantID + ":scan_status:" + sourceEventID)`.
- **Uncertain-Commit Reconciliation**: When `recordRejectedBeforeCommitLocked` returns `ErrStoreUncertain` (on `tx.Commit()` failure or post-commit error), `ingestion.Engine.ProcessEvent` retries up to `3x` using the **identical** `event_id`. If SQLite actually committed the rejection tx, retry observes `event_id` already present in `telemetry_rejected_events` and returns idempotently without double-counting (`TestStorage_RejectedBeforeCommit_TxFailureAndUncertainCommit`); if the tx rolled back, retry records it cleanly once.

### 11.2 Loss-Ledger Row Bounds, Overflow Math & Attribution Degradation Signaling
- **`telemetry_loss_ranges`**: Hard capped at `<= 256` rows (`maxLossRangeRows`).
- **`telemetry_loss_attribution_rollups`**: Hard capped at `<= 256` unique `(device_id, tenant_id, source, loss_kind, severity)` stream rows (`maxAttributionRollupRows`).
- **`telemetry_loss_unattributed_overflow`**: `PRIMARY KEY (device_id, loss_kind, severity)` -> exact worst-case bound = **`|distinct_device_ids| * |distinct_loss_kinds| * |distinct_severities|`**. On a single edge device (`D = 1`) with `6` canonical/ledger `LossKind*` values (`QUOTA_PRUNED`, `QUOTA_PRUNED_EVIDENCE`, `QUOTA_PRUNED_FINDING`, `REJECTED_BEFORE_COMMIT`, `EXTERNAL_QUEUE_DROP`, `COLLECTOR_THROTTLED`; or `7` including `SATURATED_OVERFLOW`) and `6` severities (`DEBUG`, `INFO`, `WARNING`, `CRITICAL`, `FATAL`, `MIXED`), the table is strictly bounded to **`<= 36–42` rows** per device (`25` active production `(loss_kind, severity)` cells across `5` active kinds x `5` canonical severities), independent of tenant, source, or event volume.
- **Irrecoverably Lost Information on Overflow**: Folding a stream out of `telemetry_loss_attribution_rollups` into `telemetry_loss_unattributed_overflow` preserves exact `event_count`, explicit `distinct_streams_folded`, and bounded `related_finding_ids` (`<= 16`, `finding_ids_truncated` flag), while **irrecoverably discarding** per-stream `tenant_id`, per-stream `source`, individual `last_event_id` / `loss_reason`, and meaningful per-stream `[seq_start, seq_end]` (`seq_range_lost = 1`, `attribution_degraded = 1`).
- **Health Signal & Restart Visibility**: Reaching overflow sets `agent_state.attribution_degraded = 1`, emits visible `SignalTypeStorageAttributionDegraded` (`ATTRIBUTION_DEGRADED`) post-unlock, and re-emits it on `SQLiteStorage.Init()` / `SetHealthNotifier()` while keeping `InspectLossSummary().AttributionDegraded == true` (`TestStorage_LossAccounting_AttributionDegradationSignalAndRestart`).

### 11.3 Queue & Collector Caller-Coverage Matrix (Separated Loss Semantics)

Three strictly distinct loss kinds separate failure stages (`agent/internal/storage/loss_accounting.go`, `interfaces.go`, `collectors/`):
- **`EXTERNAL_QUEUE_DROP`** (`external_queue_dropped_total`): A `*CanonicalEvent` was **already created** in memory and dropped at an internal queue/handoff boundary before reaching SQLite (`eventqueue.Enqueue`, `eventqueue.TryEnqueue`, or collector shutdown discarding a constructed event on stalled `out <- ev`).
- **`COLLECTOR_THROTTLED`** (`collector_throttled_total`): A telemetry sample/snapshot was **never created/collected** because the Resource Governor transitioned an adaptable collector to `StateResourceSaver` or `StateEmergency`.
- **`REJECTED_BEFORE_COMMIT`** (`rejected_before_commit_total`): A constructed event or scan-status reached SQLite `Store`/`StoreScanStatus` and failed closed before commit (`STORAGE_EMERGENCY`).

| Caller / Path | Resource Governor Adaptable? | Drop / Suppression Condition | Lock Safety Verification | Durable Accounting Path & `LossKind` |
| :--- | :--- | :--- | :--- | :--- |
| `EventQueue.Enqueue` (`eventqueue/queue.go`) | N/A | Ring full AND `len(waiters) >= maxWaiters` -> `ErrQueueAtCapacity` | `q.mu.Unlock()` strictly precedes `reportQueueDrop` (`TestEventQueue_ExternalLossSinkNonBlockingAndUnlocked`) | `ExternalLossBridge` -> **`EXTERNAL_QUEUE_DROP`** (`eventqueue_at_capacity`) |
| `EventQueue.TryEnqueue` (`eventqueue/queue.go`) | N/A | Ring full or waiter queued -> returns `(false, nil)` | `q.mu.Unlock()` strictly precedes `reportQueueDrop` | `ExternalLossBridge` -> **`EXTERNAL_QUEUE_DROP`** (`eventqueue_try_enqueue_full`) |
| `EventQueue.In()` (`inPump -> enqueueFromAdapter`) | N/A | Blocks waiting for `admissionAvailable`; returns `ErrQueueClosed` only on `Close()` | Holds `q.mu` only on condition waits | Zero capacity drops (`Drain` flushes buffered items on shutdown) |
| `filesystem.Collector` (`collectors/filesystem/collector.go`) | **Yes** (`AdaptableCollector`) | `StateEmergency` (all events) or `StateResourceSaver` (`Write` only); stalled shutdown discard `<-ctx.Done()` | `lossSinkMu.RLock` released **before** `sink.ReportExternalDrop` | Pre-creation skip -> **`COLLECTOR_THROTTLED`** (`governor_*_throttle`); shutdown `<-ctx.Done()` discard -> **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) |
| `inventory.Collector` (`collectors/inventory/collector.go`) | **Yes** (`AdaptableCollector`) | `StateEmergency` (all snapshots) or `StateResourceSaver` (`skippedCycles%2 == 1`); complete OS failure (`errIfaces != nil && hostname == "unknown"`) skips empty snapshot; shutdown `<-ctx.Done()` | `lossSinkMu.RLock` released **before** `sink.ReportExternalDrop` | Pre-creation skip -> **`COLLECTOR_THROTTLED`** (`governor_*_throttle`); shutdown `<-ctx.Done()` -> **`EXTERNAL_QUEUE_DROP`** |
| `process.ProcessCollector` (`collectors/process/`) | **No** (Safety-critical) | NEVER throttled by governor. Unobservable PIDs (`StartTime.IsZero()`) skipped; emits via blocking `EventQueue.In()` until `ctx.Done()` | No external lock around `out <- ev` | Unthrottled |
| `network.Collector` (`collectors/network/collector.go`) | **No** (Safety-critical) | NEVER throttled by governor. OS error returns early (never spoofs empty snapshot); blocks on `out <- ev` until `ctx.Done()` | Lock-free emission | Unthrottled |
| `passivenetwork.Collector` (`collectors/passivenetwork/`) | **No** (Safety-critical) | NEVER throttled by governor (`DropPolicyDropOldest`/`dropCount` defined on struct, currently unimplemented / `dropCount` never incremented); blocks on `rawCh`/`out <- ev` | Lock-free emission | Unthrottled |
| `usb.Collector` (`collectors/usb/collector.go`) | **No** (Safety-critical) | NEVER throttled by governor; blocks on `out <- ev` until `ctx.Done()` | Lock-free emission | Unthrottled |
| `governor.AdaptationManager` (`governor/adaptation.go`) | Orchestrator (`StorageBudgetBytes: 0`) | Broadcasts `StateNormal` / `StateResourceSaver` / `StateEmergency` strictly to registered non-critical collectors (`filesystem`, `inventory`) | `c.SetResourceState` invoked outside internal state lock (`dispatchMu` serializes order only) | Drives `filesystem`/`inventory` `COLLECTOR_THROTTLED` suppression |
| `ingestion.Engine` (`ingestion/engine.go`) | Downstream durability consumer | `Store()` returns `ErrStoreFailedBeforeCommit` -> SQLite already records `REJECTED_BEFORE_COMMIT` on quota emergency; `ErrStoreUncertain` -> `3x` retry -> `MoveToDLQ` -> `agent_emergency_spill.log` -> `OutcomeDropped` / `OnFatal` | Never holds storage/queue lock on callbacks | `REJECTED_BEFORE_COMMIT` inside SQLite or `agent_emergency_spill.log` / `OutcomeDropped` |

**Sidecar & `SIGKILL` Durability Honesty**: When SQLite is unavailable during `ExternalLossBridge.Flush()`, deltas stay in the bounded `64`-bucket memory map and write atomically to `<dbPath>.queue_loss_unrecorded.json` (reconciled automatically on `SQLiteStorage.Init()`). Complete durability **cannot be claimed** if both SQLite and filesystem sidecar writes fail simultaneously or if an abrupt `SIGKILL` kills the agent during the sub-second async window while SQLite is down before the sidecar rename completes.

### 11.4 `finding_evidence_refs` Compaction & Finding-ID Honesty
- **256-Row Terminal Cap (`maxEvidenceLossRefRows = 256`) & Eviction Data**: Never deletes `'ACTIVE'` refs (nor `'FORWARDED_ACKED'`, `'SOURCE_NOT_IN_EVENTS'`, `'SOURCE_TENANT_MISMATCH'`). When terminal refs (`ACKED_AFTER_EVIDENCE_LOSS`, `SOURCE_IN_DLQ`, `FINDING_IN_DLQ`, `FINDING_PRUNED`, `PRUNED_UNEXPORTED`) exceed `256`, `compactEvidenceRefsTx` deletes oldest resolved terminal rows in that priority order (~80–90 KiB table footprint vs 50 MiB quota) and increments `agent_state.compacted_evidence_refs_total` alongside `evidence_refs_saturated = 1`.
- **Exact Counts, Tenant Isolation & Truncation/Restart Visibility**:
  - `evidence_loss_total` and `compacted_evidence_refs_total` track exact loss and compaction counts inside serializable SQLite transactions.
  - All `indexFindingEvidenceTx`, `moveRawToDLQLocked`, `RemoveEvent`, and `InspectFindingEvidenceForTenant` queries filter strictly by `tenant_id`, explicitly rejecting cross-tenant refs into `SOURCE_TENANT_MISMATCH`.
  - Loss-ledger rows preserve up to `16` `related_finding_ids` and set `finding_ids_truncated = 1` whenever truncated; compacting terminal rows past `256` sets durable `evidence_refs_saturated = 1` and emits visible `SignalTypeStorageEvidenceRefsSat` (`EVIDENCE_REFS_SATURATED`) both live and on restart (`SQLiteStorage.Init()` -> `SetHealthNotifier()`), remaining discoverable via `InspectLossSummary()`. Notice `256` itself requires formal owner confirmation in Section 11.7.

### 11.5 Idle Health-Notification Retry Guarantee (No Background Scheduler)
Tested explicitly in `TestStorage_HealthSignals_IdleAfterEmergencyFailureDoesNotSelfRetry`:
1. If `healthCh` is full when storage enters `EMERGENCY`, `Manager.Notify` returns `ErrHealthChannelFull`, increments failure counters, suppresses duplicate error logs per signal/error tuple, and `storageHealthTracker` keeps `pendingTransition` (`EMERGENCY`) in its `O(1)` slot.
2. **When completely idle (consumer later drains `healthCh`, NO further storage operations, NO explicit `FlushHealthSignals()`, NO restart)**:
   - Because there is **no unapproved background timer/scheduler**, the pending `EMERGENCY` notification **does NOT fire spontaneously while idle**.
   - **Durable Visibility**: `agent_state.storage_pressure_state = 'EMERGENCY'` remains durably persisted on disk and visible via SQL / `HealthState()`, with `HealthDeliveryFailures() > 0` and an initial `ERROR` log entry.
3. **Exact Delivery Triggers**: Pending notifications deliver on the **next** occurrence of any of: (a) explicit `FlushHealthSignals()`, (b) subsequent `Store`, `StoreScanStatus`, `CheckPressureRecovery`, `MoveToDLQ`, `RemoveEvent`, or `RecordExternalLossBatch`, or (c) **process restart** (`SQLiteStorage.Init()` emits startup `PRUNING` / `EMERGENCY` signals cleanly once `Notifier` attaches). Recovery `< 0.9 * quotaBytes` emits `RECOVERED` and permits subsequent `EMERGENCY` alerts to fire cleanly.

### 11.6 Sustained `CRITICAL` Scan-Status Saturation Measurement
Measured in `TestDetection_CriticalScanStatus_SustainedEmergencyMeasurement` (with `256 KiB` = `262,144 B` quota, zero events in `events` table, 140 alternating `COMPLETE_WITH_FINDINGS` / `FAILED` ~4 KiB status writes + post-emergency `PARTIAL_SCAN_RULE_TIMEOUT` & `COMPLETE_NO_FINDINGS` attempts):
- **`COMPLETE_WITH_FINDINGS` & `FAILED` (`CRITICAL`)**: **All `140` records persisted**; physical storage grew past the `262,144 B` quota to **`agent.db = 770,048 B`**, **`-wal = 20,632 B`**, **`-shm = 32,768 B`** (`total = 823,448 B`), entering `EMERGENCY` after write 25 and counting **`critical_emergency_writes_total = 115`**.
- **`PARTIAL_SCAN_RULE_TIMEOUT` (`WARNING`) & `COMPLETE_NO_FINDINGS` (`INFO`)**: Rejected closed before commit with `ErrStoreFailedBeforeCommit`, recorded `rejected_before_commit_total = 2` (`rejected_statuses = 2`), and returned `ErrScanStatusNotFound` on lookup.
- **No Unapproved Hard Cap**: Status-only `CRITICAL` writes can continue indefinitely without corresponding `events` rows (emitting visible `EMERGENCY` + incrementing `critical_emergency_writes_total`), pending owner approval of Option C (`MaxProtectedStatusBytes`).

### 11.7 Owner Decision Register (`test1.6.7`)

| Item / Parameter | Classification | Purpose | Measured / Estimated Storage Cost | Saturation Behavior | Evidence Lost vs Retained | Owner Approval Needed? |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`256` Rejected-Event Dedup Entries** (`maxRecentRejectedDedup`) | New provisional engineering cap (`telemetry_rejected_events`) | Restart-safe bounded dedup of `STORAGE_EMERGENCY` pre-commit rejections | ~`40–64 KiB` SQLite (`<= 256` rows) | Evicts oldest `dedup_seq` FIFO; increments `rejected_dedup_evicted_total` | **Retained**: `rejected_before_commit_total`, ranges & newest 256 IDs. **Lost**: per-event IDs older than 256 (post-eviction replay increments again) | **YES** (confirm 256 window vs desired retry dedup horizon) |
| **`256` Loss-Range Records** (`maxLossRangeRows`) | New provisional engineering cap (`telemetry_loss_ranges`) | Coalesced contiguous per-stream loss ranges with exact `[seq_start, seq_end]` | ~`64–96 KiB` SQLite (`<= 256` rows) | Merges same-stream pairs, else promotes oldest row to `telemetry_loss_attribution_rollups`; sets `loss_ledger_saturated = 1` | **Retained**: tenant, source, kind, severity, totals, bounds. **Lost**: fine sub-range splits (`seq` holes merged within stream) | **YES** (confirm 256 row bound) |
| **`256` Attribution-Rollup Records** (`maxAttributionRollupRows`) | New provisional engineering cap (`telemetry_loss_attribution_rollups`) | Preserves per-(tenant, source, kind, severity) totals across stream bursts | ~`64–96 KiB` SQLite (`<= 256` rows) | Folds oldest stream into `telemetry_loss_unattributed_overflow` (bounded by `|devices|*|kinds|*|sev|`), sets `attribution_degraded = 1`, emits `ATTRIBUTION_DEGRADED` signal | **Retained**: exact `event_count`, bounded `related_finding_ids`. **Lost** on overflow: tenant, source, `seq` range (`seq_range_lost = 1`) | **YES** (confirm 256 stream cap) |
| **`64` External-Loss Buckets** (`maxExternalLossBuckets`) | New provisional in-memory bound (`ExternalLossBridge`) | Lock-free `O(1)` queue/collector drop coalescing + `.queue_loss_unrecorded.json` sidecar | <`8 KiB` RAM; <`12 KiB` sidecar JSON | Coalesces further keys into `<QUEUE_BUCKET_OVERFLOW>` bucket (`MIXED` severity) | **Retained**: exact total drop count (`external_queue_dropped_total` / `collector_throttled_total`). **Lost**: per-source attribution inside overflow bucket (>64 distinct tuple keys) or if `SIGKILL` beats sidecar write during DB outage | **YES** (confirm 64 in-memory bucket bound) |
| **`256` Terminal Evidence-Ref Records** (`maxEvidenceLossRefRows`) | New provisional engineering cap (`finding_evidence_refs`) | Preserves audit trail linking findings to pruned/DLQ'd source telemetry | ~`80–90 KiB` SQLite (only terminal rows capped; `ACTIVE` uncapped) | Deletes oldest terminal rows (`ACKED_AFTER_EVIDENCE_LOSS` -> `SOURCE_IN_DLQ` -> `FINDING_IN_DLQ` -> `FINDING_PRUNED` -> `PRUNED_UNEXPORTED`), sets `evidence_refs_saturated = 1`, emits `EVIDENCE_REFS_SATURATED` | **Retained**: `ACTIVE` refs cleanly untouched + `compacted_evidence_refs_total`. **Lost**: individual `(finding_event_id, source_event_id)` rows beyond newest 256 terminal refs | **YES** (confirm 256 terminal ref cap vs higher audit horizon) |
| **`16` Related Finding IDs** (`maxRelatedFindingIDs`) | New provisional per-row cap | Attaches affected finding UUIDs to `telemetry_loss_*` ledger rows | ~`600 B` JSON array per row max | Drops additional distinct finding UUIDs after 16; sets `finding_ids_truncated = 1` explicitly | **Retained**: first 16 finding UUIDs + truncation flag. **Lost**: remaining affected finding IDs past 16 per ledger row | **YES** (confirm 16 IDs per ledger row) |
| **Existing `50 MiB` Database Quota** (`storageQuotaBytes`) | Existing endpoint constant (`agent/cmd/endpoint/main.go`) | Soft SQLite `db + wal + shm` target triggering compaction + FIFO pruning | Measured ~`47,500` mixed events (`39.6 min` @ 20 eps before first prune) | Auto-compacts (`TRUNCATE` + `incremental_vacuum`), prunes `DEBUG -> INFO -> WARNING` `PENDING` rows, else `EMERGENCY` | **Retained**: `CRITICAL`/`FATAL` events & findings, protected statuses. **Pruned**: `DEBUG`/`INFO`/`WARNING` `PENDING` telemetry (`dropped_*`) | Already set in `main.go`; **YES** only if changing for Option C/hardware budget |
| **Existing `50 MiB` Artifact Limit** (`MaxArtifactSizeBytes`) | Existing Phase 4 constant (`artifact_cache.go`) | Upper single-artifact size bound read by `GetArtifactBytes` | Measured `138.19 MiB` RSS peak @ 50 MiB with 64 YARA-X rules (exceeds 100 MB target above ~8 MiB) | Files `> 50 MiB` skipped cleanly by YARA-X artifact read | Full scan skipped on `> 50 MiB` files (logged cleanly) | Preserved (`50 MiB`); **YES** to lower (e.g. `16–25 MiB`) & adopt `AcquireArtifactBytes` |
| **Existing `50 MiB` Storage Behavior + `0` `StorageBudgetBytes`** | Existing runtime invariant (`main.go:190`) | Blocks autonomous Governor storage transitions while SQLite quota runs | `agent.db`: unbounded for `CRITICAL` (`823,448 B` @ 140 statuses over 256 KiB test quota); raw events alone `47.14 MB/hr` offline | Governor storage eval blocked (`ErrMissingStorageBudget`); SQLite protects `CRITICAL` rows indefinitely past 50 MiB + emits `EMERGENCY` | **Retained**: all `CRITICAL` telemetry & statuses (`critical_emergency_writes_total`). **Rejected**: prunable new telemetry/statuses on `EMERGENCY` | **YES** (Option C retention, compressed batching, & post-hardware non-zero `StorageBudgetBytes`) |

---

## 12. Protected Evidence Capacity, Overflow Bounds & Formal Owner Decision Register (`test1.6.8`)

### 12.1 Protected `CRITICAL` Scan-Status Capacity Measurements & Alternatives

#### 12.1.1 Controlled Status-Only Measurements (`TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix` & `SustainedEmergencyMeasurement`)
*(All runs executed on isolated temporary SQLite databases with `auto_vacuum = INCREMENTAL`, WAL mode, `base_db = 106,496 B` / 26 pages, zero `events` rows.)*

| Scenario | Quota | Mix (`Findings / FAILED`, `errLen`) | Pre-Ckpt (`db` / `wal` / `shm` / `total`) | Post-`TRUNCATE` `db` (`pages`, `free=0`) | Net Delta (`db - base_db`) | Net B/Row | State & `critical_emergency_writes_total` |
| :--- | :---: | :--- | :--- | :---: | :---: | :---: | :--- |
| `n140_50_50_q256k_128b` | `256 KiB` | `70 / 70`, `128 B` | `155,648` / `74,192` / `32,768` / `262,608 B` | `155,648 B` (`38` pg) | `49,152 B` | `351.09 B` | `NORMAL`, `0` |
| `n140_50_50_q256k_4kb` | `256 KiB` | `70 / 70`, `4 KiB` | `770,048` / `20,632` / `32,768` / `823,448 B` | — | — | ~`5,882 B` | **`EMERGENCY`** @ row 25, **`115`** |
| `n1000_all_findings_q50m` | `50 MiB` | `1,000 / 0`, `0 B` | `331,776` / `4,128,272` / `32,768` / `4,492,816 B` | `372,736 B` (`91` pg) | `266,240 B` | **`266.24 B`** | `NORMAL`, `0` |
| `n1000_50_50_q50m_128b` | `50 MiB` | `500 / 500`, `128 B` | `376,832` / `4,128,272` / `32,768` / `4,537,872 B` | `434,176 B` (`106` pg) | `327,680 B` | **`327.68 B`** | `NORMAL`, `0` |
| `n1000_all_failed_q50m_128b` | `50 MiB` | `0 / 1,000`, `128 B` | `417,792` / `4,120,032` / `32,768` / `4,570,592 B` | `491,520 B` (`120` pg) | `385,024 B` | **`385.02 B`** | `NORMAL`, `0` |
| `n1000_50_50_q256k_128b` | `256 KiB` | `500 / 500`, `128 B` | `434,176` / `16,512` / `32,768` / `483,456 B` | `434,176 B` (`106` pg) | `327,680 B` | **`327.68 B`** | **`EMERGENCY`**, **`638`** |
| `n5000_50_50_q256k_128b` | `256 KiB` | `2,500 / 2,500`, `128 B` | `1,744,896` / `16,512` / `32,768` / `1,794,176 B` | `1,744,896 B` (`426` pg) | `1,638,400 B` | **`327.68 B`** | **`EMERGENCY`**, **`4,638`** |

- **Restart & Idempotency**: Reopening an `EMERGENCY`-saturated DB re-emits startup `EMERGENCY` upon `SetHealthNotifier`, skips incrementing `critical_emergency_writes_total` on idempotent retry of existing `source_event_id`, and persists new `CRITICAL` statuses linearly (`+10` writes -> `+10` `critical_emergency_writes_total`).
- **Realistic Rate Projections**:
  - Steady OT protected rate (`20 eps * 4%` = `0.8 protected/sec` = `2,880/hr`, 50/50 mix @ `327.68 B/row`): **`~0.94 MB/hr`** net DB (**`~22.65 MB/day`**, reaching `50 MiB` in **~55.5 hours** solely from protected statuses).
  - Unforwarded backlog `FAILED` burst (`20/sec` = `72,000/hr` w/ `128 B` error): **`~27.72 MB/hr`** net (`~316 MB/hr` with `4 KiB` stack errors).

#### 12.1.2 Policy Alternatives for Protected Scan-Status Capacity (Comparison Only — None Implemented)

| Option | Description | Individual Failed Scans Queryable? | Forensic Evidence Reconstruction | Offline Device Behavior | External Storage Unavailable Behavior | Telemetry Loss Possibility | Behavior When DB Quota Already Exhausted |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **A. Protected Sub-Quota + Reject at Saturation** | Reserve bounded sub-quota (`MaxProtectedStatusBytes`) and fail closed with `ErrStoreFailedBeforeCommit` + loss ledger entry on saturation | Yes up to cap; newest post-cap `FAILED` scans return `ErrScanStatusNotFound` | Partial: post-cap failures count in loss ledger only (unless fallback spill logs) | Bounded disk guarantees; stops accepting status detail once offline protected ring fills | N/A (local SQLite only) | **Possible**: individual per-scan failure error strings after sub-quota saturation are lost | Refuses new status writes immediately cleanly preserving headroom for non-status telemetry |
| **B. Compact Old Protected Statuses Into Rollups + Counters** | Aggregate oldest ACKed/aged `FAILED`/`PARTIAL` rows into per-bucket error-code rollups + `overflow_failed_count`, keeping newest failures detail-indexed | Only recent N individual rows remain queryable; older failures aggregated | Aggregate failure counts & rule IDs preserved; verbose per-event error stack truncated past window | Keeps running boundedly on long WAN outages without blowing 50 MiB flash | N/A (local SQLite only) | **Bounded metadata compaction** (aggregate counts & findings in `events` preserved, old verbose stacks compacted) | Reclaims protected pages via transactional watermarked compaction so new critical statuses keep landing |
| **C. External Durable Evidence Spool + ACK Recovery** | Write excess protected statuses to an append-only compressed file spool / removable volume when SQLite protected sub-quota fills | Requires scanning spool files or re-hydrating index on recovery | Full per-scan `Errors` preserved as long as external spool disk holds | Doubles effective retention on compressed chunked spool; fails back cleanly if same flash fills | Spool failure forces fallback to SQLite emergency reject or in-memory drop (sidecar/SIGKILL risk) | Possible if external volume fills, unmounts, or fails fsync before ACK | Spools excess statuses off primary SQLite DB while keeping `agent.db` inside WAL/compact bounds |
| **D. Status Separation (`CRITICAL` Finding Summary vs Error-Code Deduplicated `FAILED` Pool)** | Store `COMPLETE_WITH_FINDINGS` linkage via `events` + deduplicated normalized failure signatures `(rule_id, err_hash, bucket)` with sample `source_event_id` + fail counts (paired with ACK reclamation) | Representative scan + exact counts for repeated failures; full queryability for unique errors | Reconstructs rule failures, timing, affected sources, and exact counts at `~5–10x` smaller flash cost | High offline endurance for recurring IO/permission error storms (e.g. missing PLC share) | N/A (local SQLite only) | Drops redundant identical stack strings; rare distinct errors preserved until pool bound | Avoids repetitive 4 KiB error-string amplification (823 KB -> ~40 KB on repeated permission errors) |

### 12.2 `ACTIVE` Finding-Evidence Reference Capacity (`finding_evidence_refs`)

#### 12.2.1 Controlled `ACTIVE` Measurements (`TestStorage_ActiveFindingEvidenceRefs_CapacityScaleAndLifecycle`)
- **Isolated `finding_evidence_refs` Table Storage Cost** (`PRIMARY KEY(finding_event_id, source_event_id)` + `idx_finding_evidence_source`, `base_db = 106,496 B` / 26 pages):
  - **`1,000` `ACTIVE` refs**: Pre-ckpt `db=106,496, wal=296,672, shm=32,768, total=435,936 B`; Post-`TRUNCATE` **`db = 380,928 B` (`delta = 274,432 B`, `274.43 B/row`, `93 pages`, `free = 0`)**.
  - **`10,000` `ACTIVE` refs**: Pre-ckpt `db=106,496, wal=2,797,512, shm=32,768, total=2,936,776 B`; Post-`TRUNCATE` **`db = 2,867,200 B` (`delta = 2,760,704 B`, `276.07 B/row`, `700 pages`, `free = 0`)**.
- **Can `ACTIVE` References Outgrow the Edge Quota?**
  - **Yes**: At `276.07 B/row`, `finding_evidence_refs` alone consumes `~2.76 MB` per 10,000 refs. In full production ingestion (`TestStorage_ActiveFindingEvidenceRefs_CapacityScaleAndLifecycle`), **`300` unresolved `CRITICAL` findings + `300` sources + `300` `ACTIVE` refs** consumed **`758,824 B`** (`> 262,144 B` `256 KiB` quota by `2.89x`) because neither `CRITICAL` findings nor `ACTIVE` refs are ever pruned or compacted. At `0.6 findings/sec` (`2,160/hr`) over a 24h WAN outage, unresolved findings + `ACTIVE` refs accumulate `~103 MB` (`> 50 MiB` quota).
- **Restart, Post-Loss ACK, Multi-Tenant & Multi-Device Behavior**: Across restart (`Close()` -> `Init()`), `300 ACTIVE` refs remained untouched while `280` terminal refs capped at `256`; findings ACKed (`RemoveEvent`) after source pruning/DLQ cleanly transitioned to `ACKED_AFTER_EVIDENCE_LOSS` (below terminal cap); cross-tenant references recorded `SOURCE_TENANT_MISMATCH`.

#### 12.2.2 Policy Alternatives for `ACTIVE` Evidence-Reference Retention (Comparison Only — None Implemented)

| Option | Mechanism | Storage Growth Impact | Offline & Restart Risk | Forensic Completeness | Implementation Complexity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **A. Source-Evidence Protection Until Finding ACK** | Exempt `events` rows referenced by `ACTIVE` `finding_evidence_refs` from `DEBUG`/`INFO`/`WARNING` quota pruning until finding ACKed | **Highest local growth**: protects full source JSON (`~800 B–2 KB`+ each) alongside finding + `276 B` ref; hastens `STORAGE_EMERGENCY` | Can lock `agent.db` in `STORAGE_EMERGENCY` during long WAN outages until operator intervention | **100% raw source event reconstruction** for active findings | Moderate (modify `pruneQuotaBatchDetailedLocked` `NOT IN` filter + cap protected reserve) |
| **B. Bounded Immutable Evidence Snapshot Inside Finding** | Embed compact canonical excerpt (`src`, `dst`, `file_path`, `sha256`, `occurred_at`, `source_seq_no`) directly inside `finding.Metadata` at match time | **Fixed ~`300–500 B` per finding**, ZERO extra SQLite `finding_evidence_refs` index growth and source events remain freely prunable FIFO | Survives restarts & arbitrary quota pruning without accumulating hanging `ACTIVE` refs | Retains key IOC/context fields cleanly even after source pruned; loses arbitrary non-excerpted raw metadata | Low–Moderate (enrich `GenerateFinding`; still bounded by overall `CRITICAL` finding storage) |
| **C. External Evidence Spool + ACK Cleanup** | Offload aged unresolved `ACTIVE` refs + snapshots to compressed external file spool reconciled upon finding HTTP 202 `RemoveEvent` | Keeps hot SQLite B-tree flat regardless of finding backlog | Depends on secondary spool availability / atomic rename durability | Full external audit linkage if spool survives | High (two-phase recovery between SQLite and external files) |
| **D. Compact 1:N Reference Digest / Integer RowID Mapping** | Replace dual 36-char ASCII UUID string PKs + duplicate secondary index (`276 B/row`) with compact 16-byte binary UUIDs / integer `seq_no` range tuples (`~48–64 B/row`, `~4–5x` smaller) + finding-level TTL/saturation rollover | Shrinks `10,000 ACTIVE` refs from `2.76 MB` -> **`~0.5–0.65 MB`** without losing source identity | Lower table footprint; still unbounded if `CRITICAL` findings grow infinitely without ACK/cap | **Exact `(finding_id, source_id)` lossless identity** per row (`4–5x` denser) | Low–Moderate (schema compact encoding inside `loss_accounting.go` / `sqlite.go`) |

### 12.3 Loss-Overflow Table Bound (`telemetry_loss_unattributed_overflow`) & Limitation Proof
Audit of SQL schema and call paths ([`sqlite.go`](file:///c:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/sqlite.go#L350-L361), [`loss_accounting.go`](file:///c:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/loss_accounting.go), [`queue_loss_bridge.go`](file:///c:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/queue_loss_bridge.go)):
- **Is `D × K × S` a Schema-Enforced Global Bound?** **NO — IT IS NOT A HARD GLOBAL SCHEMA BOUND.**
  1. **`device_id`**: While `agent_state` restricts `id INTEGER PRIMARY KEY CHECK (id = 1)` to 1 active `device_id`, **`events.device_id`** and **`telemetry_loss_*.device_id`** have **no `FOREIGN KEY` or `CHECK` constraint**, and **`pruneQuotaBatchDetailedLocked` reads `c.deviceID` directly from `events.device_id`**. If historical/migrated DB rows carry other `device_id` strings (`distinct_device_ids_in_events = 2` demonstrated in `TestStorage_ActiveFindingEvidenceRefs_CapacityScaleAndLifecycle`), or device identity re-provisions across reused DB files, `D > 1` occurs.
  2. **`loss_kind` & `severity`**: `telemetry_loss_*` columns are unconstrained `TEXT NOT NULL` without SQL `CHECK (...)`. Although `events.Validate()` restricts severities to 5 constants (`DEBUG`, `INFO`, `WARNING`, `CRITICAL`, `FATAL`), `SQLiteStorage.Store()` does **not** invoke `Validate()`, and `RecordExternalLossBatch()` accepts caller strings verbatim in `rec.LossKind` / `rec.Severity`.
- **Defensible Closed-World vs Unbounded Reality**: Under production callers (`D = 1`, `K = 6` active `LossKind*` + `SATURATED_OVERFLOW = 7`, `S = 6` including `"MIXED"`), the effective runtime count is `<= 42` rows (`25` active production `(kind, severity)` combinations). Globally across arbitrary inputs/migrations, **there is no hard SQL row limit today**.
- **Proposed Hard-Bounded Alternative (Unimplemented Pending Approval)**:
  1. Enforce storage-boundary canonicalization of `loss_kind` (to closed constants, unknown -> `SATURATED_OVERFLOW`) and `severity` (to canonical 5 + `"MIXED"`, unknown -> `"UNKNOWN"`), plus SQL `CHECK` constraints on schema creation.
  2. Cap `telemetry_loss_unattributed_overflow` at `maxOverflowRows` (e.g. `42`): if `COUNT(*) > maxOverflowRows` (from rotated/imported `device_id`s), fold oldest device rows into a single sentinel row `(device_id='__GLOBAL_DEVICE_OVERFLOW__', loss_kind=..., severity=...)` and set `agent_state.attribution_degraded = 1`, preserving exact `SUM(event_count)` conservation cleanly.

### 12.4 Complete Collector & Queue Loss-Coverage Audit

`DropPolicyDropOldest` & `dropCount` on `passivenetwork.Collector` are verified **unimplemented stubs** (`rawCh` uses blocking receive; `dropCount` never increments anywhere in production). `usb_windows.go:236` (`watcherOut <- USBEvent`) blocks inside `wndProc` if the 100-slot `internalOut` channel fills; `usb_linux.go:73` discards raw kernel `USBEvent`s on `<-ctx.Done()` prior to `CanonicalEvent` construction. All six collector pipelines (`filesystem`, `inventory`, `process`, `network`, `passivenetwork`, `usb`) now invoke `ExternalLossSink` (`queueLossBridge`) strictly lock-free when discarding a constructed `*CanonicalEvent` on shutdown `<-ctx.Done()`:

| Component / Path | Event Already Created? | Can Event / Telemetry Be Lost? | Classification & Mechanism | Durable Accounting Recorded? |
| :--- | :---: | :--- | :--- | :--- |
| **`eventqueue.Enqueue` overflow** | **Yes** | **Yes** (`ErrQueueAtCapacity` when ring & `maxWaiters` full) | **`EXTERNAL_QUEUE_DROP`** (`eventqueue_at_capacity`) via `ExternalLossBridge` outside `q.mu` | **Durable**: SQLite `external_queue_dropped_total` + `telemetry_loss_ranges` (or `.queue_loss_unrecorded.json` sidecar; loses only on dual DB+sidecar failure/`SIGKILL`) |
| **`eventqueue.TryEnqueue` full** | **Yes** | **Yes** (returns `(false, nil)` when ring full or waiters exist) | **`EXTERNAL_QUEUE_DROP`** (`eventqueue_try_enqueue_full`) via `ExternalLossBridge` outside `q.mu` | **Durable** (same as above) |
| **`filesystem.Collector` governor throttle** | **No** (skipped before `uuid.New()`) | **Yes** (`StateEmergency` all / `StateResourceSaver` `Write`) | **`COLLECTOR_THROTTLED`** via `ExternalLossBridge` outside locks + `droppedEvents` | **Durable**: `collector_throttled_total` + `telemetry_loss_ranges` (sidecar/SIGKILL caveat) |
| **`filesystem.Collector` shutdown `<-ctx.Done()`** | **Yes** | **Yes** (if `out <- ev` stalls during shutdown) | **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | **Durable**: `PreStorageCloseFlush` -> `CloseAndFlush` before DB close (`endpoint/main.go`) |
| **`inventory.Collector` governor throttle** | **No** (skipped before snapshot) | **Yes** (`StateEmergency` all / `StateResourceSaver` 50%) | **`COLLECTOR_THROTTLED`** via `ExternalLossBridge` + `skippedCycles` | **Durable** (`collector_throttled_total` + `telemetry_loss_ranges`) |
| **`inventory.Collector` OS failure / shutdown** | OS err: **No**; Shutdown: **Yes** | Yes (complete OS error skips empty snapshot; `<-ctx.Done()` discards constructed ev) | OS err: log (`stderr`); Shutdown: **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | OS err: **Not durable** (error log only); Shutdown: **Durable** (`ExternalLossBridge`) |
| **`process.ProcessCollector` / `LifecycleEngine` shutdown & unobservable PID** | `StartTime.IsZero()`: **No**; Shutdown `<-ctx.Done()`: **Yes** | Unobservable `StartTime` skipped intentionally (PID-reuse safety); shutdown `<-ctx.Done()` discards constructed ev | `StartTime.IsZero()`: intentional safety skip; Shutdown: **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | `StartTime.IsZero()`: none; Shutdown: **Durable** (wired via `SetExternalLossSink` in `main.go`) |
| **`network.Collector` OS failure / shutdown** | OS err: **No**; Shutdown: **Yes** | OS `getConnections()` err returns cleanly; `<-ctx.Done()` discards constructed ev | OS err: early return; Shutdown: **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | OS err: none; Shutdown: **Durable** (wired via `SetExternalLossSink` in `main.go`) |
| **`usb.Collector` kernel boundary & shutdown** | Linux `usb_linux.go` `<-ctx.Done()`: **No** (`USBEvent`); `emitEvent` `<-ctx.Done()`: **Yes** | Linux kernel read `ctx.Done()` drops unconstructed `USBEvent`; `emitEvent` `<-ctx.Done()` discards constructed `CanonicalEvent` | Raw `USBEvent`: shutdown abort; Constructed ev: **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | Raw `USBEvent`: **Not durable** (pre-construction); Constructed ev: **Durable** (`SetExternalLossSink` in `main.go`) |
| **`passivenetwork.Collector` raw/shutdown** | `rawCh` stub: **No**; `processRaw` `<-ctx.Done()`: **Yes** | `DropPolicyDropOldest` unused (blocks on `rawCh`); `<-ctx.Done()` discards constructed ev (`endpoint/main.go` does not currently instantiate `passivenetwork`) | Shutdown: **`EXTERNAL_QUEUE_DROP`** (`collector_shutdown_channel_discard`) | Tested & durable via `SetExternalLossSink` when wired into pipeline |
| **OS kernel watcher ring (`inotify`/`ReadDirectoryChangesW`/netlink)** | **No** (kernel queue boundary) | **Yes** under extreme OS event bursts before collector read | OS kernel overflow prior to admission (`DELIVERY_GUARANTEES.md` Boundary 1) | **Not durable** (pre-admission boundary outside Go memory) |
| **`ingestion.Engine` (`Store` / `MoveToDLQ` / Spill)** | **Yes** | **Yes** on quota `STORAGE_EMERGENCY` or triple fault (`Store` + `MoveToDLQ` + spill failure) | **`REJECTED_BEFORE_COMMIT`** in SQLite on emergency; `dead_letter_queue` / `agent_emergency_spill.log` / `OutcomeDropped` on fault | Quota emergency: **Durable** in SQLite (`<= 256` recent IDs + exact counts); Total disk failure: **Not durable** |

### 12.5 Offline-First Assessment of Idle Health Notification Retry
Demonstrated in `TestStorage_HealthSignals_FullOfflineIdleAndRestartReconnectLifecycle`:
- **Behavior**: No background retry timer exists (respecting low-spec CPU/Architecture Rule #14). If `healthCh` is full when `EMERGENCY` hits, the notification failure is counted (`HealthDeliveryFailures() > 0`), duplicate failure logs are suppressed cleanly, `agent_state.storage_pressure_state = 'EMERGENCY'` commits durably on disk, and the pending `Signal` stays in memory (`pendingTransition`). If `healthCh` later drains while the agent stays **running and completely idle**, **no alert emits spontaneously** until either (1) `FlushHealthSignals()`, (2) a subsequent storage operation (`Store`, `StoreScanStatus`, `CheckPressureRecovery`, `MoveToDLQ`, `RemoveEvent`, `RecordExternalLossBatch`), or (3) **process restart + `health.Manager` reconnect** (`Init()` + `SetHealthNotifier()`).
- **Offline-First Architecture Acceptability**: Under **ADR-0001** (SQLite is authoritative state; health signals notify operators/pipelines without blocking telemetry ingestion), **this is acceptable as an intentional non-blocking bounded baseline**, **subject to one explicit limitation**: during a prolonged zero-write idle period after a transient channel-full blip, in-memory operators reading only `healthCh` experience alert latency until the next write, explicit flush, or restart, whereas SQLite durable state and counters remain immediately accurate. Real-time idle alerting (if desired later) belongs under an explicit owner-approved trigger (e.g., wiring `db.FlushHealthSignals()` inside the existing 60s `health.Manager` heartbeat cycle, without adding a new scheduler).

### 12.6 Formal Owner Decision Register (`test1.6.8`)

| Item | Purpose | Implemented? | Measured Cost (Storage / RAM) | Behavior on Saturation | Evidence Retained | Info / Attribution Lost | Owner Approval Required? |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Protected-status capacity (`detection_scan_status`)** | Protect `COMPLETE_WITH_FINDINGS` & `FAILED` audit rows above quota | **Unbounded pass-through implemented** (Option B/C **NOT** implemented) | **`266.24 B`** (`100%` findings), **`327.68 B`** (`50/50` w/ 128 B err), **`385.02 B`** (`100% FAILED` w/ 128 B err); `1,000` mix = `466,944 B` post-ckpt; `5,000` mix = `1,744,896 B` DB; `4 KiB` stack storm (`140` rows) = `823,448 B` | Continues persisting `CRITICAL` statuses past quota indefinitely, emits `EMERGENCY`, increments `critical_emergency_writes_total`, rejects `PARTIAL`/`COMPLETE_NO_FINDINGS` | All `CRITICAL` scan rows (`status`, `errors`, `findings_count`) + `critical_emergency_writes_total` | None until flash exhaustion (at which point SQLite/OS disk writes fail!) | **YES** (choose Alternative A/B/C/D & `MaxProtectedStatusBytes`) |
| **`ACTIVE` evidence-ref retention (`finding_evidence_refs`)** | Keep finding-to-source audit refs alive until finding resolves | **Uncapped `ACTIVE` implemented** (exempt from `256` terminal cap) | **`274.43 B/row`** (`1,000` rows -> `274,432 B` net DB); **`276.07 B/row`** (`10,000` rows -> `2,760,704 B` net DB); `300` full findings+sources+`ACTIVE` refs = `758,824 B` | Never compacts/deletes `ACTIVE` rows (`300 ACTIVE` survived `256` terminal compaction & restart) | Full `(finding_event_id, source_event_id, tenant_id)` link while `ACTIVE` | Source `INFO`/`WARNING` telemetry itself may still prune unless Option A/B selected | **YES** (approve Option A/B/C/D & unforwarded finding cap) |
| **`256` rejected-event dedup entries** | Restart-safe bounded dedup of `STORAGE_EMERGENCY` rejections | **Implemented** (`maxRecentRejectedDedup = 256`) | ~`40–64 KiB` SQLite (`<= 256` rows) | FIFO evicts oldest `dedup_seq` row; increments `rejected_dedup_evicted_total` | Exact `rejected_before_commit_total`, ranges & newest 256 IDs | Per-event IDs older than 256 (replay recounts +1 safely) | **YES** (confirm 256 dedup window) |
| **`256` loss-range entries** | Contiguous per-stream loss ranges with `[seq_start, seq_end]` | **Implemented** (`maxLossRangeRows = 256`) | ~`64–96 KiB` SQLite (`<= 256` rows) | Merges same-stream pair, else promotes oldest row to attribution rollups (`loss_ledger_saturated = 1`) | Tenant, source, kind, severity, totals, bounds | Fine intra-stream sequence gaps within merged pairs | **YES** (confirm 256 range row cap) |
| **`256` attribution rollups** | Per-(device, tenant, source, kind, severity) stream rollups | **Implemented** (`maxAttributionRollupRows = 256`) | ~`64–96 KiB` SQLite (`<= 256` rows) | Folds oldest stream into `telemetry_loss_unattributed_overflow`, sets `attribution_degraded = 1`, emits `ATTRIBUTION_DEGRADED` | Exact `event_count`, bounded findings (`<= 16`), stream `folded` count | Tenant, source, `seq` range (`seq_range_lost = 1`) upon overflow | **YES** (confirm 256 stream cap) |
| **`64` external-loss buckets** | Non-blocking lock-free `O(1)` drop bridge + JSON sidecar | **Implemented** (`maxExternalLossBuckets = 64`) | <`8 KiB` RAM; <`12 KiB` sidecar | Excess keys fold into `<QUEUE_BUCKET_OVERFLOW>` (`MIXED`) | Exact `external_queue_dropped_total` & `collector_throttled_total` | Distinct source tuples >64, or in-flight RAM deltas on dual DB+sidecar fail / `SIGKILL` | **YES** (confirm 64 bucket cap) |
| **`256` terminal evidence refs** | Cap terminal audit rows (`PRUNED_*`, `DLQ`, `ACKED_AFTER_EVIDENCE_LOSS`) | **Implemented** (`maxEvidenceLossRefRows = 256`) | ~`80–90 KiB` SQLite (`256` terminal rows) | Deletes oldest resolved terminal rows in priority order, sets `evidence_refs_saturated = 1`, emits `EVIDENCE_REFS_SATURATED` | `ACTIVE` refs untouched + `compacted_evidence_refs_total` + `evidence_loss_total` | Individual `(finding_event_id, source_event_id)` rows beyond newest 256 terminal refs | **YES** (confirm 256 terminal cap) |
| **`16` related finding IDs** | Cap finding UUID array per `telemetry_loss_*` ledger row | **Implemented** (`maxRelatedFindingIDs = 16`) | ~`600 B` JSON array/row max | Discards finding IDs past 16 and sets `finding_ids_truncated = 1` explicitly | First 16 finding UUIDs + truncation flag | Additional affected finding IDs past 16 | **YES** (confirm 16 ID cap) |
| **`50 MiB` SQLite quota** | Trigger non-destructive compaction & FIFO `DEBUG -> INFO -> WARNING` pruning | **Implemented** (`main.go:34`, `52,428,800 B`) | `~47,500` mixed events (`39.6 min` @ 20 eps) before first prune | Compacts (`incremental_vacuum` + `TRUNCATE`), prunes prunable `PENDING` rows, else `EMERGENCY` | `CRITICAL`/`FATAL` events & findings, protected statuses | Oldest `DEBUG`/`INFO`/`WARNING` `PENDING` rows (`dropped_*`) | Baseline active; **YES** if tuning with Option C |
| **`50 MiB` artifact limit** | Max single artifact read by `GetArtifactBytes` | **Implemented** (`artifact_cache.go:15`) | Peak **`138.19 MiB`** RSS (`> 100 MB` above ~`8 MiB`) with 64 YARA-X rules | Skips files `> 50 MiB` cleanly with warning | Original event + scan status (`FAILED`/`PARTIAL`) | YARA-X pattern evaluation on artifacts `> 50 MiB` | Preserved; **YES** to lower (e.g. `16–25 MiB`) |
| **Aggregate artifact-memory protection (`AcquireArtifactBytes` + `GOMEMLIMIT`)** | Enforce `<= 100 MB` low-spec RSS ceiling under concurrent scans | **Proposed Only (NOT Implemented)** | Expected **<= 32 MiB** lease pool + consolidated YARA-X (`~21 MiB` idle vs `90.05 MiB`) | Concurrent scan leases wait/reject cleanly within aggregate byte budget | Concurrent telemetry durability unaffected | Scan concurrency wait or deferred large scan above budget | **YES** (approve `AcquireArtifactBytes` & `MaxAggregateArtifactBytes`) |
| **`StorageBudgetBytes = 0`** | Disable autonomous Governor disk pressure transitions pending hardware qual | **Implemented** (`main.go:190`) | Zero overhead (`StorageBlocked = true`) | Governor skips disk state transitions (`ErrMissingStorageBudget`) while SQLite enforces 50 MiB quota locally | Manual observability + SQLite `health.Signal` alerts active | Automated governor throttling specifically from disk-usage signal | **YES** (keep `0` until low-spec physical Linux qualification passes) |

---

## 13. Finalized Policy Designs & Evidence Correction (`test1.6.8` Addendum)

*(Note: Zero unapproved schema/cap/retention/memory changes implemented; all proposals below await explicit owner approval.)*

### 13.1 Corrected Native YARA-X Integration Verification (`^(TestWorkload_YaraX|TestYaraX_)`)
- An earlier run passed a shell-escaped pipe (`\` before `|`), causing Go's RE2 engine to match `[no tests to run]`.
- Re-running the exact unescaped commands:
  - `go test -count=1 -tags=yara_x ./agent/internal/integration -run '^(TestWorkload_YaraX|TestYaraX_)'` (`ok redcyberfox/agent/internal/integration 3.315s`, **exit code `0`**)
  - `go test -v -count=1 -tags=yara_x ./agent/internal/integration -run '^(TestWorkload_YaraX|TestYaraX_)'` (`ok redcyberfox/agent/internal/integration 3.099s`, **exit code `0`**)
  executed all 4 integration tests cleanly:
  1. `TestWorkload_YaraX_ComponentIntegration_PositiveVersusHarmlessDetection` (`0.42s`)
  2. `TestWorkload_YaraX_ComponentEvidenceExport` / `StageAndExportInSubtest` (`0.02s` / `0.00s`)
  3. `TestYaraX_QualificationEvidenceRefusesDirtyOverride_RetainsDiagnostics` (`0.18s`)
  4. `TestWorkload_YaraX_DiagnosticFinalizationFailure_PreservesBothCauses` (`0.36s`)

### 13.2 Finalized Design: Hard SQL-Enforced Loss-Ledger Overflow Bound
*(Unimplemented pending owner approval.)*

1. **Canonical Normalization at Storage Boundary (`loss_accounting.go`)**:
   - `canonicalLossKind(raw string)`: accepts `{QUOTA_PRUNED, QUOTA_PRUNED_EVIDENCE, QUOTA_PRUNED_FINDING, REJECTED_BEFORE_COMMIT, EXTERNAL_QUEUE_DROP, COLLECTOR_THROTTLED, SATURATED_OVERFLOW}`; any other value collapses to `SATURATED_OVERFLOW`.
   - `canonicalLossSeverity(raw string)`: accepts `{DEBUG, INFO, WARNING, CRITICAL, FATAL, MIXED, UNKNOWN}`; any other value collapses to `UNKNOWN`.
   - `canonicalOverflowDeviceID(activeDeviceID, rawDeviceID string)`: rows whose `rawDeviceID == activeDeviceID` retain active identity; any historical/cloned `device_id != activeDeviceID` (or any overflow when distinct device rows saturate) folds into sentinel `device_id = '__GLOBAL_DEVICE_OVERFLOW__'` and sets `agent_state.device_attribution_lost = 1`.
2. **SQL `CHECK` Constraints & Single Global Overflow Representation**:
   ```sql
   CREATE TABLE telemetry_loss_unattributed_overflow (
       device_id TEXT NOT NULL CHECK (device_id != ''),
       loss_kind TEXT NOT NULL CHECK (loss_kind IN (
           'QUOTA_PRUNED','QUOTA_PRUNED_EVIDENCE','QUOTA_PRUNED_FINDING',
           'REJECTED_BEFORE_COMMIT','EXTERNAL_QUEUE_DROP','COLLECTOR_THROTTLED','SATURATED_OVERFLOW'
       )),
       severity TEXT NOT NULL CHECK (severity IN (
           'DEBUG','INFO','WARNING','CRITICAL','FATAL','MIXED','UNKNOWN'
       )),
       event_count INTEGER NOT NULL CHECK (event_count >= 0),
       distinct_streams_folded INTEGER NOT NULL CHECK (distinct_streams_folded >= 1),
       related_finding_ids TEXT NOT NULL DEFAULT '[]',
       finding_ids_truncated INTEGER NOT NULL DEFAULT 0 CHECK (finding_ids_truncated IN (0, 1)),
       first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
       last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
       PRIMARY KEY (device_id, loss_kind, severity)
   );
   ```
   Pairing `canonicalLossKind`, `canonicalLossSeverity`, and global `device_id` collapsing onto `'__GLOBAL_DEVICE_OVERFLOW__'` caps total table cardinality unconditionally at **`<= 2 * 7 * 7 = 98` rows** (or **`<= 49` rows** if using strictly one sentinel `device_id = '__GLOBAL__'` for all overflow rows regardless of origin). Matching `CHECK (loss_kind IN (...))` and `CHECK (severity IN (...))` constraints apply to `telemetry_loss_ranges` and `telemetry_loss_attribution_rollups`.
3. **Exact Aggregate Counts & Explicit Attribution Degradation**:
   - Every fold updates `event_count += src.event_count`, `distinct_streams_folded += 1`, merges `related_finding_ids` (`<= 16` w/ `finding_ids_truncated` OR-ed), and sets `agent_state.attribution_degraded = 1` (+ `device_attribution_lost = 1` when cross-device consolidation occurs) inside the same serializable `sql.Tx`, preserving `SUM(ranges + rollups + overflow) == DroppedTotal + RejectedBeforeCommitTotal + ExternalQueueDroppedTotal + CollectorThrottledTotal`.
4. **Existing Database Migration Path**:
   - In `Init()`, inspect `sqlite_master` DDL for `CHECK (loss_kind IN` on all three loss tables. If absent on an upgraded legacy DB, execute a transactional table rebuild (`CREATE TABLE ..._v2` with `CHECK` constraints -> `INSERT INTO ..._v2 SELECT canonicalized(device_id, loss_kind, severity), SUM(event_count) ... GROUP BY ...` preserving `related_finding_ids`/`finding_ids_truncated` & setting `attribution_degraded = 1` if any cross-device merge occurred -> `DROP TABLE` -> `ALTER TABLE ..._v2 RENAME TO ...`) inside one `sql.Tx`.

### 13.3 Superseded Draft: Option D + Bounded Recent-Status Window (`Protected-Status Retention`)
*(Unimplemented pending owner approval. Notice: the scalar `protected_compacted_watermark_seq` / `(device_id, tenant_id, status_class)` lookup mechanism originally drafted below was **corrected during validation** — see **Section 14.2** for the authoritative `(device_id, stream_generation_id)` contiguous-prefix watermark, per-sequence disposition ledger `detection_sequence_states`, bounded compaction tombstone index, class-separated rollups, indeterminate lookup contract, and separate durable scan-status ACK model.)*

1. **Proposed Tables (`sqlite.go` / `durable_status.go` — see §14.2 for authoritative watermark/disposition/tombstone tables)**:
   ```sql
   -- Recent protected individual records remain in detection_scan_status (adding device_id TEXT NOT NULL DEFAULT '', stream_generation_id TEXT NOT NULL DEFAULT '', source_seq_no INTEGER DEFAULT 0, status_acked INTEGER NOT NULL DEFAULT 0, status_acked_at DATETIME).
   -- Normalized error-signature deduplication table:
   CREATE TABLE IF NOT EXISTS detection_status_error_rollups (
       signature_hash TEXT PRIMARY KEY, -- SHA-256(device_id + '|' + stream_generation_id + '|' + tenant_id + '|' + scan_status + '|' + normalized_rule_id + '|' + normalized_error_prefix)
       device_id TEXT NOT NULL,
       stream_generation_id TEXT NOT NULL,
       tenant_id TEXT NOT NULL,
       scan_status TEXT NOT NULL CHECK (scan_status IN ('FAILED','PARTIAL_SCAN_BUDGET_EXCEEDED','PARTIAL_SCAN_RULE_TIMEOUT')),
       normalized_rule_id TEXT NOT NULL,
       sample_error TEXT NOT NULL,      -- truncated bounded excerpt
       sample_source_event_id TEXT NOT NULL,
       first_seq_no INTEGER NOT NULL DEFAULT 0,
       last_seq_no INTEGER NOT NULL DEFAULT 0,
       occurrence_count INTEGER NOT NULL DEFAULT 0,
       first_seen DATETIME NOT NULL,
       last_seen DATETIME NOT NULL
   );
   ```
2. **Error-Signature Deduplication & Recent Window Retention**:
   - Normalize volatile tokens inside `Errors` strings (e.g., extract `(ruleID, static error class/prefix)` stripping specific file paths/UUIDs after delimiters) -> SHA-256 `signature_hash`.
   - Maintain the newest owner-approved N/byte window of individual `FAILED` and `PARTIAL_*` rows in `detection_scan_status` verbatim. When compaction triggers on rows older than the recent window (preferring rows with `status_acked = 1` first; never `RemoveEvent()` on the source event), identical errors fold into `detection_status_error_rollups` (`occurrence_count += 1`, bounded `sample_error`), keeping unique/novel failure signatures individually visible and preventing 4 KiB error storms from blowing flash.
3. **Query Behavior (`GetScanStatus` / `GetDurableScanStatus`)**:
   - Follow the exact 4-outcome contract defined in **Section 14.2**: live `detection_scan_status` -> `ErrScanStatusCompacted` (via `detection_status_compacted_refs` or `source_seq_no <= contiguous_compacted_prefix_seq` outside unprocessed gaps) -> `ErrScanStatusMissingOrInterrupted` -> `ErrScanStatusNotFound` (zero compaction) vs `ErrScanStatusUnavailableOrCompacted` (post-compaction when source identity is gone).
4. **Historical Counters, Saturation & Recovery Implications**:
   - Class-separated rollups (`detection_status_rollups` for `COMPLETE_NO_FINDINGS`, `detection_status_finding_rollups` for `COMPLETE_WITH_FINDINGS`, `detection_status_error_rollups` for `FAILED`/`PARTIAL_*`) plus `detection_status_watermarks` maintain exact per-class cumulative counts across arbitrary durations.
   - If `detection_status_error_rollups` itself hits its owner-approved max signature count, overflow folds oldest signatures into `error_rollups_overflow_count` with `protected_status_saturated = 1` and emits a visible `health.Signal`.
   - When WAN connectivity recovers and **dedicated scan-status ACKs** (`status_acked = 1`, separate from source-event `RemoveEvent`) arrive, ACKed protected status rows qualify first for compaction + `PRAGMA incremental_vacuum`, letting physical disk drop `< 0.9 * quotaBytes` and emit `RECOVERED` cleanly.

### 13.4 Finalized Design: Immutable Evidence Snapshots Inside Durable Findings
*(Existing `ACTIVE` references in `finding_evidence_refs` remain untouched until an alternative is proven and approved.)*

Proposed addition to `Engine.createFinding(ev, rule)` ([`engine.go:437`](../../agent/internal/detection/engine.go#L437)): populate bounded `finding.Metadata["evidence_snapshot"]` atomically alongside existing top-level finding fields:

| Reconstruction Dimension | Top-Level / Existing `CanonicalEvent` Field | Proposed `Metadata["evidence_snapshot"]` Bounded Fields | Source |
| :--- | :--- | :--- | :--- |
| **Original source identity** | `Metadata["evidence_event_ids"] = []string{ev.EventID}` | `source_event_id`, `source_seq_no` (`ev.SeqNo`), `source_origin` (`ev.Source`), `source_category` (`ev.Category`), `source_action` (`ev.Action`), `source_severity` (`ev.Severity`) | `ev` prior to `OnCommitted` |
| **Source event timestamp** | `finding.OccurredAt` (`ev.OccurredAt`) | `source_occurred_at` (`RFC3339Nano`), `source_received_at` (`RFC3339Nano`) | `ev.OccurredAt`, `ev.ReceivedAt` |
| **Relevant artifact references** | *(not currently copied onto finding)* | `artifact_path` (`file_path` / `executable_path`), `artifact_size` (`metadata["size"]`), `artifact_sha256` (if available), plus key IOC excerpt (`process_name`, `pid`, `parent_pid`, `user`, bounded `command_line`, `src`, `dst`, `protocol`) | `ev.Metadata`, `ev.Src/Dst/Protocol` |
| **Rule identity** | `finding.RuleID`, `finding.RuleVersion` | Preserved top-level + `confidence`, `attck_enterprise`, `attck_ics`, `rule_severity` | `rule` interface |
| **Finding reason** | `Metadata["reason"]` | Preserved (`rule.Reason()`) + `matched_rules_note` (if applicable) | `rule.Reason()` |
| **Tenant / site / asset attribution** | `finding.TenantID`, `finding.SiteID`, `finding.AssetID`, `finding.SensorID` | Preserved top-level (`device_id` on SQLite row) | Enriched `ev` |

- **Raw Source Data No Longer Available After Source Pruning**: Unexcerpted full raw `CanonicalEvent.Metadata` blobs (e.g., full `inventory.interfaces` or `network.connections` tables), long command lines beyond bounded excerpt length, raw neighboring timeline telemetry in `events`, and the original `events` SQLite row (explicitly tracked as `PRUNED_UNEXPORTED -> ACKED_AFTER_EVIDENCE_LOSS` in `finding_evidence_refs`).

### 13.5 Finalized Implementation Plan: Memory Strategy (`AcquireArtifactBytes`, Conventional YARA-X Preserved)
*(Keeping conventional per-rule `YaraRule` execution, `PerRuleScanTimeout = 2s`, `DefaultMaxCumulativeScanDuration = 2.5s`, and `MaxArtifactSizeBytes = 50 MiB` unchanged until owner approves numeric limits.)*

1. **Byte-Weighted Artifact Leases (`agent/internal/detection/artifact_cache.go`)**:
   - Introduce `type ArtifactLease struct { data []byte; size int64; relOnce sync.Once; releaseFn func() }` with `Data() []byte`, `Size() int64`, and idempotent `Release()`.
   - `AcquireArtifactBytes(ctx context.Context, tenantID, eventID, path string) (*ArtifactLease, error)` returns a pinned lease; `YaraRule.evaluateFile` acquires and defers `lease.Release()`. Keep `GetArtifactBytes` only as a compatibility shim/test wrapper or migrate `yara_rule.go` atomically after approval.
2. **Aggregate Pinned-Buffer Accounting**:
   - Maintain `cachedBytes int64` (resident slices in `entries`) and `pinnedBytes int64` (sum of byte sizes where `pinCount > 0`, including uncached temporary slices currently scanned) protected by `globalArtifactCache.mu` + broadcast wakeup channel `releaseCh`.
3. **Byte-Weighted LRU Cache Eviction**:
   - Replace count-only `len(entries) > 32` eviction with `evictUnpinnedLRULocked(neededBytes)`: when `cachedBytes + neededBytes > approvedAggregateCacheBytes`, evict oldest unpinned entries (`pinCount == 0`) first.
   - `ClearArtifactCache(tenantID, eventID)` removes the map entry on `Engine.Evaluate` return (`cachedBytes -= entry.size`) while **never decrementing `pinnedBytes`** until active readers finish `lease.Release()`.
4. **Concurrent-Scan Admission**:
   - Cache hits for `(tenantID, eventID, path)` increment `pinCount++` with **zero additional `pinnedBytes`** (`O(1)` buffer reuse across all 64 YARA-X rules).
   - Cache misses check `pinnedBytes + size <= approvedAggregatePinBudget`: if currently full due to another concurrent scan, block via `select { case <-ctx.Done(): ...; case <-waitCh: ...; case <-admissionTimer.C: ... }` cleanly until pinned leases release; if single artifact exceeds `approvedAggregatePinBudget` or `MaxArtifactSizeBytes`, fail immediately without allocating.
5. **Bounded Memory Exhaustion Behavior**:
   - On admission timeout or oversized artifact, return typed `ErrArtifactMemoryBudgetExceeded` (distinct from `ErrRuleScanTimeout`). `Engine.Evaluate` maps this cleanly to `FAILED` (or `PARTIAL_*` if preceding non-artifact rules finished) in `detection_scan_status` while preserving the original telemetry event (`telemetry > detection` durability invariant) and avoiding OOM crashes on 2 GB low-spec hosts.

---

## 14. Design Validation, Defect Findings & Platform Gate Reconciliation (`test1.6.8` Validation Pass)

*(Status: **Design validated with explicit defect remediations documented; zero owner-dependent schema, cap, retention, migration, or memory-budget code implemented yet**.)*

### 14.1 Validation of Loss-Ledger Overflow Design (§13.2)

Audit of [`sqlite.go`](../../agent/internal/storage/sqlite.go), [`loss_accounting.go`](../../agent/internal/storage/loss_accounting.go), [`queue_loss_bridge.go`](../../agent/internal/storage/queue_loss_bridge.go), and `TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs` ([`final_corrections_test.go`](../../agent/internal/storage/final_corrections_test.go)):

1. **Canonicalization Coverage Across Write Paths (Unimplemented Defects Found)**:
   - Current production code does **not** canonicalize inputs on `RecordExternalLossBatch`, `ExternalLossBridge.ReportExternalDrop` (`b.overflow` omits explicit `LossKind`), `recordRejectedBeforeCommitLocked`, or `pruneQuotaBatchDetailedLocked` (which reads `events.device_id` verbatim).
   - `queue_loss_bridge.go:471` routes any `LossKind != "COLLECTOR_THROTTLED"` (including unknown/malformed caller strings or `QUOTA_PRUNED`) directly into `external_queue_dropped_total`. Approved implementation must canonicalize `(LossKind, Severity)` before incrementing either `external_queue_dropped_total` or `collector_throttled_total` and before `recordLossGroupsTx`.
   - `telemetry_rejected_events` currently uses `UNIQUE(event_id)` without `(tenant_id, event_id)` scoping while `StoreScanStatus` passes `statusID = DeterministicScanStatusID(tenantID, sourceEventID)`.
2. **Why `CHECK (device_id != '')` Does NOT Enforce the 98-Row Bound at the Database Level**:
   - Keeping `PRIMARY KEY (device_id, loss_kind, severity)` with only `CHECK (device_id != '')` does **not** prevent `> 2` distinct `device_id` values (`TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs` measured `current_overflow_devs = 3` in the current unconstrained table when historical `device_id`s exist in `events`, and direct SQL writes or device reprovisioning leave prior device IDs intact).
   - **Required Fix**: Do **not** claim `<= 98` rows today. Enforce the bound in SQLite upon approval using **either**:
     - Single sentinel `CHECK (device_id = '__GLOBAL_DEVICE_OVERFLOW__')` (`<= 1 × 7 × 7 = 49` rows), **or**
     - Two-bucket enum primary key `device_bucket TEXT NOT NULL CHECK (device_bucket IN ('ACTIVE_DEVICE', '__GLOBAL_DEVICE_OVERFLOW__'))` with `PRIMARY KEY (device_bucket, loss_kind, severity)` (`<= 2 × 7 × 7 = 98` rows; verified only in isolated in-test `TEMP TABLE` prototype `proto_overflow = 98`).
3. **Accounting Conservation & Double-Counting Risk**:
   - Ledger compactions (`telemetry_loss_ranges` -> `telemetry_loss_attribution_rollups` -> `telemetry_loss_unattributed_overflow`) delete from the source tier and add to the destination tier inside a single serializable `sql.Tx`, conserving `SUM(event_count)`.
   - **Defect Found (`queue_loss_bridge.go:538-545`)**: `reconcilePendingQueueLossSidecarLocked` commits `recordExternalLossBatchLocked` *before* calling `os.Remove(sidecarPath)` without recording a durable `sidecar_batch_id` dedup marker. A crash between SQLite `tx.Commit()` and `os.Remove` will replay `.queue_loss_unrecorded.json` on the next boot and double-count `external_queue_dropped_total`/`collector_throttled_total` and `telemetry_loss_ranges`.
4. **Atomicity of Counters & Attribution Markers**:
   - `loss_ledger_saturated` and `attribution_degraded` currently commit atomically inside the serializable `sql.Tx`. Future `agent_state.device_attribution_lost` updates MUST join the same serializable `tx`. (`safeRecordRejectedLossLocked` must also propagate errors cleanly on post-commit `agent_state` reads.)
5. **Migration Defects in §13.2 Item 4 (`GROUP BY` Cannot Merge JSON Arrays)**:
   - Pure SQL `INSERT INTO ..._v2 SELECT ... GROUP BY ...` **cannot** deserialize, deduplicate, cap at `maxRelatedFindingIDs = 16`, and re-serialize `related_finding_ids` JSON arrays or OR `finding_ids_truncated` across collapsed rows.
   - Approved migration must execute inside one serializable `sql.Tx`: `DROP TABLE IF EXISTS ..._v2` (clearing interrupted prior staging), inspect rows into Go, clamp/canonicalize empty `device_id` and invalid counts (`event_count < 0` handled deterministically via explicit integrity error or clamped anomaly record), fold duplicate canonical keys via `mergeBoundedIDsWithFlag` in Go, write `_v2`, `DROP TABLE`, `ALTER TABLE ... RENAME`, update `agent_state.attribution_degraded` / `device_attribution_lost`, and re-check `sqlite_master` DDL so re-runs are strictly idempotent.
6. **Deterministic Handling of Malformed, Unknown, Empty, Oversized Inputs**:
   - Clamp `TenantID <= 128`, `Source <= 255`, `LossReason <= 512`, `LastEventID <= 128` runes; fallback empty/unknown `LossKind -> SATURATED_OVERFLOW` (or `EXTERNAL_QUEUE_DROP` for unattributed external bridge drops), empty/unknown `Severity -> UNKNOWN`; treat corrupt JSON in `related_finding_ids` explicitly rather than dropping `finding_ids_truncated`.
7. **Focused Loss-Ledger Tests & Unresolved Assumptions**:
   - **Added (`TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs`)**: Empirically proves current schema lacks `CHECK`, demonstrates multi-device overflow >2 device buckets (`current_overflow_devs = 3`), proves unknown `LossKind` misrouting (`current_ext_drop_total = 7`), proves exact conservation `600 == 600` on standard multi-device pruning, and demonstrates isolated `TEMP TABLE` SQL `CHECK` `98`-row rejection semantics (`proto_sql_bound = 98`).
   - **Pending Approval Test Matrix (7 Required Production Tests)**: (1) attempted `> 98`-row overflow insertion rejected/folded at DB boundary, (2) unknown `loss_kind`/`severity` canonicalization + SQL `CHECK` rejection, (3) `>= 3` historical `device_id`s folded to global bucket, (4) `device_attribution_lost = 1` + health signaling, (5) legacy migration collapsing duplicate canonicalized keys + `related_finding_ids > 16`, (6) mid-migration rollback/restart idempotency, (7) end-to-end exact conservation + sidecar batch-ID crash idempotency (`0` double-count).
   - **Unresolved Assumptions**: Choice between `2 × 7 × 7 = 98` vs single-sentinel `1 × 7 × 7 = 49`; exact string clamping bounds; `(tenant_id, event_id)` vs `event_id` uniqueness on `telemetry_rejected_events`; and sidecar replay idempotency key.

### 14.2 Validation & Correction of Protected Scan-Status Compaction Semantics (§13.3)

Audit of [`sqlite.go`](../../agent/internal/storage/sqlite.go), [`durable_status.go`](../../agent/internal/detection/durable_status.go), [`forwarder.go`](../../agent/internal/forwarder/forwarder.go), [`ingest.go`](../../server/internal/api/ingest.go), and `TestStorage_Validation_ScanStatusScopeAndRemoveEventIndependence` ([`final_corrections_test.go`](../../agent/internal/storage/final_corrections_test.go)):

1. **Why Global Scalars, `(device_id, tenant_id, status_class)` Keys, AND Plain `device_id` Keys Without Generation ID Are Unsafe**:
   - `events.seq_no` is allocated monotonically **per `device_id`** (`UNIQUE(device_id, seq_no)`, verified in `TestStorage_Validation_ScanStatusScopeAndRemoveEventIndependence` with `seq_no = 1` validly shared across distinct `device_id`s). Outcomes from multiple tenants and different status classes (`COMPLETE_NO_FINDINGS`, `COMPLETE_WITH_FINDINGS`, `PARTIAL_*`, `FAILED`), as well as unprocessed events, interleave in the **same `device_id` sequence space**. Keying by `(device_id, tenant_id, status_class)` either advances past unprocessed/other-tenant sequences or stalls behind retained `FAILED`/`COMPLETE_WITH_FINDINGS` rows.
   - **Device-ID Reuse & Sequence Counter Reset Proof ([`sqlite.go`](../../agent/internal/storage/sqlite.go#L531-L585), [`sqlite.go`](../../agent/internal/storage/sqlite.go#L1995-L2007))**: `device_id` and `next_seq_no` **can reset or be reused**:
     1. *Legacy/re-provisioned identity reuse (`migrateOrGenerateID`)*: If `agent.db` is recreated/replaced while an `identity.json` file or provisioning bundle supplies an existing `DeviceID`, `initIdentity()` preserves the identical `device_id` while resetting `agent_state.next_seq_no = 1`.
     2. *DB corruption recovery (`degradeStorage`) + backup restore*: Recreating or restoring an earlier `agent.db` snapshot against an existing `device_id` resets or replays prior `seq_no` values starting again from `1` (or snapshot `N`).
     Therefore watermarks, sequence ledgers, and tombstones MUST key streams uniquely by **`(device_id, stream_generation_id)`**, carrying a persisted CSPRNG UUIDv4 **`stream_generation_id`** inside `agent_state` (`id = 1`) — **never** derived solely from `device_id` (which would collide across resets, restores, and clones).
   - **`stream_generation_id` Lifecycle & Slice 1 Implementation Scope (Base `stream_generation_id` + Central Conflict Quarantine IMPLEMENTED; Automatic Host-Token / `detection_sequence_states` / Watermarks Remain Pending)**:
     1. **Normal process restart *(Implemented in `sqlite.go`)*:** `agent_state` (`id = 1`) persists CSPRNG UUIDv4 `stream_generation_id`. `Init()` reads `(device_id, stream_generation_id)` inside a serializable transaction and retains the active generation unchanged across restarts and WAL crash recoveries.
     2. **Database migration (assign & persist once — *Implemented in `sqlite.go` & `003_stream_generation_identity.sql`*):** On pre-slice SQLite databases lacking `agent_state.stream_generation_id` (and/or `UNIQUE(device_id, stream_generation_id, seq_no)` on `events`), `Init()` transactionally upgrades `events` (`events_v2` staging rebuild), adds `dead_letter_queue.stream_generation_id`, generates one fresh CSPRNG UUIDv4 into `agent_state.stream_generation_id` if empty, and backfills untagged rows once — assigning the active generation to rows matching active `agent_state.device_id` and a distinct random UUID per legacy foreign `device_id` (never mapping all legacy rows to one shared generation and never touching `next_seq_no` or `seq_no`). On PostgreSQL, `003_stream_generation_identity.sql` keeps pre-existing rows `device_id = NULL, stream_generation_id = NULL, identity_status = 'LEGACY_UNATTRIBUTED'` without fabricating shared historical generations.
     3. **Database restoration or cloning (central conflict protection + durable quarantine + explicit recovery path):**
        - *Implemented central protection (`server/migrations/003_stream_generation_identity.sql`, `repository.go`, `consumer.go`):* PostgreSQL enforces partial unique index `uq_events_device_generation_seq` on `(device_id, stream_generation_id, seq_no) WHERE device_id IS NOT NULL AND stream_generation_id IS NOT NULL`. Inside `PersistEvent`, `(tenant_id, event_id)` retries remain idempotent (`ON CONFLICT (tenant_id, event_id) DO NOTHING` after verifying identical stream identity), while distinct `event_id` collisions on `(device_id, stream_generation_id, seq_no)` trigger SQLSTATE `23505` inside `SAVEPOINT sp_event_insert`, atomically record non-sensitive diagnostic metadata into `stream_generation_conflicts` AND persist the complete recoverable conflicting `CanonicalEvent` into the separate restricted `quarantined_conflict_events` table (`AES_256_GCM` cryptographic encryption with 12B nonce + AAD binding REQUIRED in production via `QUARANTINE_ENCRYPTION_KEY` + `QUARANTINE_REQUIRE_ENCRYPTION=true`; unkeyed `RESTRICTED_GZIP` is gzip compression + `REVOKE ALL FROM PUBLIC` ACL isolation only for dev/CI — NOT encryption — verified by `payload_sha256` on authorized tenant-scoped `GetQuarantinedConflictEvent` recovery and never exposed on `/v1/events`, `/v1/alerts`, logs, or errors), leave committed events untouched, return `ErrStreamGenerationConflict` (only after `tx.Commit()`, so quarantine persistence failures return `ErrQuarantineFailed` and NEVER trigger `XAck`, leaving PEL entries recoverable on active workers and restarted different consumers via `XAUTOCLAIM`), ACK to sanitized `ot_events_dlq` reference in Valkey consumer, and move HTTP `409` responses to local DLQ. See `SECURITY_CONTEXT.md` and `DEPLOYMENT_CONTEXT.md` for production key provisioning and maintenance rotation runbook.
        - *Safe recovery path without auto-stranding queued events:* The endpoint deliberately does **not** perform unprompted automatic identity rotation on startup (which could strand or split unsent queued records). Instead, once an operator stops/isolates the divergent clone or completes DB restore, invoking explicit `SQLiteStorage.ResetStreamGeneration(ctx, reason)` transactionally rotates `stream_generation_id` to a new CSPRNG UUIDv4 and resets `next_seq_no = 1` while leaving previously queued `PENDING`/`dead_letter_queue` rows intact under their prior generation until drained cleanly.
        - *Remaining pending enhancement (unimplemented):* Optional DB-external host-instance binding (`owner_host_instance_id`) if offline host-clone auto-detection is later approved.
     4. **Reprovisioning or sequence reset *(Implemented in `sqlite.go`)*:** Because `stream_generation_id` lives strictly in SQLite `agent_state` (never read from `identity.json`), DB recreation or corruption replacement allocates a fresh CSPRNG UUIDv4 even when `device_id` is reused, and explicit `ResetStreamGeneration()` rotates generation atomically inside one serializable `sql.Tx` without touching prior queued events.

2. **Corrected Authoritative Watermark, Per-Sequence Disposition Ledger & Bounded Tombstone Schema (Pending Approval)**:
   ```sql
   -- 1) Stream-wide contiguous prefix watermark keyed by (device_id, stream_generation_id):
   CREATE TABLE IF NOT EXISTS detection_status_watermarks (
       device_id TEXT NOT NULL CHECK (device_id != ''),
       stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
       contiguous_compacted_prefix_seq INTEGER NOT NULL DEFAULT 0 CHECK (contiguous_compacted_prefix_seq >= 0),
       clean_compacted_total INTEGER NOT NULL DEFAULT 0 CHECK (clean_compacted_total >= 0),
       findings_status_compacted_total INTEGER NOT NULL DEFAULT 0 CHECK (findings_status_compacted_total >= 0),
       partial_compacted_total INTEGER NOT NULL DEFAULT 0 CHECK (partial_compacted_total >= 0),
       failed_compacted_total INTEGER NOT NULL DEFAULT 0 CHECK (failed_compacted_total >= 0),
       pruned_unscanned_total INTEGER NOT NULL DEFAULT 0 CHECK (pruned_unscanned_total >= 0),
       non_scannable_total INTEGER NOT NULL DEFAULT 0 CHECK (non_scannable_total >= 0),
       prefix_window_saturated INTEGER NOT NULL DEFAULT 0 CHECK (prefix_window_saturated IN (0, 1)),
       compaction_tombstones_saturated INTEGER NOT NULL DEFAULT 0 CHECK (compaction_tombstones_saturated IN (0, 1)),
       compaction_tombstones_evicted_total INTEGER NOT NULL DEFAULT 0 CHECK (compaction_tombstones_evicted_total >= 0),
       updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
       PRIMARY KEY (device_id, stream_generation_id)
   );

   -- 2) Exact per-sequence disposition ledger for sequences > contiguous_compacted_prefix_seq ONLY
   --    (written atomically inside Store(), StoreScanStatus(), pruneQuotaBatchDetailedLocked(), and compaction tx;
   --     never inferred from aggregate loss counters; rows <= new prefix delete atomically when prefix advances):
   CREATE TABLE IF NOT EXISTS detection_sequence_states (
       device_id TEXT NOT NULL CHECK (device_id != ''),
       stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
       seq_no INTEGER NOT NULL CHECK (seq_no >= 1),
       source_event_id TEXT NOT NULL,
       tenant_id TEXT NOT NULL,
       disposition TEXT NOT NULL CHECK (disposition IN (
           'PENDING_SCAN',     -- Committed scannable event awaiting StoreScanStatus
           'SCANNED',          -- Live individual row in detection_scan_status
           'COMPACTED',        -- Rolled up / compacted out of detection_scan_status
           'PRUNED_UNSCANNED', -- Source event deleted by quota pruning while PENDING_SCAN (never inferred from aggregates)
           'NON_SCANNABLE'     -- Committed internal detection/finding or detection/scan_status skipped by Engine.Evaluate
       )),
       compacted_status TEXT NOT NULL DEFAULT '',
       rollup_bucket_ref TEXT NOT NULL DEFAULT '',
       PRIMARY KEY (device_id, stream_generation_id, seq_no)
   );

   -- 3) Bounded index of genuinely compacted statuses whose source_seq_no > contiguous_compacted_prefix_seq
   --    (FIFO-capped at owner-approved maxCompactedStatusRefs; retired cleanly once prefix advances past them):
   CREATE TABLE IF NOT EXISTS detection_status_compacted_refs (
       tombstone_seq INTEGER PRIMARY KEY AUTOINCREMENT,
       device_id TEXT NOT NULL,
       stream_generation_id TEXT NOT NULL,
       tenant_id TEXT NOT NULL,
       source_event_id TEXT NOT NULL,
       source_seq_no INTEGER NOT NULL DEFAULT 0,
       compacted_status TEXT NOT NULL CHECK (compacted_status IN (
           'COMPLETE_NO_FINDINGS','COMPLETE_WITH_FINDINGS',
           'PARTIAL_SCAN_BUDGET_EXCEEDED','PARTIAL_SCAN_RULE_TIMEOUT','FAILED'
       )),
       rollup_bucket_ref TEXT NOT NULL DEFAULT '',
       UNIQUE(device_id, stream_generation_id, tenant_id, source_event_id)
   );

   -- 4) Class-specific rollups retained separately:
   --    - detection_status_rollups (device_id, stream_generation_id, tenant_id, site_id, bucket_start -> clean_count)
   --    - detection_status_finding_rollups (device_id, stream_generation_id, tenant_id, site_id, bucket_start -> findings_status_count)
   --    - detection_status_error_rollups (signature_hash -> per-status_class FAILED / PARTIAL_* counts & sample)
   ```
   - **How Every Sequence Crossed by `contiguous_compacted_prefix_seq` Is Proven (Zero Aggregate Counter Inference)**:
     1. **`Store(ev)` commit tx**: Atomically inserts `(device_id, stream_generation_id, seq_no)` into `detection_sequence_states` as `'NON_SCANNABLE'` (when `ev.Category` is `detection/finding` or `detection/scan_status`, persisting even if `RemoveEvent()` later deletes the finding from `events`) or `'PENDING_SCAN'`.
     2. **`StoreScanStatus()` commit tx**: Transitions `(device_id, stream_generation_id, seq_no)` from `'PENDING_SCAN'` -> `'SCANNED'`.
     3. **`pruneQuotaBatchDetailedLocked()` tx**: Explicitly updates each pruned candidate's `(device_id, stream_generation_id, seq_no)` row from `'PENDING_SCAN'` -> `'PRUNED_UNSCANNED'` inside the pruning transaction (never inferring per-sequence disposition from `dropped_total` or merged `telemetry_loss_ranges` aggregates!). Already-`'SCANNED'` rows preserve `'SCANNED'` / `'COMPACTED'` state when raw source rows prune.
     4. **Compaction tx**: Transitions compacted `'SCANNED'` rows -> `'COMPACTED'` alongside class rollup inserts and `detection_scan_status` deletes.
     5. **Step-by-step contiguous prefix advancement**: Starting at `W = contiguous_compacted_prefix_seq`, iterate `detection_sequence_states WHERE device_id = ? AND stream_generation_id = ? AND seq_no > W ORDER BY seq_no ASC`. Advance `W = s` **only if `row.seq_no == W + 1` (strictly contiguous, zero gap)** AND **`row.disposition IN ('COMPACTED', 'PRUNED_UNSCANNED', 'NON_SCANNABLE')`**. Stop immediately at `s - 1` if `row.seq_no > W + 1` (gap) OR `row.disposition IN ('PENDING_SCAN', 'SCANNED')` (unprocessed or retained live row). Never jump to `MAX(seq_no)`.
   - **Sequence Ledger Lifecycle, Out-of-Prefix Retention, Explicit Owner-Approved Bounds & Crash Atomicity**:
     1. **Transactional deletion at or below the durable contiguous watermark (`<= W`)**: Inside one serializable SQLite `sql.Tx`, only once each stepped sequence `1..new_W` is tallied into `detection_status_watermarks` (`clean_compacted_total`, `findings_status_compacted_total`, `partial_compacted_total`, `failed_compacted_total`, `pruned_unscanned_total`, `non_scannable_total`) and `contiguous_compacted_prefix_seq` updates from `old_W` to `new_W`, delete those now-represented individual rows (`DELETE FROM detection_sequence_states WHERE device_id = ? AND stream_generation_id = ? AND seq_no <= ?`) and retire superseded `detection_status_compacted_refs` (`source_seq_no <= new_W`). Steady-state ledger cardinality stays minimal once represented by the durable watermark.
     2. **Out-of-prefix retention (`seq_no > W`) until gaps resolve**: Any record with `seq_no > contiguous_compacted_prefix_seq` — whether `PENDING_SCAN`, `SCANNED`, or an out-of-prefix `COMPACTED` / `PRUNED_UNSCANNED` / `NON_SCANNABLE` row sitting above a lower unresolved gap or blocker — **remains persisted** in `detection_sequence_states` (and its compaction tombstone remains in `detection_status_compacted_refs`) until all lower sequence gaps up to it resolve and `W` advances past it cleanly.
     3. **Explicit owner-approved bounds on out-of-prefix tombstones and exceptional records**: All non-prefix / exception tables carry explicit owner-approved caps (none implemented until approved): **`MaxCompactedStatusRefs`** bounds out-of-prefix `detection_status_compacted_refs` tombstones (evicting strictly oldest FIFO entries only on saturation while incrementing `compaction_tombstones_evicted_total` and setting `compaction_tombstones_saturated = 1` + `health.Signal`), **`MaxPendingPrefixWindow`** bounds gap-blocked `detection_sequence_states` rows above `W`, and **`MaxExceptionalSequenceRecords`** (or bounded saturation counter + `prefix_window_saturated = 1`) caps any malformed/orphaned/gap-stuck exceptional sequence records. Upon hitting `MaxPendingPrefixWindow` or an exceptional cap, set `prefix_window_saturated = 1`, emit a visible `health.Signal`, and **halt `contiguous_compacted_prefix_seq` (`W`) permanently at the last verified contiguous boundary** without deleting unverified rows or advancing across unresolved gaps.
     4. **Crash atomicity during watermark advancement (zero lost disposition)**: Reading `[old_W + 1 .. new_W]`, updating `detection_status_watermarks` (`contiguous_compacted_prefix_seq = new_W` and class/disposition totals), deleting `detection_sequence_states WHERE seq_no <= new_W`, and retiring `detection_status_compacted_refs WHERE source_seq_no <= new_W` execute inside **one single serializable `sql.Tx` (`LevelSerializable` / `BEGIN IMMEDIATE`)**. Deletion NEVER executes outside or ahead of watermark commit. A crash before `tx.Commit()` rolls back via WAL so `contiguous_compacted_prefix_seq = old_W`, pre-step totals, and all individual `detection_sequence_states` rows remain intact for identical replay on restart; a crash after `tx.Commit()` sees `new_W` and updated totals durably persisted alongside the completed cleanup.

3. **`GetScanStatus(tenantID, sourceEventID)` Deterministic Query & Indeterminate Contract**:
   1. **Existing Status:** Match in `detection_scan_status` -> returns full `ScanResult`.
   2. **Genuinely Compacted (`ErrScanStatusCompacted` + rollup reference):** Absent from `detection_scan_status`, AND either:
      - Present in `detection_status_compacted_refs` (`(tenant_id, source_event_id)`), **or**
      - Present in `detection_sequence_states` with `disposition = 'COMPACTED'`, **or**
      - Caller/surviving source provides `(device_id, stream_generation_id, source_seq_no > 0)` where `source_seq_no <= contiguous_compacted_prefix_seq` **and** watermark counters prove zero non-compacted dispositions existed in the retired prefix (`pruned_unscanned_total == 0 && non_scannable_total == 0 && compaction_tombstones_saturated == 0 && prefix_window_saturated == 0`; otherwise if `pruned_unscanned_total > 0` or `non_scannable_total > 0` and no surviving tombstone/row identifies that sequence, return indeterminate `ErrScanStatusUnavailableOrCompacted`).
   3. **Unprocessed / Interrupted / Pruned Before Scan / Non-Scannable (`ErrScanStatusMissingOrInterrupted`):**
      - `detection_sequence_states` reports `PENDING_SCAN` or `PRUNED_UNSCANNED`, **or** `events`/`dead_letter_queue` holds a scannable row with `source_seq_no > contiguous_compacted_prefix_seq` lacking `detection_scan_status`. (`NON_SCANNABLE` rows report internal non-scan status rather than missing scan.)
   4. **Never Recorded vs Explicit Indeterminate (`ErrScanStatusNotFound` vs `ErrScanStatusUnavailableOrCompacted`):**
      - When absent from `detection_scan_status`, `detection_sequence_states`, `detection_status_compacted_refs`, `events`, and `dead_letter_queue`:
        - Return **`ErrScanStatusNotFound`** **only** if zero compaction/pruned-unscanned/tombstone-eviction/prefix-saturation has ever occurred (`SUM(clean_compacted_total + findings_status_compacted_total + partial_compacted_total + failed_compacted_total + pruned_unscanned_total + non_scannable_total) == 0`, `compaction_tombstones_saturated == 0`, `prefix_window_saturated == 0`).
        - Whenever historical compaction has occurred and the raw source identity is no longer available locally, return explicit indeterminate **`ErrScanStatusUnavailableOrCompacted`** — never guessing `COMPLETE_NO_FINDINGS` and never asserting `ErrScanStatusNotFound` after compaction.

4. **ACK Semantics Fix (`RemoveEvent` Must NEVER Acknowledge Scan Status)**:
   - Production `Forwarder` (`forwarder.go:264-279`) only forwards `events` table rows to `POST /v1/ingest` and calls `RemoveEvent(event.EventID)` upon **gateway HTTP 202 Accepted** (Valkey queueing per [`DELIVERY_GUARANTEES.md`](../architecture/DELIVERY_GUARANTEES.md)).
   - Meanwhile `detection_scan_status` rows are **NOT transported to `/v1/ingest` today** (`CreateScanStatusEvent` has 0 production call sites; `durable_status.go:249`). `TestStorage_Validation_ScanStatusScopeAndRemoveEventIndependence` proves `RemoveEvent(source_event_id)` deletes the raw event while leaving `FAILED` scan status untouched.
   - **Mandatory Invariant:** **`RemoveEvent(source_event_id)` MUST NEVER mark `detection_scan_status` eligible for compaction.** Compaction eligibility (`status_acked = 1`, `status_acked_at`) may transition **only** upon explicit durable acknowledgement of the scan-status record's own transport identity (`status_id`, e.g., via dedicated `detection/scan_status` forwarding or status-ACK endpoint, explicitly distinguishing gateway HTTP 202 vs central DB commit).

5. **Bounded Storage, Saturation & Recovery Behavior**:
   - Owner-approved limits (`RecentProtectedStatusWindow`, `MaxPendingPrefixWindow`, `MaxCompactedStatusRefs`, `MaxExceptionalSequenceRecords`, `MaxErrorSignatureRollups`, `MaxProtectedStatusBytes`) govern compaction priority: clean `COMPLETE_NO_FINDINGS` compact first into `detection_status_rollups`; **explicitly status-ACKed (`status_acked = 1`)** protected rows older than the recent window compact next into class-separated `detection_status_finding_rollups` / `detection_status_error_rollups`; under prolonged offline pressure past `MaxProtectedStatusBytes`, oldest un-ACKed protected rows fold cleanly while keeping distinct error signatures distinguishable (`SHA-256(device_id|stream_generation_id|tenant_id|scan_status|normalized_rule_id|normalized_error_prefix)`).
   - At `MaxErrorSignatureRollups` saturation, excess errors increment `error_rollups_overflow_count` with `protected_status_saturated = 1` + visible `health.Signal`; individual event IDs, timestamps, and per-occurrence messages beyond retained signature samples are irrecoverably lost.
   - After WAN recovery and **separate scan-status ACKs** (`status_acked = 1`), compaction + `PRAGMA incremental_vacuum` + `wal_checkpoint(TRUNCATE)` shrinks physical footprint `< 0.9 * quotaBytes` and emits `RECOVERED`.

### 14.3 Validation of Active Finding Evidence Snapshots (§13.4)

Audit of [`pkg/events/canonical.go`](../../pkg/events/canonical.go), [`agent/internal/detection/engine.go`](../../agent/internal/detection/engine.go), [`agent/internal/detection/artifact_cache.go`](../../agent/internal/detection/artifact_cache.go), [`agent/cmd/endpoint/main.go`](../../agent/cmd/endpoint/main.go), [`agent/internal/collectors/`](../../agent/internal/collectors), and [`server/internal/api/ingest.go`](../../server/internal/api/ingest.go):

1. **Field-Accuracy Corrections Against Live Code**:
   - `ev.ReceivedAt` is `time.Time{}` (`zero`) during live edge `Engine.Evaluate` (`ingest.go:74` sets `ReceivedAt` centrally upon HTTP POST). Snapshot must record `source_occurred_at` and edge `source_committed_at` (`CURRENT_TIMESTAMP` / `time.Now().UTC()` fallback), reserving `source_received_at` only if already populated.
   - `CanonicalEvent` has **no `device_id` field** (`endpoint/main.go:150` populates `AssetID` with `deviceID` only when `AssetID == ""`). Multi-site / OT-asset deployments where `asset_id != device_id` require explicit `source_device_id` (`SQLiteStorage.GetDeviceID()`) alongside `tenant_id`, `site_id`, `asset_id`, and `sensor_id`.
   - `artifact_sha256` is **not** currently populated by collectors (`DETECTION_CONTEXT.md:39`) or computed by `GetArtifactBytes`. Snapshot design must either compute bounded SHA-256 during artifact verification or emit explicit `artifact_hash_status = "UNAVAILABLE_NOT_COMPUTED"` / `"UNAVAILABLE_READ_FAILED"`.
   - Active network collector events (`collectors/network/collector.go`) place endpoints under `Metadata["connections"]` rather than `ev.Src`/`ev.Dst`/`ev.Protocol`.
2. **Six Mandatory Tightened Snapshot Requirements (Pending Approval)**:
   1. **Total Serialized Byte Ceiling**: Enforce strict owner-approved `MaxEvidenceSnapshotBytes` across the **entire serialized JSON `evidence_snapshot` object** (ensuring complete `CanonicalEvent` findings remain well below `ingest.go:15` `maxIngestBodyBytes = 1 MiB`), not merely per-field truncation.
   2. **Deterministic Truncation / Omission Priority**: Always retain minimal forensic core (`source_event_id`, `source_seq_no`, `source_device_id`, `tenant_id`, `site_id`, `asset_id`, `rule_id`, `rule_version`, `source_occurred_at`, `artifact_sha256` / `artifact_hash_status`, `evidence_availability`, `snapshot_truncated`); truncate or drop verbose secondary fields (`command_line` tail, extra connection tuples, local path string tail) in fixed order until serialized bytes `<= MaxEvidenceSnapshotBytes`.
   3. **Stable Artifact Reference & Integrity**: Record `artifact_sha256`, `artifact_hash_algo: "SHA-256"`, `artifact_size`, `artifact_name` (basename), and `artifact_hash_status`.
   4. **Avoid Local Filesystem Path Dependence Centrally**: Never treat absolute local paths (`C:\...`, transient mount paths) as primary central evidence; treat path purely as optional bounded `local_path_hint` (or redacted basename) subordinate to `source_device_id` + `artifact_sha256`.
   5. **Multi-Site Attribution**: Preserve all five identity scopes (`tenant_id`, `site_id`, `source_device_id`, `asset_id`, `sensor_id`).
   6. **Explicit Unavailability & Metadata Snapshot Scope**: Encode explicit `evidence_availability` (`SNAPSHOT_COMPLETE` | `SNAPSHOT_TRUNCATED` | `ARTIFACT_UNAVAILABLE`) and `artifact_hash_status`. **Definition**: `evidence_snapshot` is a bounded forensic metadata excerpt, **never** full raw `CanonicalEvent` evidence (omits complete raw `Metadata` maps such as `inventory.interfaces` / `network.connections`, full command arguments past budget, uncaptured neighboring timeline rows, and original raw file bytes). Existing `ACTIVE` `finding_evidence_refs` behavior remains unchanged.

### 14.4 Validation of Aggregate Artifact-Memory Accounting (§13.5)

Audit of [`artifact_cache.go`](../../agent/internal/detection/artifact_cache.go), [`yara_rule.go`](../../agent/internal/detection/yara_rule.go), and [`engine.go`](../../agent/internal/detection/engine.go):

1. **Defects Found in Separate Cache/Pin Caps**:
   - Independent `cachedBytes <= maxCache` and `pinnedBytes <= maxPin` caps without a **joint `residentBytes` invariant** allow `unpinned cachedBytes` (`32 MiB`) + `uncached or miss pinnedBytes` (`32 MiB`) to reach **`64 MiB` simultaneously (`2×` breach)**; conversely summing `cachedBytes + pinnedBytes` naively double-counts every pinned entry that is still in the cache map.
   - Reading (`openAndReadArtifact`) outside the mutex before reservation allows `N` concurrent misses to allocate `N × MaxArtifactSizeBytes` on heap before failing admission, and allows concurrent misses for the same `(tenantID, eventID, path)` to perform duplicate `50 MiB` reads and overwrite cache slots.
   - Go slice byte counters **exclude** native `libyara_x_capi` compiled-rules RSS (`90.05 MiB` conventional 64-rule baseline vs `21.44 MiB` consolidated) and transient `yara_x.Scanner` scratch heap.
2. **Exact Validated Memory-Accounting Invariant (Pending Approval)**:
   Track each live backing slice as one `bufferRecord{data []byte, size int64, inCache bool, pinCount int}` under `globalArtifactCache.mu`:
   - `cachedBytes = Σ size` (`inCache == true`)
   - `pinnedBytes = Σ size` (`pinCount > 0`)
   - `cachedUnpinnedBytes = Σ size` (`inCache == true && pinCount == 0`)
   - **`residentBytes = Σ size` (`inCache == true || pinCount > 0`) = `cachedUnpinnedBytes + pinnedBytes <= approvedAggregateResidentBudget`**
   Covering all 11 required transitions:
   - *Cache-resident (`inCache && pinCount==0`)*: counted once in `cachedBytes`, `cachedUnpinnedBytes`, and `residentBytes`; `pinnedBytes` excludes it.
   - *Pinned (`pinCount > 0`)*: counted once in `pinnedBytes` and once in `residentBytes` (whether `inCache` is true or false).
   - *First lease on unpinned cache hit (`pinCount: 0->1`)*: `pinnedBytes += size`, `cachedUnpinnedBytes -= size`, `cachedBytes +0`, **`residentBytes +0`**.
   - *Additional concurrent leases (`pinCount: 1->k`)*: `0` change to `cachedBytes`, `pinnedBytes`, and `residentBytes`.
   - *Final lease release (`pinCount: 1->0`)*: `pinnedBytes -= size`; if `inCache == true`, `cachedUnpinnedBytes += size` and `residentBytes +0`; if `inCache == false` (detached), **`residentBytes -= size`**, clear buffer reference, and broadcast `releaseCh`.
   - *LRU eviction*: scans `pinCount == 0` entries oldest-first, setting `inCache = false`, decrementing `cachedBytes -= size`, `cachedUnpinnedBytes -= size`, and **`residentBytes -= size`**. Never evicts `pinCount > 0`.
   - *`ClearArtifactCache(tenantID, eventID)` while readers active*: sets `inCache = false` and `cachedBytes -= size`; leaves `pinnedBytes` intact; decrements `residentBytes -= size` immediately only for `pinCount == 0` entries, keeping active `pinCount > 0` buffers counted in `residentBytes` and `pinnedBytes` until final `lease.Release()`.
   - *Concurrent cache misses for same `(tenantID, eventID, cleanPath)`*: deduplicated via `inflight map[entryKey]*inflightRead` under `mu` so only 1 reservation/read allocates the buffer.
   - *Transient allocations & read failure*: reserve `expectedSize` in `residentBytes`/`pinnedBytes` *after* `Stat()` and *before* `make([]byte, expectedSize)`, releasing reservation in `defer` if `io.ReadFull` or metadata check fails. Track native YARA-X RSS separately via consolidated/budget planning.
   - *Oversized rejection (`expectedSize > MaxArtifactSizeBytes || expectedSize > approvedAggregateResidentBudget`)*: rejected immediately after `Stat()` with `0` byte allocation and `0` counter mutation.
   - *Cancellation / admission wait timeout*: removes caller cleanly without mutating `cachedBytes`/`pinnedBytes`/`residentBytes`, returning `ctx.Err()` or `ErrArtifactMemoryBudgetExceeded`.
   Conventional per-rule YARA-X execution, `MaxArtifactSizeBytes = 50 MiB`, `PerRuleScanTimeout = 2s`, and `DefaultMaxCumulativeScanDuration = 2.5s` remain unchanged.

### 14.5 Reconciled Implementation Status & Four-Category Platform Matrix

#### Item Status Classification
| Work Item | Classification | Current Basis / Gate |
| :--- | :--- | :--- |
| Implemented infrastructure (SQLite quota fix, `finding_evidence_refs`, collector shutdown `ExternalLossSink`, legacy `VACUUM` preflight, YARA-X `1.20.0` `Engine`/`GetArtifactBytes` hardening), **Slice 1 durable `stream_generation_id` (endpoint identity, SQLite migration/backfill, explicit `ResetStreamGeneration`, `CanonicalEvent` propagation, central PG `003_stream_generation_identity.sql` & `PersistEvent` conflict quarantine)**, **Slice 2 per-sequence disposition ledger (`detection_sequence_states`, compact `detection_sequence_gaps`, `detection_status_watermarks` contiguous `W -> W+1` accounting, transactional `Store`/`StoreScanStatus`/pruning transitions, DLQ/`RemoveEvent` preservation, idempotent legacy migration, threshold-free prefix blockage visibility)**, **Slice 3 bounded 98-row loss accounting (§13.2 + §14.1 SQL `CHECK` constraints, `canonicalLossKind`/`canonicalLossSeverity`, `ACTIVE_DEVICE` vs `__GLOBAL_DEVICE_OVERFLOW__`, `RotateActiveDeviceID`, 49-cell `ExternalLossBridge` overflow preservation + `saturated_overflow_total`, single-in-flight SHA-256 sidecar crash-idempotency & `.corrupt.<ts>` quarantine, Go-merging legacy migration)**, `StorageBudgetBytes=0`, `MaxArtifactSizeBytes=50 MiB` | **Implemented and verified** *(on `windows/amd64`; Slice 1 PG/Valkey live tests pending CI PG+Valkey run; `MaxPendingPrefixWindow = 0` & `MaxExceptionalSequenceRecords = 0` pending owner approval, so out-of-prefix/unresolved ledger storage is not yet hard-bounded)* | Verified across focused Slice 1, 2 & 3 SQLite/pipeline tests + affected Go package/race runs |
| Scan-status retention/compaction (Option D + bounded recent-status window + `detection_status_compacted_refs` tombstones + class-separated rollups + separate status ACK), owner-approved `MaxPendingPrefixWindow` / `MaxExceptionalSequenceRecords` out-of-prefix caps, optional offline host-binding token, immutable `evidence_snapshot` w/ total byte ceiling & SHA-256 contract (§13.4 + §14.3 fixes), `AcquireArtifactBytes` joint `residentBytes` accounting (§13.5 + §14.4 fixes) | **Design validated but awaiting owner approval** | Scan-status compaction, `evidence_snapshot`, memory caps, and numerical sequence-ledger caps remain unimplemented pending approval |
| Consolidated YARA-X single-bundle compiler w/ `ErrTimeout` fallback; end-to-end central `/v1/ingest` scan-status ACK flow | **Not yet validated** | Awaits owner policy approval / subsequent implementation phase |
| Native Linux runtime execution of Phase 4 suites & `TestWorkload_YaraX` / `TestYaraX_` on Linux host; low-spec 2 vCPU / 2 GB RAM / eMMC hardware qualification & `StorageBudgetBytes > 0` calibration | **Blocked by unavailable platform or hardware** | Windows dev host lacks Linux runtime kernel/OS & physical low-spec hardware |

#### Distinct Evidence Categories
1. **Windows runtime** (`windows/amd64`, Go `go1.27.1`, MSYS2 CGO + `libyara_x_capi 1.20.0`): **Executed & PASS** across unit, storage, detection (`-race -tags=yara_x`), integration (`TestWorkload_YaraX` / `TestYaraX_`), and `verify-phase4.ps1 -Race -NativeDetection` runnable checks.
2. **Linux cross-compilation** (`GOOS=linux GOARCH=amd64 go test -c ./agent/internal/integration`): **PASS (Compilation evidence only)** inside `verify-phase4.ps1`.
3. **Linux runtime**: **BLOCKED** on this Windows host (requires Linux runtime host / CI `ubuntu-latest`).
4. **Physical low-spec hardware qualification** (`2 vCPU, 2 GB RAM, eMMC/DOM` per `low_spec_acceptance_criteria.md`): **BLOCKED** (requires physical or hardware-constrained target Linux device).

---

## 15. Owner-Approved Initial Slice 4B Policy & Deferred Slice 4C Decisions

### 15.1 Owner-Approved Slice 4B Payload Bounds (`pkg/events/scan_status.go`)
Implemented across `DurableScanStatus.Validate()` / `CheckBounds()`, `SQLiteStorage.StoreScanStatus`, `StoreScanStatusSQL`, `CreateScanStatusEvent`, `GetPendingScanStatuses`, `chunkScanStatusBatch`, `POST /v1/scan-statuses`, and `PersistScanStatusBatch` without silent truncation:
- **Errors:** max `128` elements (`MaxScanStatusErrorsCount`), max `8 KiB` (`8,192 B`) UTF-8 per item (`MaxScanStatusErrorItemBytes`), max `64 KiB` (`65,536 B`) aggregate UTF-8 error text (`MaxScanStatusErrorsTotalBytes`).
- **PartialReasons:** max `16` elements (`MaxScanStatusPartialReasonsCount`), max `256` UTF-8 bytes per item (`MaxScanStatusPartialReasonBytes`), max `4 KiB` (`4,096 B`) aggregate UTF-8 text (`MaxScanStatusPartialReasonsTotalBytes`).
- **Maximum canonical serialized status:** `128 KiB` (`131,072 B`, `MaxScanStatusSerializedBytes`), keeping single statuses `<= 1/8` of the `1 MiB` (`maxIngestBodyBytes`) HTTP request frame.
- **Batching & legacy oversized handling:** Forwarder packs per-device requests `<= 100` items and `<= 1 MiB`; pre-existing/legacy SQLite oversized rows and single-item HTTP `413` responses transition cleanly to `PERMANENT_OVERSIZED` without endless retries or head-of-line blocking, keeping stored evidence intact (`status_acked = 0`).

### 15.2 Owner-Approved Slice 4B Transport Retry & Recovery Policy (`agent/internal/storage/scan_status_retention.go`)
- **Maximum automatic transport attempts:** `20` (`maxScanStatusTransportAttempts`), preserving bounded exponential backoff (`5s * 2^attempt` capped at `3,600s` + `0..9s` jitter, totaling `~11.42h` when using exponential backoff alone across 19 waits before attempt `20` exhausts).
- **Server `Retry-After` interaction:** Server-supplied `Retry-After > 0` overrides the `3,600s` exponential wait and clears jitter (`0s`), capped per attempt at **`86,400s` (`24h`)** (`maxRetryAfterSeconds` is a per-attempt ceiling, not a total cumulative window limit; 19 `Retry-After >= 86,400s` waits can span up to `19` days before attempt `20` exhausts).
- **Attempt exhaustion:** Attempt `20` transitions to `transport_state = 'RETRY_EXHAUSTED'` (`next_transport_attempt_at = NULL`, stops automatic polling, survives restarts, preserves durable evidence with `status_acked = 0`).
- **Permanent non-retryable states:** `CONFLICT` (`transport_conflict = 1`), `PERMANENT_OVERSIZED`, and `PERMANENT_REJECTED`, all guarded against stale concurrent-mutation overwrites by canonical `PayloadSHA256`.
- **Operator visibility & recovery:** `InspectScanStatusTransportLifecycle` and auditable `RecoverScanStatusesForRetry` allow explicit remediation retry without touching `ACKED` rows or silently deleting data.

### 15.3 Remaining Deferred Policies (Unapproved / Disabled Until Slice 4C & Phase 9)
- Protected-status retention and compaction (`ProtectedStatusRetentionConfig` remains zero/disabled).
- `MaxProtectedStatusBytes` & saturation behavior.
- `MaxPendingPrefixWindow` & `MaxExceptionalSequenceRecords` (`SequenceLedgerBounds` remains zero/unconfigured).
- `ACTIVE` evidence-reference (`finding_evidence_refs`) overflow policy.
- Central PostgreSQL evidence archival and `scan_status_conflicts` TTL.
- Cryptographic client/device authentication on `/v1/scan-statuses` & `/v1/scan-statuses/receipts` (trusted-network-only until Phase 9 PKI/`step-ca`/`mTLS`).

---

## 16. Slice 4C, Stage 1 — Non-Destructive Retention Readiness, Dry-Run Preview & Schema Reconciliation

Implemented strictly non-destructive readiness reporting and dry-run preview infrastructure while keeping all unapproved compaction, deletion, rollup, eviction, archival, TTL, and partitioning policies disabled (**Phase 4 remains OPEN; Phase 5 is NOT STARTED**).

### 16.1 Policy Governance Reconciliation (Recommended vs. Superseded vs. Approved)
- **Approved Policies Only**: Owner approval currently covers **Slice 1** (`stream_generation_id`), **Slice 2** (sequence ledger schema and contention-safe state transitions with `MaxPendingPrefixWindow = 0` / `MaxExceptionalSequenceRecords = 0`), **Slice 3** (`<= 98`-row loss accounting), **Slice 4A** (scan-status stream identity + ACK separation), and **Slice 4B** (payload bounds in §15.1 + transport retry/recovery bounds in §15.2).
- **§5.1 Option C (Recommended, Unapproved)**: Option C (hybrid bounded clean hot window + protected evidence preservation + transactional clean rollups) remains the **recommended** strategy in §5.1, not an active or owner-approved policy.
- **§13.3 Option D (Superseded Draft)**: §13.3 explicitly classifies the original Option D draft as superseded.
- **§14.2 Sequence & Watermark Mechanics (Corrected Mechanics, Not Owner Approval)**: §14.2 specifies corrected monotonic contiguous-prefix watermark advancement, per-sequence disposition preservation, bounded out-of-prefix tombstones, class-separated rollups, 4-outcome indeterminate lookups, and separate scan-status ACK semantics. It supplies engineering mechanics only and **does not** approve numerical thresholds or activate live compaction.
- **§15.3 Deferred Policies (Unapproved & Disabled)**: Live protected-status compaction (`ProtectedStatusRetentionConfig` = zero), `MaxProtectedStatusBytes`, `MaxPendingPrefixWindow`, `MaxExceptionalSequenceRecords`, `MaxErrorSignatureRollups`, `ACTIVE` `finding_evidence_refs` overflow / `evidence_snapshot`, and central PostgreSQL archival / conflict TTL remain unapproved and disabled in production.

### 16.2 Edge SQLite Schema Reconciliation (§14.2 vs. Existing Slice 2 / Slice 4A Tables)
| Table | Current Implemented Schema (Slice 2 / 4A / 4B) | Proposed §14.2 Compaction Schema | Required Future Migration Path (Stage 2, Gated) |
| :--- | :--- | :--- | :--- |
| `detection_status_watermarks` | `(device_id, stream_generation_id, contiguous_prefix_seq, scanned_total, pruned_unscanned_total, non_scannable_total, updated_at)` — retires `detection_sequence_states` up to `contiguous_prefix_seq` immediately after terminal scan/prune/non-scan transitions ahead of compaction | Adds `contiguous_compacted_prefix_seq`, `clean_compacted_total`, `findings_status_compacted_total`, `partial_compacted_total`, `failed_compacted_total`, `prefix_window_saturated`, `compaction_tombstones_saturated`, `compaction_tombstones_evicted_total` | **Additive migration required** (`ALTER TABLE ... ADD COLUMN`) preserving Slice 2 `contiguous_prefix_seq`, `scanned_total`, `pruned_unscanned_total`, and `non_scannable_total` without conflating scan retirement with compaction retirement |
| `detection_sequence_states` | `CHECK (disposition IN ('PENDING_SCAN','SCANNED','PRUNED_UNSCANNED','NON_SCANNABLE','LEGACY_UNRESOLVED'))` plus `scan_status`, `created_at`, `updated_at` | Omits `'LEGACY_UNRESOLVED'`, adds `'COMPACTED'`, adds `compacted_status`, `rollup_bucket_ref` | **Transactional `_v2` rebuild required** (SQLite cannot `ALTER` an inline `CHECK` constraint); must retain `'LEGACY_UNRESOLVED'`, existing `scan_status`, timestamps, and `detection_sequence_gaps` intact |
| `detection_status_rollups`, `detection_status_finding_rollups`, `detection_status_error_rollups`, `detection_status_compacted_refs` | Not present (`CompactionSchemaPresent == false`) | Compaction target tables for rollups and bounded tombstones | Deferred until owner approval of retention policy & caps in Stage 2+ |

### 16.3 Implemented Non-Destructive Readiness & Dry-Run Preview APIs (Live Policies Remain Disabled)
- **Edge Storage (`agent/internal/storage/scan_status_retention.go`, `agent/internal/storage/retention_readiness.go`)**:
  - `RetentionOption*` constants (`RetentionOptionNone`, `RetentionOptionA`, `RetentionOptionB`, `RetentionOptionC`, `RetentionOptionD`), `ProtectedStatusRetentionConfig.CleanStatusHotWindow`, `Validate()`, and byte/pressure fields added to `ProtectedStatusRetentionSummary` (`InspectProtectedStatusRetention`).
  - `SQLiteStorage.InspectRetentionReadiness(ctx)` and `InspectRetentionReadinessForTenant(ctx, tenantID)` -> `RetentionReadinessReport` measuring scan-status counts/estimated bytes by status class and ACK state, missing-stream-identity rows, SQLite quota/WAL pressure, sequence-ledger watermarks/gaps/prefix-blockage/bounds evaluation, `finding_evidence_refs` `ACTIVE` vs. terminal pool usage and pruned-source findings, and `RetentionSchemaReconciliation`.
  - `SQLiteStorage.PreviewRetentionCompaction(ctx, candidate)` and `PreviewRetentionCompactionForTenant(ctx, tenantID, candidate)` -> `RetentionDryRunPreview` simulating candidate configs in strictly read-only mode with `DryRunInvariantChecks` (`ZeroConfigDisablesCompaction`, `NoUnackedMarkedCompactable`, `NoMissingIdentityCompacted`, `NoWatermarkCrossedGapsOrPend`, `ActiveEvidenceRefsPreserved`, `ReadOnlyNoMutation`).
- **Central PostgreSQL (`server/internal/db/retention_readiness.go`)**:
  - `CentralRetentionPolicyConfig` (`Validate()`, `IsEnabled()`), `Repository.InspectRetentionReadiness(ctx, tenantID)` -> `CentralRetentionReadinessReport`, and `Repository.PreviewCentralRetention(ctx, tenantID, asOfUTC, candidate)` -> `CentralRetentionDryRunPreview` reporting read-only counts, timestamps, relation/archival column metadata (`pg_class`, `information_schema.columns`), and age-eligibility projections across `detection_scan_statuses`, `scan_status_conflicts`, `stream_generation_conflicts`, and `quarantined_conflict_events` without mutating or partitioning any central tables.
