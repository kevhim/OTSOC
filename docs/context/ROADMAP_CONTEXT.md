# Roadmap Context

## Phase Status Summary
- **Phase 0 (Bootstrap)**: COMPLETE
- **Phase 1 (Vertical Slice)**: COMPLETE
- **Phase 2A (Agent Foundation)**: COMPLETE
- **Phase 2B (Agent Storage & Integrity)**: COMPLETE / FROZEN
- **Phase 2C.0 (Process Telemetry Contract)**: COMPLETE
- **Phase 2C.1 (Process Lifecycle Engine)**: COMPLETE
- **Phase 2C.2 (Linux Process Collector)**: COMPLETE
- **Phase 2C.3 (Windows Collector)**: COMPLETE
- **Phase 2C.4 (Cross-Platform Validation)**: COMPLETE / CLOSED
- **Phase 2C.5 (Endpoint Runtime Wiring & Pipeline)**: COMPLETE
- **Phase 2C (Overall)**: COMPLETE
- **Phase 2D (Filesystem Telemetry)**: COMPLETE
- **Phase 2E.1 (Inventory Collector)**: COMPLETE
- **Phase 2E.2 (Network Collector)**: COMPLETE
- **Phase 2E.3.1 (Windows USB)**: COMPLETE
- **Phase 2E.3.2 (Linux USB)**: COMPLETE
- **Phase 2E.4 (Cross-Source Regression & Data Integrity)**: COMPLETE / FROZEN
- **Phase 2 (Overall)**: COMPLETE / FROZEN

## Phase 3 Status
- **Phase 3 (Detection Core)**: COMPLETE
  - **Gate 1 (Boundary Setup)**: CLOSED
  - **Gate 2 (Foundation Hardening)**: CLOSED
  - **Gate 3 (Detection Engine Robustness)**: CLOSED
## Out-of-Sequence Preparatory OT Work
- **Phase 3.1A / Phase 3.1B**: Recorded as "out-of-sequence preparatory OT sensing work already present in the repository". Preserved without extension. Does not automatically alter the official milestone sequence.

## Official Roadmap Workflow
- **Phase 3**: Detection Core
- **Phase 4**: Rural Hardening (ACTIVE)
  - **Phase 4.1**: Resource Governor Core & Margins (CLOSED)
  - **Phase 4.2**: Observable Resource Governor Metrics (CLOSED)
  - **Phase 4.3**: Real Resource Signal Collection (IN PROGRESS / ACCEPTANCE BLOCKERS)
    - **Phase 4.3.1**: OS Provider Contract & Mock Verification (CLOSED)
    - **Phase 4.3.2**: Windows OS Resource Provider (CLOSED)
    - **Phase 4.3.3**: Linux OS Resource Provider (CLOSED)
    - **Phase 4.3.4**: Resource Signal Wiring & Integration (PARTIAL / ACCEPTANCE BLOCKERS)
- **Phase 5**: OT Lab
- **Phase 6**: Passive OT Sensor
- **Phase 7**: OT Context
- **Phase 8**: Correlation + Risk
- **Phase 9**: Security Hardening
- **Phase 10**: Working Alpha
- **Phase 11**: Intelligence / Search
- **Phase 12**: Resilience / Pilot
- **Phase 13**: Sector Expansion

## Phase 2 Architectural Notes
- Phase 2A provides the robust Agent-Server core.
- Phase 2B implements resilient disk buffering (Storage) and Identity mechanics.
- Phase 2C defines the generalized Process Telemetry contract (`CanonicalEvent`, Categories) with platform-specific collectors and lifecycle deduplication.
- Phase 2D implements real-time filesystem telemetry with recursive directory watching.
- Phase 2E.1, 2E.2, 2E.3 implement system inventory, network active connections, and hardware USB change tracking across Windows and Linux.
- Phase 2E.4 completes cross-source regression with a shared production ingestion engine, unified event ID ownership, single 10-second global shutdown drain deadline, SQLite contention resilience, and deterministic error cause preservation.


## Phase 4 Detection Completeness, Audit Remediation & Final Acceptance Reconciliation (2026-11-29; Reconciled 2026-12-02 `test1.6.8`)
- **Status**: Implemented infrastructure verified (`windows/amd64` + YARA-X `1.20.0`; Linux container verification + constrained Scenario 3 `15m` & Scenario 4 `5m` burst qualification runs recorded `2026-12-07` in external `OTSOC-phase4-qualification-20261207-155241` with CPU/write-IO threshold failures, Linux YARA-X C API absence, `provider_linux.go` cgroup CPU denominator `8x` skew, `coordinator.go:289` `StorageBlocked` short-circuit, Phase 4.3.4 ongoing trigger gap, and unverified Scenarios 1/2/5/eMMC media keeping **Phase 4 OPEN** and **Phase 5 NOT STARTED**); four pending retention/overflow/snapshot/memory designs validated with explicit §14 defect remediations **awaiting owner approval** on branch `feature/phase-4-rules-governor-completion`.
- **Milestone Status**: Phase 4 remains **OPEN**. **Phase 5 NOT STARTED**. Do not calibrate governor thresholds (`StorageBudgetBytes = 0`, `MaxArtifactSizeBytes = 50 MiB`), implement unapproved retention/memory limits, or begin Phase 5.
- **Phase 4.3.4 Production Resource Governor Integration (`2026-12-09`)**: Implemented approved **Design 3** runtime governor supervision (`agent/internal/governor/supervisor.go`, `governor.go`, `coordinator.go`, `provider.go`, `provider_linux.go`, `provider_windows.go`, `sqlite_provider.go`, `metrics.go`), `cgroup` `EstimateReason` provenance hardening (`agent/internal/cgroup/cpu.go`), lock-free edge triggers (`eventqueue.SetPressureHook` outside `q.mu`, `forwarder.SetNetworkStateHook`, `200`-event `OnCommitted` batch hint), and deterministic pre-flush shutdown (`shutdown_pipeline.go` `Step 5a`, mutually excluded from `-measure-duration`). CPU, memory, and queue evaluate and recover independently across `UNCONFIGURED`/`UNAVAILABLE`/`MALFORMED_METADATA`/`MEASUREMENT_ERROR` storage states without fabricating zero or `NaN` emergencies, while `CapacityKnown`/`CapacityEstimated`/`CapacityUnknown` propagate into `StepResult`/`MetricsSnapshot` (`CapacityUnknown` blocks premature CPU recovery). Verified under `windows/amd64` (`-race`, native YARA-X `1.20.0`, `BenchmarkSupervisor_SteadyStateOverhead = 168.7 ns/op`) and Docker Debian 12 (`go1.26.11 linux/amd64`, `--cpus=2 --memory=2g`, `CGO_ENABLED=0` `endpoint` build + `CGO_ENABLED=1` `-race` suites); `StorageBudgetBytes = 0`, thresholds, and SQLite `50 MiB` quota remain unchanged (`Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Phase 4 Linux Cgroup CPU Normalization & Governor Integration Decision (`2026-12-09`)**: Audited and hardened `agent/internal/cgroup/` (`cpu.go`, `cpu_test.go`), `agent/internal/governor/provider_linux.go` (`provider_linux_test.go`), and `agent/internal/qualification/cgroup.go` with `CapacityKnown`/`CapacityEstimated`/`CapacityUnknown` fallback classification, validated `GOMAXPROCS` secondary estimation, permission-denied/partial-hierarchy/hybrid v1+v2/extreme-quota handling, and dynamic runtime cgroup re-resolution (`SampleCPU`) without altering public governor APIs or `StorageBudgetBytes = 0`. Verified via Windows & Docker Debian 12 `-count=1` and `-race` suites plus 5 live container empirical checks (quota-only `--cpus=2` `50.26%`/`100.00%`, pinned `50.25%`/`99.88%`, fractional `1.5` `66.97%`/`100.00%`, missing/malformed cgroup fallback confidence & error handling). Finalized Phase 4.3.4 Design 3 (Hybrid coalesced edges + `30s` supervisory ceiling + 4-state `StorageBlocked` independent evaluation) awaiting owner approval. **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**.
- **Phase 4 Constrained Linux Qualification & Opt-In Harness (`2026-12-07`)**: Added opt-in test-only qualification package and CLI (`agent/internal/qualification/*`, `//go:build qualification` `agent/cmd/qualify/main.go`) plus external runtime/audit evidence and design proposals (`PHASE_4_3_4_DESIGN_PROPOSAL.md`, `STORAGE_BUDGET_POLICY_PROPOSAL.md`) without altering production defaults or behavior. Verified Scenario 3 (`15m`, `30,000` events) and Scenario 4 (`5m`, `6,000` events) `100%` local event conservation and `<30 MiB` RSS under `2`-CPU / `2 GiB` cgroup limits while documenting CPU (`58.5%` / `62.0%`) and burst write-I/O exceedances and unresolved Phase 4.3.4/budget/eMMC blockers.
- **Slice 4C, Stage 2 Read-Only Exposure (`2026-12-07`)**: Added read-only central `GET /v1/retention/readiness?tenant_id=<tenant>` (`server/internal/api/retention_readiness.go`, `server/cmd/api/main.go`, `server/internal/config/config.go`; loopback default `127.0.0.1:8081`, `8s` DB query timeout, strict `url.ParseQuery`, `1 MiB` cap, trusted-network-only prior to Phase 9 `mTLS`, calling `Repository.InspectRetentionReadiness` without HTTP dry-run preview or write routes) and synchronous context-aware (`sync.Mutex.TryLock()`, `DefaultRetentionReadinessTimeout = 2s`) pre-close SQLite readiness summary in edge shutdown reports (`agent/internal/resourcereport/types.go`, `shutdown_pipeline.go`, `agent/internal/storage/retention_readiness.go`; scalar-only `DurableStorageSnapshot.RetentionReadiness`, omitted on error with `ReportingErrors` increment). Live retention, compaction, archival, TTL, deletions, rollups, `evidence_snapshot`, and migrations remain unimplemented and unauthorized; zero storage/retention budgets remain disabled (`Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Slice 4C, Stage 1 Implementation (`2026-12-06`)**: Implemented the non-destructive readiness-reporting, capacity-measurement, dry-run compaction preview, and policy/schema reconciliation foundation across edge SQLite (`agent/internal/storage/scan_status_retention.go`, `retention_readiness.go`) and central PostgreSQL (`server/internal/db/retention_readiness.go`) plus focused unit and `-race` tests (`InspectRetentionReadiness*`, `PreviewRetentionCompaction*`, `CentralRetentionPolicyConfig`, `InspectRetentionReadiness`, `PreviewCentralRetention`, `TestSlice4C_*`). All unapproved retention/compaction/rollup/archival/TTL/partitioning policies remain disabled (`Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Slice 3 Implementation (`2026-12-04`)**: Implemented the approved 98-row overflow-ledger design (`telemetry_loss_unattributed_overflow` keyed by `(device_bucket, loss_kind, severity)` with SQL `CHECK` constraints across all loss tables + 1-row `external_loss_sidecar_state`), central `canonicalLossKind` / `canonicalLossSeverity`, active-device binding & `RotateActiveDeviceID` folding to `__GLOBAL_DEVICE_OVERFLOW__` (`device_attribution_lost` vs `source_tenant_attribution_lost`), 49-cell `ExternalLossBridge` overflow preservation + `saturated_overflow_total` routing, single-in-flight SHA-256-verified sidecar crash-idempotency (`SidecarGenerationID`, `BatchSeq`, `BatchID`, `PayloadSHA256`, retired-generation rejection, `.corrupt.<ts>` quarantine), and transactional Go-merging `_v2` legacy migration (`loss_overflow_slice3_test.go` 30 tests; `Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Slice 2 Implementation (`2026-12-03`)**: Implemented SQLite per-sequence disposition ledger (`detection_sequence_states` keyed by `(device_id, stream_generation_id, seq_no)`, compact `detection_sequence_gaps` for `LEGACY_UNRESOLVED` intervals, and `detection_status_watermarks` keyed by `(device_id, stream_generation_id)`), transactional transitions across `Store()` (`PENDING_SCAN` / `NON_SCANNABLE`), `StoreScanStatus()` (identity validation + `SCANNED`), quota pruning (`PRUNED_UNSCANNED` only for unscanned scannable events, never overwriting `SCANNED`/`NON_SCANNABLE`), `MoveToDLQ()` / `RemoveEvent()` preservation, contiguous step-by-step watermark advancement + atomic `<= W` ledger retirement, idempotent restart-safe legacy migration, and threshold-free prefix blockage observability across `InspectSequenceLedger`, `health.StorageStatePrefixBlocked`, and `resourcereport.InspectDurableStorage` (`MaxPendingPrefixWindow = 0` / `MaxExceptionalSequenceRecords = 0` pending owner approval; `detection_scan_status` compaction & raw-event retention remain unimplemented for separate slice; `Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Slice 1 Implementation (`2026-12-03`)**: Implemented durable CSPRNG UUIDv4 `stream_generation_id` in SQLite (`agent_state`, crash-safe `events_v2` upgrade + `UNIQUE(device_id, stream_generation_id, seq_no)`, `dead_letter_queue`, one-time legacy backfill, explicit atomic `ResetStreamGeneration`), `CanonicalEvent` + `schemas/events.json` paired validation, authoritative `ingestion.Engine` `DeviceID` propagation (never `AssetID`), `Forwarder` retry stability & HTTP `409` DLQ handling, and PostgreSQL `003_stream_generation_identity.sql` + `PersistEvent` `SAVEPOINT` conflict quarantine (`stream_generation_conflicts` diagnostics + separate `quarantined_conflict_events` recoverable storage with mandatory production `AES_256_GCM` vs dev-only non-encrypted `RESTRICTED_GZIP` & `REVOKE ALL FROM PUBLIC`, quarantine-before-`XAck` enforcement, Valkey cursor `XAUTOCLAIM` PEL recovery across running workers and different-consumer restarts, sanitized Valkey DLQ `conflict_id` reference, partial unique index `uq_events_device_generation_seq`, `LEGACY_UNATTRIBUTED` backward compatibility, and tenant-isolated `GetQuarantinedConflictEvent`), with CI `Go Test (Migration)` and `Go Test (Live Conflict Quarantine & PEL Recovery)` steps requiring zero skips against PG + Valkey. Windows agent/API/unit tests PASS; PostgreSQL/Valkey live tests skip locally until run against PG+Valkey in CI (`Phase 4 remains OPEN`; `Phase 5 NOT STARTED`).
- **Reconciliation Updates (`test1.6.7`–`test1.6.8`)**: Separated `EXTERNAL_QUEUE_DROP` vs `COLLECTOR_THROTTLED` vs `REJECTED_BEFORE_COMMIT` across `eventqueue` and all collector pipelines (`filesystem`, `inventory`, `process`, `network`, `usb`, `passivenetwork`); added `ATTRIBUTION_DEGRADED` and `EVIDENCE_REFS_SATURATED` live & startup health notifications; measured protected `CRITICAL` scan-status capacity (`140`/`1,000`/`5,000` rows, `~266–385 B/row` w/ 128 B errors), `ACTIVE` evidence-ref capacity (`1,000`/`10,000` rows, `~276 B/row`), full 6-step health idle/restart lifecycle; ran corrected unescaped `go test -count=1 -tags=yara_x ./agent/internal/integration -run '^(TestWorkload_YaraX|TestYaraX_)'` and storage validation checks (`TestStorage_Validation_*`); strengthened `.github/workflows/ci.yml` to run full `-count=1` Go tests with `DATABASE_URL` (`TestMigrations` unskipped + explicit `--- PASS: TestMigrations` assertion), explicit `-tags=yara_x` detection/integration tests, and expanded `-race` suites (`TestPhase3_DetectionPipeline_Stress` unskipped in Full Suite, documented in `-race`) on `ubuntu-latest`; and documented validated Section 13–14 designs & defects (SQL `CHECK`/`device_bucket` overflow bound + Go migration, `(device_id, stream_generation_id)` contiguous-prefix watermark + stream-generation restart/migration/clone-restore/reset lifecycle + crash-atomic `detection_sequence_states` per-sequence disposition ledger w/ `<= W` retirement & owner-approved out-of-prefix bounds + bounded `detection_status_compacted_refs` tombstones + class-separated rollups + separate scan-status ACK for Option D, total byte-bounded `evidence_snapshot` w/ SHA-256 & `source_device_id`, joint `residentBytes` `AcquireArtifactBytes` lease plan, and 12-item Owner Decision Register) awaiting owner approval in `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md`.
- **Key Deliverables**:
  - Durable scan status tracking (`COMPLETE_NO_FINDINGS`, `COMPLETE_WITH_FINDINGS`, `PARTIAL_SCAN_BUDGET_EXCEEDED`, `PARTIAL_SCAN_RULE_TIMEOUT`, `FAILED`) persisted to SQLite `detection_scan_status` (`types.go`, `durable_status.go`, `engine.go`, `sqlite.go`) and surfaced via `Engine.Evaluate` and `endpoint/main.go`.
  - Attempted-rule panic accounting (`RulesEvaluated + RulesSkipped == TotalRules`) with guarded `safeRuleID` across all error/timeout/validation/persistence/panic logging paths and typed timeout classification (`ErrRuleScanTimeout`, `context.DeadlineExceeded`).
  - Reference-counted `eventLockRegistry` keyed by `(tenantID, eventID)` and hardened fd-first `GetArtifactBytes` using typed composite key `artifactCacheKey{tenantID, eventID}` (rejecting incomplete reads/`io.ErrUnexpectedEOF`, concurrent growth/modification, and never caching read failures).
  - Subsequent-rule admission cutoff (`2.5s` `DefaultMaxCumulativeScanDuration`) measuring strictly `rule.Evaluate(ev)` without counting finding persistence; best-effort `2s` `PerRuleScanTimeout` (`yara_rule.go`) to avoid YARA-X 1 Hz single-tick aliasing without claiming a guaranteed hard deadline or minimum floor.
  - SQLite quota-enforcement fix (`agent/internal/storage/sqlite.go`): `auto_vacuum = INCREMENTAL` on new DBs before table creation + guarded legacy `VACUUM` migration (`integrity_check` + busy-WAL abort + crash-safe retry), non-destructive compaction before delete, reusable freelist check, busy-WAL abort (`0` deletes), bounded stall termination, transactional `PENDING`-only batch `DELETE` + `dropped_*` accounting (`pruneQuotaBatchLocked`), bounded-overshoot regression (`TestStorage_QuotaEnforcement_MaxOvershootBoundedUnderRepeatedWrites`), and clean single-DB `BenchmarkPhase4_StorageCombined` reconciliation (`firstPruneAt=47,500`, `dropped=6,500`, `retained events=41,000`, `statuses=47,500`).
  - Policy decision doc `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md` (status-retention Options A/B/C with transactional watermarked rollups + protected saturation rules, 50 MiB combined capacity model, `AcquireArtifactBytes` status confirmation as proposed-only, and YARA-X bundle timeout-abort vs conventional isolation experiment) awaiting owner approval before implementing numerical thresholds.

## Phase 4 Independent Audit Remediation & YARA-X Resource Bounding (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Milestone Status**: Phase 4 remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5.
- **Key Deliverables**:
  - Governor adaptation state-ordering race eliminated in `agent/internal/governor/adaptation.go` using dual-mutex serialization and deduplication; verified with deterministic concurrent registration/transition tests under `-race`.
  - YARA-X artifact reading amplification eliminated via event-scoped cache (`agent/internal/detection/artifact_cache.go`); verified that 64 loaded rules scanning a 5 MB artifact perform exactly 1 disk read and 63 cache hits.
  - Cumulative scan duration budget (`DefaultMaxCumulativeScanDuration = 2.5s`) added to `Engine.Evaluate` with per-rule scanner timeout (1.0s) and immediate `scanner.Destroy()` deallocation.
  - Native compiler bounded with `EnableIncludes(false)`, `ErrorOnSlowPattern(true)`, and `ErrorOnSlowLoop(true)` in `NewYaraRule`.
  - CGO non-preemption boundary documented; compilation timeout wait deadline verified.
  - Trust boundary clarified (SHA-256 integrity vs Phase 9 PKI publisher authentication); directory symlink rejection enforced.
  - Linux shell scripts (`scripts/verify-linux.sh`, `tools/validate_linux_usb.sh`, `tools/build_linux_usbvalidator.sh`) normalized to LF with `*.sh text eol=lf` in `.gitattributes`; syntax verified via `bash -n`.
  - Endpoint runtime governor integration clarified in comments and logs; `StorageBudgetBytes: 0` gate preserved.
  - Full Phase 4 test suite passing with race detector (`-race`) and native `libyara_x_capi` 1.20.0.

## Phase 4 Native YARA-X Verification, Governor Race Analysis & Storage Budget Calibration (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Milestone Status**: Phase 4 remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5.
- **Key Deliverables**:
  - Native YARA-X compilation and end-to-end execution verified under MSYS2 MinGW-w64 toolchain (GCC 16.1.0) with native `libyara_x_capi` 1.20.0 (`TestLoadDynamicRules_EndToEndNativeExecution` and component workloads passing).
  - CGO race detector verified on Governor, EventQueue, Integration, and Native YARA-X workloads with 0 data races.
  - Strict hex decoding added to manifest validator; lock scope refined in `AdaptationManager.Register`.
  - Docker Desktop Service (`com.docker.service`) stopped blocker documented with clear Windows resolution steps.
  - Workstation measurements evaluated under the anti-extrapolation rule and classified as preliminary measurements only.
  - Proposed 100 MiB defensible storage budget policy prepared for review; `StorageBudgetBytes: 0` preserved in production.

## Phase 4 Dynamic YARA-X Rule Loader & Safe Resource Governor Adaptation (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Milestone Status**: Phase 4 remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5.
- **Key Deliverables**:
  - Manifest-backed YARA-X rule loader (`-rules-dir`, `manifest.json`, SHA-256 integrity, path sandboxing, CGO/non-CGO portability, degraded compilation error isolation, and CLI flag precedence over `agent.json:rules_dir`). Built-in `RealIOCExecRule` permanently preserved.
  - Safe resource governor adaptation (`AdaptationManager` connecting `governor.Transition` to non-critical collectors: `filesystem` and `inventory` throttled in `RESOURCE-SAVER` and suspended in `EMERGENCY`). Safety-critical collectors (`process`, `network`, `usb`) remain 100% active.
  - Comprehensive unit test suites added for manifest validation, rule loading, governor adaptation, and collector throttling/recovery.

## Phase 4 Linux Runtime Verification & Harness Qualification Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Milestone Status**: Phase 4 remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5.
- **Key Deliverables**:
  - Hardened Linux verification harness `scripts/verify-linux.sh` with exclusive run directory creation, source stability validation, explicit timeouts (`-count=1`), commands log, full execution transcript, and PASS/FAIL/BLOCKED accounting.
  - Native Linux subsystem execution validated in WSL2 Ubuntu (Go 1.26.0): Core Storage, EventQueue, Governor, ResourceReport, Forwarder, Ingestion, Delivery Boundaries, Crash Subprocesses, and Diagnostic Retention all PASS.
  - Native Linux endpoint binary build verified with `go version -m` metadata capture; 2-second bounded harmless monitoring run verified with valid measurement report generation (`linux_smoke_report.json`).
  - CGO race detector verified on non-CGO core packages under GCC 15.2.0. Native YARA-X library and workload suites marked BLOCKED in local WSL (compiled in Linux CI).
  - Preserved historical cached partial Linux evidence and imported fresh run under `docs/evidence/phase4/runs/linux_20261110_103917_57a49bd0/`.
- **Next Milestone**: Prepare the bounded opt-in endpoint YARA-X rule-loading design (`--rules-dir`) for review (without implementing before review).

## Phase 4 Correctness-Remediation Checkpoint (2026-11-01)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - Authoritative endpoint identity anchored strictly in SQLite `agent_state`, verified across missing, conflicting, and corrupt legacy identity files across multiple boots.
  - Deterministic UTC clock seam and parameterized retry queries in SQLite storage; fake retry database manipulation removed from integration tests.
  - Store and DLQ duplicate integrity checks executed prior to quota pruning or failure.
  - Dashboard read contract repaired with configurable API base, encoded tenant query parameters, visible error handling, and clean OxLint verification.
  - Unified verification script `scripts/verify-phase4.ps1` added with explicit blocked-dependency accounting.
- **Milestone Status**: Phase 4 acceptance remains **OPEN** pending low-spec hardware benchmarks, authoritative storage budget policy, real detection workloads, and safe resource adaptation.

## Phase 4 Measurement-Readiness Checkpoint (2026-11-01)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - Audited and accounted for 7 measurement capabilities (bounded measurement runner in endpoint, global shutdown drain deadline, bounded forwarder response reads, missing standalone binaries and empirical datasets).
  - Clarified and resolved sampling semantics: periodic background ticker removal justified under Architecture Rules 1 & 4; on-demand startup step primed without continuous background polling; bounded measurement mode provided via `-measure-duration`.
  - Implemented and verified dashboard tenant request isolation via `queryGenRef` and `AbortController` cancellation, preventing delayed responses from overwriting current tenant state.
  - Specified storage budget contract distinguishing SQLite soft quota, total persistence footprint, reserved headroom, physical free-disk observations, and future hard enforcement.
  - Specified real detection workload (`RealIOCExecRule`, `LOCAL-IOC-EXEC-001`, `v1.0`), evaluated inputs, artifact bounds, and harmless fixture, distinguishing from native YARA-X rules.
- **Milestone Status**: Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Representative low-spec hardware benchmarks, queue-age/recovery instrumentation, and safe priority adaptation remain open.

## Phase 4 Bounded Measurement Reports & Workload Demonstration Checkpoint (2026-11-01)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - Implemented `agent/internal/resourcereport` providing opt-in machine-readable JSON reports, duration/interval validation, sample and output byte bounds, exclusive creation (`O_EXCL`), persistence file conflict rejection, watched path exclusion, and null preservation for unmeasured metrics.
  - Implemented `resourcereport.ShutdownCoordinator` guaranteeing a single shared shutdown path across measurement timer expiry and OS signals, starting the single global 10-second drain deadline exactly once.
  - Implemented production-path integration test `agent/internal/integration/workload_demonstration_test.go` demonstrating harmless bounded event ingestion, synchronous evaluation of `RealIOCExecRule` (`LOCAL-IOC-EXEC-001`), derived finding generation with deterministic UUIDv5, explicit evidence event ID linkage, and durable SQLite presence after clean shutdown.
  - Demonstrated endpoint execution producing a bounded Windows developer-host smoke-run report (`windows_smoke_report.json`), and documented the platform mismatch between live Windows process monitoring and the Linux fixture path.
  - Extracted shared request execution logic `fetchTenantData` in `dashboard/src/tenant_query.ts`, tested directly in `dashboard/src/request_isolation.test.mjs`.
- **Milestone Status**: Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

## Phase 4.4 Measurement Finalization, Backpressure Semantics & Ingestion-Outcome Reconciliation Checkpoint (2026-11-05)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Unified Production Shutdown (`resourcereport.ExecuteShutdown`)**: Shared single authoritative shutdown implementation between `endpoint/main.go` and integration tests. Stops collectors, closes queue, waits for ingestion drain, stops forwarder, joins measurement runner (`MeasureJoin`), checks global drain deadline timer, inspects durable storage before DB close, finalizes report with point-in-time accounting, and closes SQLite. Collector, forwarder, runner, report, and DB errors are captured, modify `ShutdownOutcome` with `_WITH_ERRORS`, and propagate to process exit status (`os.Exit(1)`).
  - **Ingestion-Outcome Reconciliation**: Explicitly named and scoped the accounting equation:
    $$\text{IngestedTotal} = \text{CommittedTotal} + \text{FailedBeforeCommitTotal} + \text{RecoveredDLQTotal} + \text{SpilledDiskTotal} + \text{DroppedTotal}$$
    Enforces local ingestion-outcome reconciliation (protected with mutex snapshotting against atomic skew). Strictly not labeled end-to-end reconciliation or proof of zero loss.
  - **Accepted HTTP Responses Accounting**: `HTTPAcceptedTotal` in `ForwarderAccounting` defined strictly as total accepted HTTP responses (HTTP 202) received, including repeats/retries caused by local deletion failures or network retries. Does not claim unique-event delivery.
  - **Explicit Durable Storage Inventory**: Distinguished source telemetry from derived detection findings, pending events from DLQ, and startup backlog. Unsupported metrics (retention pruning) remain explicitly `null`.
  - **Instrumented Enqueue & Deterministic Backpressure**: Replaced inferred channel counting with instrumented `Enqueue(ctx, ev)` and `TryEnqueue(ev)` on `agent/internal/eventqueue`. Handles multiple concurrent blocked producers and context cancellation via FIFO waiter queue with zero data races. Tested under full-queue pressure, 10 concurrent producers, and cancellation under 64-bit UCRT64 CGO race detector.
  - **Queued Event Drain Regression**: Updated `agent/internal/integration/queued_drain_report_test.go` to hold ingestion behind an explicit barrier (`cfg.BeforeProcess`), buffer 20 events in memory, trigger actual measurement expiry via `RunMeasurementRunner` duration timer, release ingestion barrier, execute shared `ExecuteShutdown`, and verify durable SQLite commitment and report accounting without duplicating shutdown code.
  - **Verification**: `scripts/verify-phase4.ps1 -Race -NativeDetection` 9/9 PASS, dashboard request isolation tests PASS, native endpoint build PASS.

## Phase 4 Queue Memory Bounding, Production Metric Scoping & Truthful DB Close Checkpoint (2026-11-05)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Bounded Queue Memory & Mixed-API Saturation**: Added `maxWaiters int` to `EventQueue` (defaulting to `capacity`). Submissions beyond `maxWaiters` fail with `ErrQueueAtCapacity`. Total queue-owned memory strictly bounded by `capacity + maxWaiters + 1`. Resolved mixed channel/direct-API saturation so that submitting via `In()` on full ring and waiters does NOT drop events or terminate the queue on `ErrQueueAtCapacity`. Repaired `Close()` so closing while the adapter is blocked unblocks all pending waiters with `ErrQueueClosed` and unblocks the adapter without deadlock while preserving accepted ring items for draining.
  - **Production Metric Scoping**: Scoped `AdapterBlockedEnqueueAttemptsTotal` (and aliases) to input adapter waits against the queue rather than an exact count of all concurrent OS collectors waiting on the Go channel rendezvous. Tested sustained saturation, concurrent producers, cancellation, and close with pending submissions.
  - **Truthful Report Finalization**: Durable storage inventory captured before DB close, DB close executed and captured, report finalized after DB close incorporating DB close results into `ShutdownOutcome` on disk (`<OUTCOME>_WITH_ERRORS: storage close: ...`). Verified simulated close failure produces both a failed report outcome on disk and a non-zero exit code (`os.Exit(1)`).
  - **Verification**: `scripts/verify-phase4.ps1 -Race -NativeDetection` 9/9 PASS, dashboard lint & build PASS, native endpoint and server API build PASS.
## Phase 4 Bounded Windows Workload Measurement Evidence Checkpoint (2026-11-05)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Automated Workload Report Suite (`agent/internal/integration/workload_reports_test.go`)**: Built end-to-end integration suite running the compiled production endpoint binary (`endpoint.exe`) as an isolated external process under four operational scenarios:
    1. **Idle (`windows-smoke-idle`)**: Bounded 3s run, 1s interval. 2 baseline startup events (inventory, network) ingested, committed, and forwarded cleanly. RSS 21.9 MB, CPU ~0.19%, queue depth 0, 0 dropped.
    2. **Sustained (`windows-smoke-sustained`)**: Bounded 4s run, 1s interval. Sustained 200ms file creation stream generating 26 total events. All 26 ingested, committed to SQLite, forwarded (HTTP 202 accepted), and transactionally removed. RSS 23.4 MB, WAL 1.27 MB, IO 362-453 KB/s.
    3. **Burst (`windows-smoke-burst`)**: Bounded 4s run, 1s interval. Rapid burst of 35 files generating 72 total events. All 72 ingested, committed to SQLite, forwarded, and removed without queue overflow or data loss. Peak RSS 25.78 MB, peak WAL 3.73 MB, peak write IO 3.68 MB/s.
    4. **Offline & Real Retry Recovery (`windows-smoke-offline` / `windows-smoke-reconnect`)**: 2-phase lifecycle on identical database:
       - *Offline*: 3s run against unreachable port (`http://127.0.0.1:54321`), 22 events ingested and durably committed to SQLite `state = 'PENDING'`. Forwarder attempted 22 and retried with exponential backoff (`next_attempt_at`). HTTP accepted: 0. Retained pending: 22.
       - *Real Retry Reconnect*: Server online, same DB reopened without SQL alteration, 22 initial backlog detected. Ran natively for 22s allowing the 10s–19s exponential backoff window to naturally expire. Forwarder drained all 22 backlog + 2 startup events = 24 accepted via HTTP 202, local removed: 24, remaining pending in SQLite: 0.
  - **Evidence Artifacts & Comprehensive Analysis**: Stored raw report JSON files in `docs/evidence/phase4/` and compiled complete comparative analysis in `docs/evidence/phase4/windows_workload_evidence.md`.
  - **Developer-Host Smoke Evidence Disclaimer**: Explicitly documented that developer-workstation measurements do NOT substitute for low-spec qualification. Resource governor thresholds remain observational and uncalibrated. Phase 4 remains open; Phase 5 not begun.

## Phase 4 Retry Evidence Validity, Fresh Binary Provenance & Adapter-Held Event Preservation Checkpoint (2026-11-05)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Preserve Adapter-Held Events During Close**: Removed `closeAbortedAdapter`. Once an event is sent to `In()`, the adapter preserves it for admission into the ring buffer as soon as capacity frees during drain. All accepted events drain via `Out()` in exact FIFO order. Queue-retained memory strictly bounded by $\le \text{capacity} + \text{maxWaiters} + 1$. Added deterministic barrier regressions with zero data races.
  - **Fresh Binary Provenance**: Subprocess tests compile fresh `endpoint.exe` directly into `t.TempDir()`, inspect `vcs.revision` and `vcs.modified` via `go version -m`, and validate against git state. Never reuses repository-root binary.
  - **Real Retry Recovery & Mock Receiver**: Removed fake SQL that cleared retry deadlines. Preserved natural backoff timestamps across shutdown and restart. 22-second reconnect run verified natural deadline expiration, mock HTTP 202 acknowledgement, and local SQLite removal. Documented mock receiver boundary and harmless rule match scope.
  - **Verification**: `scripts/verify-phase4.ps1 -Race -NativeDetection` 9/9 PASS.
- **Milestone Status**: Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

## Phase 4 Measurement Evidence Provenance, Report Preservation & Subprocess Bounds Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Subprocess Execution Bounding**: Corrected documentation that prematurely claimed all commands were bounded. Applied explicit timeout contexts to all external commands (`git rev-parse HEAD` 5s, `git status` 5s, `go build` 90s, `go version -m` 10s, `endpoint.exe` scenarios 13s–37s) via `ExecCommandWithTimeout` with captured diagnostics and clear timeout reporting.
  - **Toolchain Provenance & Binary Hashing**: Implemented `ParseBinaryProvenanceOutput` handling Windows and POSIX absolute executable paths and strictly requiring `toolchain`, `revision`, and `vcs.modified` presence. Computed binary SHA-256 (`ComputeFileSHA256`) and recorded in `provenance.json`.
  - **Historical Preservation & Run Isolation**: Recovered original reports from commits `d6fd8bd` and `5cbe40b` into dedicated `docs/evidence/phase4/historical/` directories. Generated new evidence exclusively (`WriteEvidenceExclusive`) into a unique run directory (`docs/evidence/phase4/runs/run_20261110_054251_8240a569/`) alongside `commands.log` and `provenance.json`.
  - **Committed Clean Baseline Verification**: Verified binary provenance against clean committed source (`dirty: false`, commit `8240a56...`). Validated every scenario report manifest against binary provenance.
  - **Truthful Degraded Measurement Accounting**: Explicitly documented why samples report `degraded_samples = total_samples` (raw signals fully available; storage pressure evaluation intentionally blocked at `StorageBudgetBytes: 0` pending authoritative policy).
  - **Verification**: 9/9 PASS on `verify-phase4.ps1 -Race -NativeDetection`, 5/5 PASS on provenance unit tests, 4/4 PASS on Windows measurement workload suite.
- **Milestone Status**: Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

## Phase 4 Evidence Export Protection, Source Stability Boundaries & Diagnostic Capture Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Overwrite Path Elimination**: Removed automatic canonical-report overwriting in `workload_reports_test.go`. Evidence exports exclusively via `ExportEvidenceRun` into unique run directories. External `EVIDENCE_EXPORT_DIR` causes zero writes into the repository. All export/write/close errors are strictly checked and propagated. Added regression `TestExportEvidenceRun_RefusesOverwriteAndPreservesUnrelatedFiles`.
  - **Source Stability Boundaries**: Implemented `CheckSourceBoundary` across `pre-compilation`, `post-compilation`, and `post-workload` boundaries. Requires clean committed checkout (`dirty: false`) for qualification evidence. Fails visibly if revision changes or working tree becomes dirty, refusing export without modifying or cleaning working tree. Disclosed boundary-consistency semantics. Added regression `TestCheckSourceBoundary_ValidAndRecordsStatus`.
  - **Subprocess Diagnostics & Truthful Outcomes**: Unified all subprocess execution under `ManagedSubprocess` and `RunBoundedCommand`. Bounded stdout/stderr capture (256 KB) with `[OUTPUT TRUNCATED]` tagging. `ExitCode` is typed `*int` and set to `nil` when a process never starts (no invented exit codes). Wrapped `*exec.ExitError` exit codes extracted via `errors.As`. Distinguishes `SUCCESS`, `NONZERO_EXIT`, `TIMEOUT`, `CANCELLED`, and `LAUNCH_FAILURE`. Added 5 focused subprocess regressions.
  - **Raw Evidence Reconciliation**: Reconciled documentation and summary tables with exact raw JSON evidence from clean run `run_20261110_054251_8240a569` (5 sustained samples, 12 reconnect samples, exact memory/storage/IO metrics, and timer boundary variation explanation).
- **Milestone Status**: Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.
- **Next Bounded Implementation Task**: Execute equivalent Linux CI race & native workload evidence collection and plan representative low-spec qualification.

## Phase 4 Remaining Qualification Gates & Delivery Failure Boundary Validation Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Degraded Resource Samples Investigation**: Verified why all 25 reported samples across Windows workload profiles report `sampling_error: storage budget is unconfigured or unresolved`. Traced root cause to `StorageBudgetBytes: 0` in `endpoint/main.go`. Proved all hardware and OS counters (CPU, RSS, storage file sizes, write I/O rate, queue depth/saturation) are valid direct OS measurements; storage pressure is intentionally blocked pending authoritative policy. Documented in `docs/evidence/phase4/degraded_samples_investigation.md`.
  - **Realistic YARA-X Detection Workload**: Implemented `TestWorkload_YaraX_PositiveVersusHarmlessDetection` in `agent/internal/integration/workload_detection_yarax_test.go` with native `libyara_x_capi`. Compared 30 harmless events (25.2 ms, 425 µs avg latency, 0 findings) against 30 positive detection events (35.5 ms, 868 µs avg latency, exactly 30 derived findings with deterministic UUIDv5 identities). Verified 2.03x storage amplification and zero event loss. Passes with `-race`.
  - **Delivery Failure Boundary Validation**: Added comprehensive test suite `TestDeliveryBoundary_*` in `agent/internal/integration/delivery_boundaries_test.go` covering 7 failure modes: receiver unavailable, receiver reconnecting, upload timeout, duplicate ack/retry, agent restart with pending events, abrupt process termination during forwarding, and ack without durable receiver persistence. Added `SetHTTPTimeout` on `Forwarder`. Formally documented delivery guarantees and architectural boundaries in `docs/architecture/DELIVERY_GUARANTEES.md`.
  - **Target Low-Spec Hardware Acceptance Criteria**: Defined quantitative acceptance criteria for 2 vCPU / 2-4 GB RAM / eMMC OT edge gateways (steady-state CPU $\le 5\%$, burst CPU $\le 20\%$, RSS $\le 100 \text{ MB}$, write I/O $\le 500 \text{ KB/s}$, queue saturation $< 50\%$, detection latency $\le 50 \text{ ms}$, zero event loss). Enforced anti-extrapolation rule: workstation results must NOT be extrapolated to qualify field hardware. Documented in `docs/evidence/phase4/low_spec_acceptance_criteria.md`.
  - **Linux Platform Differences & CI Validation**: Documented mechanics differences across subprocess lifecycle, mandatory vs advisory file locking, clock resolution, SQLite WAL shared memory, and event ingestion (ReadDirectoryChangesW vs inotify). Enforced anti-inference rule. Documented in `docs/evidence/phase4/linux_platform_differences.md`.
- **Milestone Decision**: **`PHASE 4 PARTIAL — REMAINING QUALIFICATION GAPS`**
  - Rationale: While algorithmic correctness, memory bounds, delivery failure boundaries, and YARA-X detection pipelines are proven, qualification on representative physical low-spec hardware and Linux runtime qualification remain open. Phase 4 remains **OPEN**; Phase 5 has not begun.

## Phase 4 Qualification Test Assertions, Crash-Test Claims & Failed-Run Evidence Retention Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Latency Statistics & Nearest-Rank Percentiles**: Replaced ad-hoc percentile estimates in `workload_detection_yarax_test.go` with Nearest-Rank method ($\lceil P \times N \rceil - 1$) on an isolated sorted copy via `CalculateLatencySummary`. Handles empty and single-element samples. Verified via `TestLatencyPercentiles_UnsortedAndEdgeCases` with deliberately unsorted inputs. Separates pure scanner duration (`yaraRule.Evaluate`) from total finding persistence (`detEngine.Evaluate` + SQLite insert). Emits machine-readable component JSON evidence. Explicitly notes Go runtime heap vs native CGO memory boundary.
  - **Finding Identity & Causal Linkage**: Deserialized stored finding payloads from SQLite `events`, asserting rule ID (`YARA-OT-MALWARE-001`), version (`1.0`), severity (`CRITICAL`), category (`detection/finding`), and source (`local_detection`). Enforces exact bijective 1-to-1 linkage in `Metadata["evidence_event_ids"]` matching positive source events, verifies deterministic UUIDv5 generation, proves 0 false findings on harmless inputs, verifies `rows.Err()`, and re-asserts all findings after storage close and independent database reopen.
  - **Truthful Subprocess Crash Coverage**: Re-labeled graceful restart (`TestDeliveryBoundary_GracefulRestartWithPendingSQLiteEvents`) and rollback (`TestDeliveryBoundary_StorageTransactionRollbackDurability`) tests. Implemented bounded child-process crash regressions via `cmd.Process.Kill()`:
    - `TestCrashBoundary_SubprocessStorageCrash_ProcessTermination`: child process terminated after SQLite commit; restarts and verifies all events recovered in `PENDING` state.
    - `TestCrashBoundary_SubprocessUncommittedDelete_ProcessTermination`: child terminated during uncommitted DELETE transaction; verifies transaction rolled back and event preserved.
    - `TestCrashBoundary_SubprocessForwarder_ProcessTermination`: child terminated while forwarder request is in-flight; verifies event was not prematurely removed from SQLite.
    - Explicitly removed unsupported physical power-loss claims, documenting the boundary between software process termination and hardware disk-cache flush barriers.
  - **Detection Evidence Scoping & Blocker Analysis**: Authored `docs/evidence/phase4/detection_evidence_scoping.md` documenting that YARA-X tests are component integration tests bypassing collectors and eventqueue. Identified concrete blocker in `agent/cmd/endpoint/main.go` (hardcoded `RealIOCExecRule` without dynamic `.yar` compilation) and outlined smallest design change (`RulesDir` in config and CLI flag).
  - **Persistent Diagnostics Retention**: Implemented `RunDiagnosticManager` in `provenance_helpers.go` exporting `diagnostic_manifest.json`, `commands.log` (via `FormatCommandsLog`), and partial reports to `docs/evidence/phase4/diagnostics/` labeled `FAILED` or `INVALID`. Wired into `workload_reports_test.go` across all boundary checks and scenarios. Tested via `TestDiagnosticRetention_FailedAndInvalidRuns` using child helper processes.
  - **Loss & Delivery Claims Clarification**: Updated `docs/architecture/DELIVERY_GUARANTEES.md` with complete equation $\text{Ingested} = \text{Committed} + \text{FailedBeforeCommit} + \text{RecoveredDLQ} + \text{SpilledDisk} + \text{Dropped}$, collector admission boundaries, power-loss limitation notes, and wall-clock vs injected-clock distinctions. Updated `docs/evidence/phase4/low_spec_acceptance_criteria.md` re-labeling criteria as Proposed Acceptance Criteria with documented industrial engineering rationale and resolved conflicting limits.
  - **Verification**: 9/9 PASS on `verify-phase4.ps1 -Race -NativeDetection`, zero vet warnings, successful native `endpoint.exe` build.
- **Milestone Decision**: **`PHASE 4 PARTIAL — REMAINING QUALIFICATION GAPS`**
  - Rationale: While all qualification assertions, crash regressions, diagnostics retention, and delivery boundary specifications are complete, qualification on representative physical low-spec hardware and Linux runtime qualification remain open. Phase 4 remains **OPEN**; Phase 5 has not begun.

## Phase 4 Platform Test Compilation Separation, Strict YARA-X Provenance, Bounded Crash Output & Cleanup Survival Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Key Changes**:
  - **Platform-Specific Compilation Separation**: Moved platform-dependent unreadable-file fixtures from `provenance_test.go` into `provenance_windows_test.go` (`//go:build windows`, Win32 exclusive lock) and `provenance_unix_test.go` (`//go:build !windows`, broken symlink deterministic under root). Verified that shared integration tests cross-compile to Linux cleanly (`GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c ./agent/internal/integration`) without undefined Windows `syscall` symbols. Cross-compilation is labeled as compilation evidence only; Linux runtime execution gate remains explicitly marked `BLOCKED` without a native Linux runner.
  - **Strict YARA-X Component Evidence Provenance**: Added dual-boundary source verification (`preCheck` and `postCheck`) via `CheckSourceBoundary` in `workload_detection_yarax_test.go`. Enforces clean committed checkout (`dirty: false`) for qualification evidence export; fails visibly and invalidates run if revision changes or working tree is dirty. Evaluates all assertions (Phases A–E, finding identity, reopen durability, performance invariants) before evidence export. Preserves historical dirty smoke run `yarax_20261110_090634`. Exported clean evidence from commit `b31da96` to `docs/evidence/phase4/runs/yarax_20261110_093542_b31da96c/yarax_component_evidence.json` with `dirty: false` and full nearest-rank latency percentiles.
  - **Bounded Crash Subprocess Output**: Replaced unbounded `*bytes.Buffer` in `ManagedCrashProcess` (`delivery_boundaries_test.go`) with thread-safe `*boundedBuffer` (64 KB stream limit). Added `noisy_child` subprocess mode and regression test `TestCrashBoundary_NoisyChildProcess_BoundedOutputAndReap` proving output capping, `Truncated() == true`, `[OUTPUT TRUNCATED]` tagging, and 5s reap deadline completion. Distinguishes expected forced termination (`Process.Kill`) from reap timeout.
  - **Component Evidence Cleanup Survival**: Defined typed `YaraXComponentEvidence` and `ExportYaraXComponentEvidence`. Updated `TestWorkload_YaraX_ComponentEvidenceExport` to use an isolated subtest staging in `subT.TempDir()` and exporting to a parent persistent directory. Asserts staging artifacts are wiped on cleanup, exported evidence remains readable/complete with full provenance/timing fields without dummy JSON substitutes, repeated export strictly refuses overwrite, and target write failures are safely propagated.
  - **Strengthened Mandatory Verification**: Updated `scripts/verify-phase4.ps1` to detect Go's `[no tests to run]` output, treat unexecuted suites as failures, check Linux cross-compilation, truthfully mark Linux runtime execution gate as `BLOCKED`, and identify CGO-disabled omission of native tests. Full verification transcript recorded in `docs/evidence/phase4/verification_latest.txt` (13/13 runnable checks PASS, 1 BLOCKED dependency).
- **Milestone Decision**: **`PHASE 4 PARTIAL — REMAINING QUALIFICATION GAPS`**
  - Rationale: Test compilation, component evidence provenance, crash output bounding, and cleanup survival are verified. Phase 4 remains **OPEN**; endpoint dynamic rule loading (`--rules-dir`) and target low-spec physical hardware qualification remain subsequent tasks. Phase 5 has not begun.

## Phase 4 Evidence Preservation, Telemetry-Loss Accounting, Health Visibility, Unified Scan-Status Quota & Migration Preflight (2026-11-30)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion` (`test1.6.5`, uncommitted; Phase 4 **OPEN**, Phase 5 **NOT STARTED**).
- **Key Changes**:
  - **Evidence Dependency & Loss Visibility**: Added `finding_evidence_refs` and `telemetry_loss_ranges` (`maxLossRangeRows = 256` with saturation folding), tracking pruned evidence/findings and pre-commit `STORAGE_EMERGENCY` rejections without mutating unapproved severity priorities; excluded HTTP 202 `RemoveEvent` from loss metrics. Audited & compared Options A/B/C in `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md`.
  - **Storage Health Signaling**: Wired `health.Notifier` (`NORMAL`, `PRUNING`, `RECOVERED`, `EMERGENCY`, `REJECTED_BEFORE_COMMIT`, `EVIDENCE_LOSS`) dispatched strictly post-unlock with `90%` recovery hysteresis, anti-flooding, and explicit `DeliveryFailures()` tracking.
  - **Unified Quota & Preflight Safety**: Added `interfaces.ScanStatusStore` so `RecordDurableScanStatus` flows through `SQLiteStorage.StoreScanStatus` (`s.mu` + `enforceQuotaLocked`), and hardened legacy `auto_vacuum` migration with busy-WAL (`ErrMigrationBusyWAL`) + `2x + 1 MiB` disk-space (`ErrMigrationInsufficientSpace`) preflight preserving intact DBs for safe retry.

## Phase 4 Final Loss-Accounting, Evidence-Lifecycle & Migration Corrections (2026-12-02)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion` (`test1.6.6`, uncommitted; Phase 4 **OPEN**, Phase 5 **NOT STARTED**).
- **Key Changes**:
  - **Transactional Rejected Dedup & Attribution-Preserving Saturation**: Added durable `telemetry_rejected_events` (256-entry window), removed `<SATURATED_MULTIPLE>` via bounded `telemetry_loss_attribution_rollups` + explicit `telemetry_loss_unattributed_overflow` (`attribution_degraded`), and wired `ExternalLossBridge` from `EventQueue` & `filesystem.Collector` overflow paths with restart sidecar reconciliation.
  - **Evidence Lifecycle, Health Startup & Migration Preflight**: Completed `finding_evidence_refs` DLQ/ACK/tenant-isolated transitions & 256-row terminal ref compaction; eliminated health error-log flooding and wired startup persisted `PRUNING`/`EMERGENCY` signals; aligned `preflight` temp dir resolution with Windows `GetTempPathW` / Unix VFS search order and `PRAGMA temp_store = FILE` during `VACUUM`.



