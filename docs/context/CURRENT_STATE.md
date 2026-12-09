# Current State

- **Current Branch / HEAD**: `feature/phase-4-rules-governor-completion` at `b1eb022e809aa33379957a5ab3d06cb9b79c61e7` (uncommitted Phase 4.3.4 production governor supervisor, independent dimension evaluation, 4-state `StorageBlocked`, CPU confidence propagation, Linux cgroup normalization, and opt-in qualification harness).

## Phase 4.3.4 — Production Resource Governor Integration (2026-12-09)
- **Status**: Implemented **Design 3** production runtime resource governor integration (`agent/internal/governor/supervisor.go`, `governor.go`, `coordinator.go`, `provider.go`, `provider_linux.go`, `provider_windows.go`, `sqlite_provider.go`, `metrics.go`, `agent/internal/cgroup/cpu.go`, `agent/internal/eventqueue/queue.go`, `agent/internal/forwarder/forwarder.go`, `agent/internal/resourcereport/shutdown_pipeline.go`, `agent/cmd/endpoint/main.go`). **Phase 4 remains OPEN**, **Phase 4.3.4 remains PARTIAL / ACCEPTANCE BLOCKERS** (hardware & threshold owner gates open), **Phase 5 NOT STARTED**, **`StorageBudgetBytes = 0`**, **`SQLiteStorage.quotaBytes = 50 MiB`**, and existing CPU/memory/queue thresholds remain unchanged.
- **CPU Confidence Propagation & Provenance (`agent/internal/cgroup/cpu.go`, `agent/internal/governor/`)**:
  - Updated `validateGOMAXPROCSFallback` `EstimateReason` (`cpu.go`) so runtime `GOMAXPROCS < hostAffinity` fallback explicitly reports `"origin unverified"` without claiming unverified container-cgroup provenance.
  - Added optional `CPUCapacityProvider` (`LastCPUCapacity() CPUCapacityMetadata`) implemented on `linuxProvider` and forwarded through `sqliteResourceProvider`; propagated `CPUConfidence` (`known`/`estimated`/`unknown`), `CPUAuthoritative`, `CPUCapacityCores`, and `CPUCapacitySource` into `StepResult` and `MetricsSnapshot`.
  - Updated `Governor.EvaluateDimensions` (`sync.RWMutex`-guarded state with `onTransition` dispatched strictly outside `mu`) so: `CapacityKnown` & `CapacityEstimated` evaluate and recover cleanly (`CapacityEstimated` marked non-authoritative), `CapacityUnknown` blocks premature downward CPU recovery without generating false `StateEmergency` from `StateNormal`, `NaN`/`Inf` CPU samples are sanitized away without false emergency transitions, and post-baseline runtime `SampleCPU` errors preserve the `StateEmergency` fail-safe.
- **Four-State `StorageBlocked` & Independent Dimension Evaluation (`governor.go`, `coordinator.go`, `provider.go`, `provider_linux.go`, `provider_windows.go`, `sqlite_provider.go`)**:
  - Classified storage readiness cleanly into `UNCONFIGURED` (`StorageBudgetBytes == 0`), `UNAVAILABLE` (`!Valid`, `err == nil`), `MALFORMED_METADATA` (`ErrMalformedStorageMetadata`), `MEASUREMENT_ERROR` (transient OS runtime error), and `HEALTHY_EVALUATED`.
  - Removed the `StorageBudgetBytes == 0` short-circuit so `CPU`, `Memory`, and `Queue` govern and recover independently via `EvaluateDimensions` while `UNCONFIGURED`/`UNAVAILABLE`/`MALFORMED_METADATA`/`MEASUREMENT_ERROR` never fabricate zero or `NaN` false emergencies (and non-unconfigured failures block premature clearing of prior storage elevation).
- **Design 3 Endpoint-Owned Supervisor & Lock-Free Producers (`supervisor.go`, `queue.go`, `forwarder.go`, `shutdown_pipeline.go`, `endpoint/main.go`)**:
  - Implemented `governor.Supervisor`: capacity-`1` coalesced `notifyCh`, `O(1)` lock-free `TryTrigger`, `10s` normal cooldown, `2s` emergency bypass w/ bounded single `urgentRetryTimer` for sub-`2s` repeated urgent signals, resettable `30s` supervisory ceiling timer (`DefaultSupervisorCeilingInterval`), and one-shot `30s` downward recovery timer when elevated (`!= NORMAL`).
  - Wired `EventQueue.SetPressureHook` (edge-triggered `>=70%`/`>=90%`/`100%` up `urgent=true`, `<65%` down `urgent=false`, strictly **after** `q.mu.Unlock()`), lock-free `Forwarder.SetNetworkStateHook` on connectivity state changes, and `OnCommitted` atomic batch hints (`DefaultIngestionBatchTriggerInterval = 200`); strictly mutually excluded from `-measure-duration`/`-measure-report` measurement mode and joined via `ShutdownParams.SupervisorStop` (`Step 5a`) before `PreStorageCloseFlush` and `Storage.Close()`.
- **Verification Summary (`2026-12-09`)**:
  - **Windows `windows/amd64` (`-race -count=1`, MSYS2 GCC + YARA-X `1.20.0`)**: `go vet` clean across `endpoint`, `cgroup`, `governor`, `eventqueue`, `forwarder`, `resourcereport`, `detection`; `-race` **PASS** on `cgroup`, `eventqueue`, `forwarder`, `resourcereport`, `governor`, and native YARA-X test `TestDetection_YaraXWorkloadTriggersGovernorSupervisor` (`60` scans matched, `peakCPU=17.80%`, `0.21s`).
  - **Measured Latencies & Overhead**: Empty-queue CPU detection `61.32ms` (`60ms` test ceiling, default production ceiling `30s`); empty-queue RSS detection `61.51ms` (`60ms` test ceiling); queue-edge bypass trigger `<1ms` (`545.7µs` in race trace / `0s` within timer resolution); steady-state `TryTrigger` overhead `BenchmarkSupervisor_SteadyStateOverhead-16`: **`168.7 ns/op`, `16 B/op`, `1 allocs/op`**.
  - **Docker Linux (`golang:1.26-bookworm` `--cpus=2 --memory=2g`, `go1.26.11 linux/amd64`)**: `CGO_ENABLED=0` `endpoint` build (`PASS`), `go vet` (`PASS`), and `CGO_ENABLED=1 go test -race -count=1` across `cgroup`, `governor`, `eventqueue`, `forwarder`, `resourcereport` (`PASS`, `0` races). Note: `YARA_X_CAPI=MISSING` in local Linux container (native Linux `CGO_ENABLED=1` `endpoint`/`detection` requires CI/installed `libyara_x_capi`), and container results do not qualify physical industrial hardware.

## Phase 4 Continuation — Linux Cgroup CPU Resolver Final Audit & Governor Readiness (2026-12-09)
- **Status**: Completed final audit and hardening of the Linux cgroup v1/v2 effective CPU-capacity resolver (`agent/internal/cgroup/cpu.go`, `cpu_test.go`, `agent/internal/governor/provider_linux.go`, `provider_linux_test.go`, `agent/internal/qualification/cgroup.go`) and finalized the Phase 4.3.4 runtime governor & 4-state `StorageBlocked` specification ([GOVERNOR_INTEGRATION_DECISION_PROPOSAL.md](GOVERNOR_INTEGRATION_DECISION_PROPOSAL.md)). **Phase 4 remains OPEN**, **Phase 4.3.4 remains PARTIAL / ACCEPTANCE BLOCKERS**, **Phase 5 NOT STARTED**, **`StorageBudgetBytes = 0`**, **`SQLiteStorage.quotaBytes = 50 MiB`**.
- **Root Cause & Hardened Fixes (`2026-12-09`)**:
  - **Defect**: Original `agent/internal/governor/provider_linux.go` used `runtime.NumCPU()` (`16` logical CPUs in quota-only `--cpus=2` containers where `GOMAXPROCS(0) = 2` and `cpu.max = "200000 100000"`), under-reporting CPU utilization by `8.00x` (`6.30%` vs `50.29%`; `12.30%` vs `98.51%`).
  - **Fallback Hazard Audit & Confidence Classification**: Falling back blindly to `runtime.NumCPU()` when cgroups are missing or permission-denied recreates the `8x` under-reporting skew inside hidden-quota containers. Added explicit three-level confidence classification (`CapacityKnown`, `CapacityEstimated`, `CapacityUnknown`) and a conservative validated `GOMAXPROCS` secondary fallback tier (`1 <= GOMAXPROCS < runtime.NumCPU()`, distinguishing runtime container detection vs explicit env/programmatic override, rejecting invalid/inflated values `>= hostAffinity`, and never overriding `CapacityKnown` cgroups). Unreadable (`EACCES`) or malformed cgroup quota/period/cpuset files never claim `CapacityKnown` or `QuotaUnlimited`.
  - **Resolver & Dynamic Runtime Fixes**: Fixed `detectDefaultV1CPUMount` to surface non-`ENOENT` (`EACCES`) errors rather than skipping v1 mounts without `mountinfo`; enabled hybrid v2+v1 controller merging (`hybrid` mode when v2 lacks `cpu` quota while v1 holds finite `cfs_quota_us`); formatted intersected ancestor cpusets accurately (`formatCPUSet`); and updated `linuxProvider.SampleCPU` (`refreshCPUCapacityLocked`) to re-resolve dynamic runtime cgroup quota changes (`docker update`, `systemctl set-property`) with deduplicated warning logs (`lastCPUWarnMsg`) and unchanged exported `governor` API. Reused `cgroup.DetectEffectiveCPUs` / `cgroup.ParseV2CPUMax` inside `agent/internal/qualification/cgroup.go` (`EffectiveCgroupCores` set only for `CapacityKnown`).
- **Verification Summary (`2026-12-09`)**:
  - **Unit, Race, Vet & Builds (`windows/amd64` `go1.27.1` & Docker Debian 12 `go1.26.11`, `CGO_ENABLED=1`)**: `gofmt` clean; all `cgroup` subtests (all 12+ cgroup v1/v2/cpuset/parent/bind-mount/hybrid/permission-denied/partial-hierarchy/empty-cpuset/extreme-quota/GOMAXPROCS-fallback scenarios), `governor` (`TestNormalizeCPULinux` down to `0.001` CPU, `TestLinuxProvider_EffectiveCPUCapacity_Integration`, `TestLinuxProvider_DynamicCgroupLimitChange_AndWarnDedup`), `qualification`, `resourcereport`, and `eventqueue` passed `-count=1` and `-race` (`0` races) plus `CGO_ENABLED=0` native Linux `endpoint` & `qualify` builds.
  - **Five Live Docker Desktop Empirical Validations (`go1.26.11 linux/amd64`, kernel `6.18.33.2-microsoft-standard-WSL2`)**:
    1. Quota-only (`--cpus=2 --memory=2g --memory-swap=2g`, `NumCPU=16`, `GOMAXPROCS=2`, `cpu.max="200000 100000"`, `cpuset="0-15"`): `DetectEffectiveCPUs=2.0000` (`confidence=known`); 1-core burn = `50.26%` vs `50.27%` (`cpu.stat`) / `50.16%` (`proc/stat`) (`0.01%`/`0.09%` err); 2-core burn = `100.00%` (`0.00%` err).
    2. Cpuset-pinned (`--cpus=2 --cpuset-cpus=0,1`, `NumCPU=2`): `DetectEffectiveCPUs=2.0000` (`confidence=known`); 1-core burn = `50.25%` (`0.01%`/`0.10%` err); 2-core burn = `99.88%` vs `99.90%`/`100.00%` (`0.02%`/`0.12%` err).
    3. Fractional quota-only (`--cpus=1.5`, `NumCPU=16`): `DetectEffectiveCPUs=1.5000` (`confidence=known`); 1-core burn = `66.97%` vs `66.98%`/`67.06%` (`0.01%`/`0.10%` err); 2-core burn = `100.00%` (`0.00%` err).
    4. Missing cgroup metadata (`--cpus=2 --tmpfs /sys/fs/cgroup`): unset `GOMAXPROCS` (16==16) flagged `confidence=unknown` (`16.0000`, warning logged, 1-core `6.28%` vs true `50.30%`); validated `GOMAXPROCS=2` flagged `confidence=estimated` (`2.0000`, 1-core `50.24%` vs `50.13%`, 2-core `100.00%` vs `99.93%`).
    5. Malformed cgroup metadata (`--cpus=2 --tmpfs /sys/fs/cgroup`, `cpu.max="bad 0"`): never treated as unlimited; surfaced parse error + warning (`confidence=unknown` without `GOMAXPROCS`; `confidence=estimated` `2.0000` -> `50.21%` / `99.88%` with `GOMAXPROCS=2`).
- **Governor Integration Spec (`GOVERNOR_INTEGRATION_DECISION_PROPOSAL.md`) & Environment Limitations**:
  - Analyzed Design 1 (`0 Hz` pure edge trigger + one-shot recovery timer -> leaves unbounded `infinity` CPU/Memory blind spot when queue is empty and collectors are idle/suspended), Design 2 (`30s` supervisory beat + queue edges -> bounded `<=30s`, misses `Budget=0` short-circuit), and **Design 3 (Recommended Hybrid: Coalesced Edges `10s`/`2s` + `30s` Supervisory Ceiling + 4-state `StorageBlocked` Independent Dimension Evaluation)**.
  - **Pending Owner Approvals & Blockers**: (1) Authorize Design 3 runtime supervisor & `30s` ceiling; (2) authorize independent CPU/RSS/Queue evaluation with 4-state storage taxonomy while `StorageBudgetBytes == 0`; (3) approve gateway `StorageBudgetBytes` headroom policy; (4) calibrate Scenario 3/4 CPU & burst write-I/O limits / safe batching; (5) local Linux container still lacks `libyara_x_capi`, Docker containers are NOT physical industrial eMMC hardware, prior Linux storage timeouts stand (`131.516s` non-race pass @ `300s`, `>300s` `-race` timeout w/ `0` races), and Scenarios 1/2/5/6 + physical gateway qualification remain open.

## Phase 4 Linux Container Qualification, 4.3.4 Audit & Constrained Burst Evidence (2026-12-07)
- **Status**: Native Linux verification (`scripts/verify-linux.sh`), constrained CPU-denominator/memory boundary audit, Phase 4.3.4 integration audit, and full-duration Scenario 3 (`15m`) & Scenario 4 (`5m`) burst runs executed against pinned baseline `b1eb022e809aa33379957a5ab3d06cb9b79c61e7` inside isolated Docker Debian Bookworm (`golang:1.26-bookworm`) containers constrained to 2 vCPUs / 2 GiB RAM (`CPU_MEMORY_CONTAINER_PROXY`). **Phase 4 remains OPEN**, **Phase 4.3.4 remains PARTIAL / ACCEPTANCE BLOCKERS**, **Phase 5 NOT STARTED**, **`StorageBudgetBytes = 0`**, and zero production code or policy thresholds changed; all run artifacts and design proposals live strictly outside the repo in `C:\Users\SAKSHAM SHAHA\Desktop\Projects\OTSOC-phase4-qualification-20261207-155241`.
- **Verified Linux Runtime & Constrained Defects**:
  - `scripts/verify-linux.sh` (`linux_20261207_102854_b1eb022e`): 7 Go core/crash/diagnostic `CGO_ENABLED=0` suites, Linux binary build, metadata, and 2s smoke run **PASS**; `Core Storage Suite` (`-timeout 60s`) & `Go Test -Race` (`-timeout 120s`, `governor` & `eventqueue` PASS, `storage` timed out at `120.047s`) failed on hardcoded timeouts under 2-CPU cgroup (`storage` `CGO_ENABLED=0` **PASS** in `131.516s` when given `300s`, `-race` >300s); native Linux `libyara_x_capi` **BLOCKED** (not installed in image).
  - **CPU Denominator Defect (`agent/internal/governor/provider_linux.go:46`)**: `runtime.NumCPU()` reads affinity (`16` host CPUs) under quota-only `--cpus=2` (`cgroup cpu.max = 200000 100000`, `GOMAXPROCS(0) = 2`), causing an empirically verified **`8.00x` CPU under-reporting skew** (`6.30%` reported vs `50.29%` actual 1-core load). Pinning `--cpuset-cpus=0,1` aligns `1.00x`; cgroup-aware fix proposed in external `PHASE_4_3_4_DESIGN_PROPOSAL.md`.
  - **Phase 4.3.4 & `StorageBudgetBytes = 0` Short-Circuit (`coordinator.go:288-292`)**: `Coordinator.Step` runs once at startup and otherwise only in `-measure-duration` mode; additionally `coordinator.go:289-292` returns early (`Evaluated = false`) whenever `StorageBudgetBytes == 0`, preventing CPU/RSS/Queue governor transitions (`governor_transitions_observed = 0` even at `100%` queue saturation).
  - **Full-Duration Constrained Burst Runs (Synthetic Pipeline Traffic + Mock HTTP 202, Container OverlayFS != eMMC)**: Scenario 4 (`extreme_burst_5m`, `300.36s`, `6,000` events) and Scenario 3 (`standard_burst_15m`, `901.65s`, `30,000` events) achieved **`100%` event conservation** (`pipeline_conservation_valid: true`, `0` drops, RSS peaks `23.02 MiB` / `28.67 MiB <= 100 MB`), but both returned **`FAIL_THRESHOLD_EXCEEDED`** on proposed CPU targets (`58.50%` vs `<=30%` in Scenario 4; `62.00%` vs `<=20%` and `100%` queue saturation vs `<85%` in Scenario 3) and burst write I/O (`41.20 MiB/s` & `12.52 MiB/s`), establishing unbatched single-writer SQLite + per-event scan-status persistence bottlenecks on 2 vCPUs.
  - **Scenarios 1 (`1h`), 2 (`2h`), 5 (`4h`), 6 (`30m` Linux YARA-X)**: Remain `NOT_RUN` (session wall-clock / missing central PG+Valkey stack for Scenario 5) or `BLOCKED` (Scenario 6 missing Linux `libyara_x_capi`), with physical industrial eMMC media **NOT QUALIFIED**.

## Phase 4 Implementation Slice 4C, Stage 2 — Read-Only Central API & Edge Shutdown Resource-Report Readiness Exposure (2026-12-07)
- **Status**: Narrow read-only Slice 4C Stage 2 exposure and post-review remediation (`F-MED-1`..`F-MED-4`) implemented on top of clean Stage 1 baseline `f89d481fbdacb06185798933415dd3fc602c1611`; **live retention, compaction, archival, TTL, deletion, rollups, tombstone eviction, `evidence_snapshot`, and schema migrations remain unimplemented and unauthorized**; storage budgets (`StorageBudgetBytes = 0`, `MaxArtifactSizeBytes = 50 MiB`, `ProtectedStatusRetentionConfig` / `SequenceLedgerBounds` / `CentralRetentionPolicyConfig` zero-valued) remain unapproved; **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**; workstation tests pass locally for API/config/SQLite/resource-report while live PostgreSQL HTTP readiness integration tests remain CI-gated (`DATABASE_URL` unset locally), and Linux runtime / physical low-spec hardware qualification remains blocked.
- **Central Read-Only HTTP Readiness Endpoint (`server/internal/api/retention_readiness.go`, `retention_readiness_test.go`, `server/cmd/api/main.go`, `main_test.go`, `server/internal/config/config.go`, `config_test.go`)**:
  - Exposed `GET /v1/retention/readiness?tenant_id=<tenant>` calling only `Repository.InspectRetentionReadiness(ctx, tenantID)` through a minimal read-only interface (`RetentionReadinessReader`), defaulting `API_ADDR` safely to loopback `127.0.0.1:8081` (requiring explicit operator `API_ADDR` for trusted VLAN binding; loopback/tenant scoping is not Phase 9 PKI/`mTLS`).
  - Enforces `GET`-only (`405` + `Allow: GET`), strict `url.ParseQuery` + `512` B raw query bound + single `tenant_id` validation (`1..128` chars, `^[a-zA-Z0-9-]+$`, zero global/cross-tenant fallback), `8s` request-scoped DB timeout (`< 15s` `WriteTimeout`), `1 MiB` response bound, typed-nil/`nil`-report safety, `Cache-Control: no-store`, `Content-Type: application/json`, and generic `503 Service Unavailable` without leaking SQL/DB errors.
- **Edge Shutdown Resource-Report Readiness Integration (`agent/internal/resourcereport/types.go`, `shutdown_pipeline.go`, `report_test.go`, `agent/internal/storage/retention_readiness.go`, `retention_readiness_test.go`, `sequence_ledger.go`, `agent/internal/integration/queued_drain_report_test.go`)**:
  - Wired synchronous bounded-timeout (`DefaultRetentionReadinessTimeout = 2s`) read-only `SQLiteStorage.InspectRetentionReadiness` inside `ExecuteShutdown` after collector/queue/forwarder/measurement drain and `PreStorageCloseFlush` / `InspectDurableStorage`, strictly before `Storage.Close()`.
  - `SQLiteStorage.InspectRetentionReadinessForTenant` uses context-aware `sync.Mutex.TryLock()` polling (`2ms` ticker), closed-DB `PingContext`, and row-loop `ctx.Err()` checks without spawning detached goroutines, preventing mutex contention or cancellation delays from stalling `Storage.Close()`.
  - Maps only compact scalar metrics into optional `DurableStorageSnapshot.RetentionReadiness` (`*RetentionReadinessSummary`, `omitempty`, sanitized `StoragePressureState`) without arrays, raw IDs, payloads, SQL text, internal error strings, or output byte-limit increases; guards typed-nil interfaces and non-inspector storage; on inspection error/timeout/nil/expired context, omits `retention_readiness` (never fabricating zeros), increments `ReportingErrors` once, and still closes SQLite and finalizes the report.

## Phase 4 Implementation Slice 4C, Stage 1 — Non-Destructive Retention Readiness & Dry-Run Preview (2026-12-06)
- **Status**: Slice 4C Stage 1 non-destructive foundation implemented and verified on `windows/amd64` (edge SQLite unit + `-race` checks + server DB config unit tests passing; live PostgreSQL `TestInspectAndPreviewCentralRetention` implemented and skipped locally while `DATABASE_URL` is unset). **All unapproved Slice 4C/Stage 2 compaction, deletion, rollup, eviction, archival, TTL, and partitioning policies remain disabled**; **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Edge Storage Readiness & Dry-Run Preview (`agent/internal/storage/scan_status_retention.go`, `retention_readiness.go`, `retention_readiness_test.go`)**:
  - Added `RetentionOption*` constants (`RetentionOptionNone`, `RetentionOptionA`, `RetentionOptionB`, `RetentionOptionC`, `RetentionOptionD`), `CleanStatusHotWindow`, `ProtectedStatusRetentionConfig.Validate()`, and byte/pressure metrics on `ProtectedStatusRetentionSummary`.
  - Added `SQLiteStorage.InspectRetentionReadiness` / `InspectRetentionReadinessForTenant` and `PreviewRetentionCompaction` / `PreviewRetentionCompactionForTenant` measuring edge scan-status counts/bytes by class and ACK state, unattributed stream rows, SQLite quota/WAL pressure, sequence-ledger watermarks/gaps/blockage/bounds evaluation, `finding_evidence_refs` `ACTIVE` vs. terminal pool usage (`256` cap saturation & pruned-source exposure), and `RetentionSchemaReconciliation` between Slice 2 tables and `PHASE4_STORAGE_AND_MEMORY_POLICY.md` §14.2.
  - Enforced strictly read-only simulation invariants (`ZeroConfigDisablesCompaction`, `NoUnackedMarkedCompactable`, `NoMissingIdentityCompacted`, `NoWatermarkCrossedGapsOrPend`, `ActiveEvidenceRefsPreserved`, `ReadOnlyNoMutation`) without creating compaction tables or mutating live rows.
- **Central PostgreSQL Readiness & Dry-Run Preview (`server/internal/db/retention_readiness.go`, `retention_readiness_test.go`)**:
  - Added `CentralRetentionPolicyConfig` (`Validate()`, `IsEnabled()`), `(r *Repository) InspectRetentionReadiness(ctx, tenantID)`, and `(r *Repository) PreviewCentralRetention(ctx, tenantID, asOfUTC, candidate)` providing tenant-isolated read-only counts, timestamps, relation/archival column metadata, and dry-run age eligibility across `detection_scan_statuses`, `scan_status_conflicts`, `stream_generation_conflicts`, and `quarantined_conflict_events`.
- **Policy & Schema Reconciliation (`docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md` §16)**: Reconciled §5.1 Option C recommendation (unapproved), §13.3 superseded Option D draft, §14.2 corrected mechanics (not owner approval), §15.3 disabled posture, and the required additive (`detection_status_watermarks`) vs. transactional `_v2` rebuild (`detection_sequence_states` preserving `LEGACY_UNRESOLVED`, `scan_status`, and timestamps) migration paths for any future approved Stage 2 implementation.

## Phase 4 Implementation Slices 4A & 4B — Protected Scan-Status Retention Foundation & Dedicated Transport (2026-12-05)
- **Status**: Slices 4A & 4B implemented and verified on `windows/amd64` (focused unit & `-race` tests); live PostgreSQL, Valkey, and E2E CI execution (`Go Test (Migration)`, `Go Test (Live Conflict Quarantine & PEL Recovery)`, `Go Test (E2E)`) remains pending remote workflow execution; **Slice 4C policies remain unapproved/disabled**, **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Slice 4A Foundation (`agent/internal/storage/scan_status_retention.go`, `sqlite.go`)**:
  - Extended `detection_scan_status` with stream identity columns (`device_id`, `stream_generation_id`, `source_seq_no`) and independent transport acknowledgement (`status_acked`, `status_acked_at`) strictly decoupled from source-event `RemoveEvent()`, plus safe proven-only legacy backfill and `LookupScanStatus` outcome distinction (`FOUND`, `PENDING_SCAN`, `PRUNED_UNSCANNED`, `NON_SCANNABLE`, `LEGACY_UNRESOLVED`, `UNAVAILABLE_OR_COMPACTED`, `NOT_FOUND`).
- **Slice 4B Dedicated Transport, Approved Initial Policy & Hardening**:
  - **Approved Initial Payload Bounds (`pkg/events/scan_status.go`, `StoreScanStatus`, `StoreScanStatusSQL`, `CreateScanStatusEvent`, server API/DB)**: Max `128` errors (`<= 8 KiB` UTF-8/item, `<= 64 KiB` total error text), max `16` partial reasons (`<= 256 B`/item, `<= 4 KiB` total), max `128 KiB` canonical serialized status; rejected cleanly via `ErrScanStatusOversized` without silent truncation. Legacy/bypassed oversized rows and single-item HTTP `413` responses move immediately to `PERMANENT_OVERSIZED` without endless retries or head-of-line stalling.
  - **Approved Transport Retry & Recovery Policy (`agent/internal/forwarder/forwarder.go`, `agent/internal/storage/scan_status_retention.go`)**: Forwarder packs batches `<= 100` items and `<= 1 MiB`, bisects unexpected multi-item `413` batches, never ACKs on HTTP `202` (confirming PostgreSQL commits strictly via `POST /v1/scan-statuses/receipts` and exact `(tenant_id, device_id, status_id, PayloadSHA256)`), guards ACKs/conflicts/retries/permanent-failures by canonical SHA-256 against concurrent local mutations, caps automatic transient retries at `20` attempts (`5s * 2^attempt` capped at `3,600s` + `0..9s` jitter, or overridden per attempt by server `Retry-After` up to `86,400s`/attempt with zero jitter) before transitioning to `RETRY_EXHAUSTED` (preserving durable evidence across restarts), and exposes `InspectScanStatusTransportLifecycle` + auditable `RecoverScanStatusesForRetry`.
  - **Central Durability & Security Posture (`server/migrations/004_scan_status_transport.sql`, `server/internal/api/`, `db/`, `queue/`, `cmd/worker/`)**: Added `detection_scan_statuses`, `scan_status_conflicts`, synchronous commit-before-200 + receipt endpoints (`trusted-network-only` until Phase 9 PKI/`mTLS`), `ScanStatusConsumer` Valkey PEL `XAUTOCLAIM` commit-before-`XAck` with `sync.WaitGroup` shutdown draining across both `Consumer` and `ScanStatusConsumer`.
  - **Deferred Policies Preserved Disabled (Owner / Slice 4C Decisions)**: Protected-status compaction (`ProtectedStatusRetentionConfig` = zero/disabled), `MaxProtectedStatusBytes`, `MaxPendingPrefixWindow`, `MaxExceptionalSequenceRecords`, `ACTIVE` `finding_evidence_refs` overflow, central PG archival/conflict TTL, and Phase 9 PKI/`mTLS`.

## Phase 4 Implementation Slice 3 — Bounded Loss Accounting (2026-12-04)
- **Status**: Slice 3 implemented and verified on `windows/amd64`; Slice 1 live PostgreSQL/Valkey CI runs remain pending remote CI execution; **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Slice 3 Implemented Scope**:
  - **SQL-Enforced 98-Row Overflow Schema (`agent/internal/storage/loss_accounting.go`, `sqlite.go`)**: Enforced `PRIMARY KEY (device_bucket, loss_kind, severity)` with SQL `CHECK` constraints across `telemetry_loss_unattributed_overflow` (`2 * 7 * 7 <= 98` rows), `telemetry_loss_ranges`, and `telemetry_loss_attribution_rollups` (canonical `loss_kind` & `severity`, `device_id != ''`, `seq_end >= seq_start`, `event_count >= 0`, `json_type(related_finding_ids) = 'array'`, `0/1` flags), plus single-row `external_loss_sidecar_state (id = 1)`. Added `agent_state.saturated_overflow_total`, `agent_state.device_attribution_lost`, and `agent_state.sidecar_corrupt_total`.
  - **Central Canonicalization & Honest Attribution (`loss_accounting.go`, `health_signals.go`)**: Added `canonicalLossKind()` (collapsing empty/unknown/malformed -> `SATURATED_OVERFLOW`), `canonicalLossSeverity()` (-> `UNKNOWN`), attribution validation (`maxLossDeviceIDRunes=128`, `maxLossTenantIDRunes=128`, `maxLossSourceRunes=255`, control-char & `<QUEUE_BUCKET_OVERFLOW>` guards), `ACTIVE_DEVICE` binding to `agent_state.device_id`, `RotateActiveDeviceID` / cloned-identity folding into `__GLOBAL_DEVICE_OVERFLOW__` without relabeling, exact `device_attribution_lost` vs `source_tenant_attribution_lost` distinction in `LossOverflowRecord` + `ATTRIBUTION_DEGRADED` health signal metadata, and bounded `related_finding_ids` (`<= 16` + OR-ed `finding_ids_truncated`).
  - **External-Loss Bridge & Crash-Safe Sidecar Protocol (`queue_loss_bridge.go`)**: Preserved canonical `(LossKind, Severity)` across bridge saturation via 49-cell `overflowBuckets` (never dropping `LossKind` or cross-routing into `external_queue_dropped_total`; conflicting device overflows escalate to `__GLOBAL_DEVICE_OVERFLOW__`); routed `SATURATED_OVERFLOW`, unknown kinds, `COLLECTOR_THROTTLED`, `REJECTED_BEFORE_COMMIT`, and `QUOTA_PRUNED*` strictly to matching `agent_state` counters; implemented single-in-flight immutable sidecar batches (`SidecarGenerationID`, `BatchSeq`, `BatchID`, `PayloadSHA256`) persisted via `Sync()` + atomic rename before clearing memory, 1-row `external_loss_sidecar_state` receipt/replay/stale-seq/retired-generation validation in the same serializable tx, post-commit removal, `.tmp.*` cleanup, and corrupt/tampered sidecar `.corrupt.<ts>` quarantine (`sidecar_corrupt_total` + `ATTRIBUTION_DEGRADED`).
  - **Transactional Go-Merging Legacy Migration (`loss_accounting.go`)**: Implemented single-tx `_v2` rebuild (`migrateLossLedgerSchemaLocked`) canonicalizing and merging colliding legacy rollup/overflow keys and `related_finding_ids` (`<= 16`) in Go, clamping negative/inverted legacy fields, preserving active device vs folding foreign/unknown devices to `__GLOBAL_DEVICE_OVERFLOW__`, upgrading genuine pre-Slice-3 sidecars deterministically, and rolling back cleanly on commit faults.
  - **Preserved Invariants & Provisional Caps**: Kept unrelated caps untouched (`256` rejected dedup, `256` loss ranges, `256` rollups, `64` bridge buckets, `256` terminal evidence refs, `16` finding IDs) and kept scan-status compaction, `evidence_snapshot`, memory leases, consolidated YARA-X, `StorageBudgetBytes = 0`, and `MaxArtifactSizeBytes = 50 MiB` unimplemented pending approval.

## Phase 4 Implementation Slice 2 — Per-Sequence Disposition Ledger (2026-12-03)
- **Status**: Slice 2 implemented and verified on `windows/amd64` (MSYS2 64-bit CGO + `-race`); Slice 1 live PostgreSQL/Valkey qualification (`server/` CI) remains pending GitHub Actions / live DB execution; **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Slice 2 Implemented Scope**:
  - **SQLite Per-Sequence Ledger (`agent/internal/storage/sequence_ledger.go`, `sqlite.go`)**: Added `detection_sequence_states` (`PRIMARY KEY (device_id, stream_generation_id, seq_no)`, storing bounded identity + disposition metadata without event payloads, enforcing SQL `CHECK` constraints across `PENDING_SCAN`, `SCANNED`, `PRUNED_UNSCANNED`, `NON_SCANNABLE`, `LEGACY_UNRESOLVED`), compact `detection_sequence_gaps` (`seq_start`, `seq_end`, `LEGACY_UNRESOLVED`) for historical unresolved gaps without materializing `O(gap)` rows, and `detection_status_watermarks` (`PRIMARY KEY (device_id, stream_generation_id)`, tracking `contiguous_prefix_seq`, `scanned_total`, `pruned_unscanned_total`, `non_scannable_total`).
  - **Transactional Dispositions & Contiguous Watermarks**: `Store()` atomically allocates sequence numbers with `PENDING_SCAN` (scannable events) or `NON_SCANNABLE` (`events.IsLocallyScannableCategory`: `detection/finding` / `detection/scan_status`); `StoreScanStatus()` validates `(source_event_id, tenant_id, device_id, stream_generation_id, seq_no)` + scannability and transitions matching sequences to `SCANNED` in the same SQLite transaction as `detection_scan_status`; `pruneQuotaBatchDetailedLocked()` marks only genuinely unscanned scannable events `PRUNED_UNSCANNED` inside the deletion transaction without ever overwriting existing `SCANNED`/`NON_SCANNABLE` rows; `MoveToDLQ()` and HTTP 202 `RemoveEvent()` preserve sequence dispositions without fabricating scan completion; `advanceWatermarkTx()` steps strictly `W -> W+1` across contiguous terminal sequences (`SCANNED`, `PRUNED_UNSCANNED`, `NON_SCANNABLE`), stops at any gap/`PENDING_SCAN`/`LEGACY_UNRESOLVED`, folds counts cleanly without double-counting, and retires `<= new_W` rows atomically inside the same `sql.Tx` (leaving `detection_scan_status` and raw `events` uncompacted for a separate retention slice).
  - **Legacy Migration & Blockage Visibility**: `migrateSequenceLedgerLocked()` runs once in a serializable transaction (`agent_state.sequence_ledger_migrated`), backfilling only proven dispositions (`detection_scan_status` -> `SCANNED`, non-scannable category -> `NON_SCANNABLE`, scannable buffered `events` -> `PENDING_SCAN`, unproven DLQ/corrupt -> `LEGACY_UNRESOLVED`, missing intervals -> bounded `detection_sequence_gaps`), never inferring per-sequence state from aggregate `dropped_*` / `telemetry_loss_ranges` counters. `InspectSequenceLedger`, `health.StorageStatePrefixBlocked` / `StorageStatePrefixRecovered`, and `resourcereport.InspectDurableStorage` expose prefix blockage without arbitrary thresholds. `SequenceLedgerBounds` (`MaxPendingPrefixWindow = 0`, `MaxExceptionalSequenceRecords = 0`) remains unconfigured pending owner approval, so out-of-prefix / unresolved-gap storage is explicitly not hard-bounded yet.

## Phase 4 Implementation Slice 1 — Durable Stream Generation Identity (2026-12-03)
- **Status**: Slice 1 implemented and verified on `windows/amd64` across Go unit/SQLite/integration suites (PostgreSQL live migration & concurrent conflict tests implemented in `server/migration_test.go` and `server/internal/db/repository_test.go`, awaiting live PostgreSQL / GitHub Actions runner); **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Slice 1 Implemented Scope**:
  - Endpoint `SQLiteStorage`: `agent_state.stream_generation_id` (CSPRNG UUIDv4), crash-safe single-tx `events_v2` upgrade (`UNIQUE(device_id, stream_generation_id, seq_no)`), `dead_letter_queue.stream_generation_id`, one-time legacy row backfill (active `device_id` -> DB's initial generation; distinct foreign legacy devices isolated individually), and atomic `ResetStreamGeneration` preserving queued prior-generation events.
  - End-to-End Propagation: `CanonicalEvent` & `schemas/events.json` (`DeviceID`, `StreamGenerationID` optional paired validation), `ingestion.Engine` authoritative `DeviceID` enrichment (never inferred from `AssetID`), `Forwarder` immutable queued-event retry & HTTP `409` DLQ handling.
  - Central Ingestion & Conflict Protection: PostgreSQL `003_stream_generation_identity.sql` (`events.device_id`, `stream_generation_id`, `identity_status`, `chk_events_stream_identity`, partial unique index `uq_events_device_generation_seq`, `stream_generation_conflicts`, and separate access-restricted `quarantined_conflict_events` with `REVOKE ALL FROM PUBLIC`), transactional `SAVEPOINT` conflict quarantine (`STREAM_GENERATION_CONFLICT` / `EVENT_ID_STREAM_MISMATCH`) persisting full recoverable event payloads (`AES_256_GCM` cryptographic encryption required in production via `QUARANTINE_ENCRYPTION_KEY` + `QUARANTINE_REQUIRE_ENCRYPTION=true`; `RESTRICTED_GZIP` dev fallback is compression+ACL only, NOT encryption; SHA-256 + AAD verified) before `ErrStreamGenerationConflict` returns (returning `ErrQuarantineFailed` without Valkey `XAck` on failure; Valkey `XAUTOCLAIM` PEL recovery reclaims pending entries on running workers and across restarts with different consumer identities), sanitized Valkey DLQ reference (`conflict_id`) + `XAck` in `server/internal/queue/consumer.go`, authorized tenant-isolated recovery (`GetQuarantinedConflictEvent` / masked `ListStreamGenerationConflicts`), `GET /v1/events` projection excluding quarantined events, and hardened `.github/workflows/ci.yml` (`Go Test (Migration)` + `Go Test (Live Conflict Quarantine & PEL Recovery)` enforcing zero skips against live PG + Valkey).
- **Unimplemented Scope Preserved**: `detection_sequence_states`, watermark compaction, loss-ledger SQL `CHECK` overflow changes, protected scan-status retention, active evidence snapshots, artifact cache leases/aggregate memory caps, and consolidated YARA-X remain unimplemented (`StorageBudgetBytes = 0`, `MaxArtifactSizeBytes = 50 MiB`).

## Phase 4 Protected Evidence Capacity, Design Validation & Evidence Reconciliation (`test1.6.8`, 2026-12-02)
- **Status**: Validation, documentation, and verification-command reconciliation complete on `feature/phase-4-rules-governor-completion` (uncommitted; zero owner-dependent schema/cap/retention/memory changes implemented); **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Explicit Status & Gate Separation**:
  - **Implemented and verified (`windows/amd64` + YARA-X `1.20.0`)**: SQLite quota fix, `finding_evidence_refs` (`ACTIVE` uncapped, terminal `<= 256`), loss-ledger counters & `ATTRIBUTION_DEGRADED` / `EVIDENCE_REFS_SATURATED` signals, collector shutdown `ExternalLossSink` wiring, legacy migration preflight, corrected unescaped native YARA-X integration tests (`go test -count=1 -tags=yara_x ./agent/internal/integration -run '^(TestWorkload_YaraX|TestYaraX_)'`, 4/4 tests PASS in `3.315s` / `-v` `3.099s`, exit `0`), storage lifecycle tests (`3.290s`, exit `0`), and test-only validation checks (`TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs`, `TestStorage_Validation_ScanStatusScopeAndRemoveEventIndependence` in `final_corrections_test.go`, `2.072s`). Invariants preserved: `StorageBudgetBytes = 0`, `MaxArtifactSizeBytes = 50 MiB`, conventional per-rule YARA-X, `DefaultMaxCumulativeScanDuration = 2.5s`, `PerRuleScanTimeout = 2s`.
  - **Design validated but awaiting owner approval (`PHASE4_STORAGE_AND_MEMORY_POLICY.md` §§13–14)**: SQL `CHECK` + 2-bucket `device_bucket` (or single-sentinel) loss overflow bound & Go JSON-merging migration (§14.1, explicitly noting the `<= 98`-row bound is **not** DB-enforced today and `reconcilePendingQueueLossSidecarLocked` lacks sidecar batch-ID crash deduplication); Option D + bounded recent-status window w/ `(device_id, stream_generation_id)` contiguous-prefix watermark (`detection_status_watermarks` w/ restart retention, one-time CSPRNG UUIDv4 migration backfill, clone/restore host-binding & conflict guard, and reprovision/reset rotation), crash-atomic per-sequence ledger (`detection_sequence_states`: transactional deletion `<= W`, out-of-prefix retention until gap resolution, owner-approved bounds on tombstones & exceptional records, zero inference from aggregate loss counters), bounded tombstones (`detection_status_compacted_refs`), class-separated rollups, explicit `ErrScanStatusUnavailableOrCompacted` indeterminate lookup, and separate scan-status ACK excluding `RemoveEvent(source_event_id)` (§14.2); immutable `evidence_snapshot` w/ total byte ceiling, `source_device_id`, `artifact_sha256` contract & explicit unavailability markers (§14.3); and joint `residentBytes = cachedUnpinnedBytes + pinnedBytes` `AcquireArtifactBytes` accounting (§14.4).
  - **Not yet validated**: Consolidated YARA-X bundle w/ `ErrTimeout` fallback; server scan-status ACK flow; 7 post-approval overflow migration tests; sidecar batch-ID crash deduplication; Linux CI runtime execution of updated `.github/workflows/ci.yml` (including unskipped `TestMigrations` against Postgres service).
  - **Blocked by unavailable platform or hardware**: **Linux runtime execution** (`GOOS=linux` cross-compile passes & `.github/workflows/ci.yml` strengthened for `ubuntu-latest` native YARA-X + `-tags=yara_x` + `-race`, awaiting actual Linux runner execution) and **physical low-spec hardware qualification** (2 vCPU / 2 GB RAM / eMMC).
- **Key Measured & Audited Findings (`test1.6.8`)**:
  - **Protected `CRITICAL` Scan-Status Capacity**: Measured `266.24 B/row` (`100%` findings), `327.68 B/row` (`50/50` w/ 128 B error), `385.02 B/row` (`100% FAILED` w/ 128 B error); `1,000` mixed rows = `466,944 B` post-ckpt (`638` emergency writes over `256 KiB` quota); `5,000` rows = `1,744,896 B` DB (`4,638` emergency writes); restart re-emits `EMERGENCY` cleanly and idempotent replay avoids double-counting `critical_emergency_writes_total`. Alternatives A–D compared cleanly (§12.1) and Option D + bounded recent window + §14.2 fixes await owner approval (§13.3, §14.2).
  - **`ACTIVE` Evidence-Ref Capacity**: Measured `274.43 B/row` (`1,000` rows -> `274,432 B` net DB) and `276.07 B/row` (`10,000` rows -> `2,760,704 B` net DB); end-to-end `300` unresolved findings + sources + `ACTIVE` refs = `758,824 B` (> `256 KiB` quota). Alternatives A–D compared cleanly (§12.2) and tightened `evidence_snapshot` spec awaits owner approval (§13.4, §14.3).
  - **Overflow Bound Audit**: Verified `D × K × S` is NOT DB-enforced today (`current_overflow_devs = 3`, unlisted `LossKind` misrouting in `RecordExternalLossBatch` confirmed in `TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs`), while an isolated in-test `TEMP TABLE` `device_bucket` prototype enforces `<= 98` rows pending owner approval (§12.3, §13.2, §14.1).
  - **Complete Collector Loss Coverage**: Wired lock-free `SetExternalLossSink` shutdown discard reporting (`EXTERNAL_QUEUE_DROP` / `"collector_shutdown_channel_discard"`) onto `process`, `network`, `usb`, and `passivenetwork` alongside `filesystem` and `inventory` (`endpoint/main.go`), with unimplemented `passivenetwork.DropPolicyDropOldest` / `usb_linux` pre-creation drops documented explicitly (§12.4).
  - **Memory Strategy, Health Idle Lifecycle & Formal Owner Decision Register**: Added 6-step `TestStorage_HealthSignals_FullOfflineIdleAndRestartReconnectLifecycle` proof, validated `AcquireArtifactBytes` joint `residentBytes` invariant (§13.5, §14.4), and recorded the complete 12-item Owner Decision Register in [`docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md`](../decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md) (§12.6, §§13–14).

## Phase 4 Detection Completeness, Audit Remediation & Final Acceptance Reconciliation (2026-12-02)
- **Status**: Acceptance & evidence-reconciliation pass (`test1.6.7`) complete on branch `feature/phase-4-rules-governor-completion` (uncommitted); **Phase 4 remains OPEN**, **Phase 5 NOT STARTED**.
- **Additional `test1.6.7` Fixes & Reconciled Evidence**:
  - Separated external loss kinds explicitly (`LossKindExternalQueueDrop` for already-created events dropped on queue/channel handoff vs `LossKindCollectorThrottled` + `collector_throttled_total` for never-collected events skipped by adaptable `filesystem`/`inventory` collectors under governor pressure vs `LossKindRejectedBeforeCommit` for pre-commit DB rejections), wiring `inventory.Collector.SetExternalLossSink` lock-free in `endpoint/main.go`.
  - Added visible health signals `SignalTypeStorageAttributionDegraded` (`ATTRIBUTION_DEGRADED`) and `SignalTypeStorageEvidenceRefsSat` (`EVIDENCE_REFS_SATURATED`) emitted live post-unlock and across restart `Init()`.
  - Added explicit regression & measurement tests covering: post-eviction rejected-event replay (`TestStorage_RejectedBeforeCommit_PostEvictionReplayIncrementsCount`), overflow attribution-degraded signaling across restart (`TestStorage_LossAccounting_AttributionDegradationSignalAndRestart`), queue-drop vs collector-throttle separation (`TestStorage_ExternalLossBridge_QueueDropVsCollectorThrottleSeparation`), idle `EMERGENCY` alert retention without an unapproved background scheduler (`TestStorage_HealthSignals_IdleAfterEmergencyFailureDoesNotSelfRetry`), and sustained `CRITICAL` scan-status saturation footprint (`TestDetection_CriticalScanStatus_SustainedEmergencyMeasurement`: `256 KiB` quota, `140` status rows / `0` events -> `agent.db=770,048 B`, `-wal=20,632 B`, `-shm=32,768 B`, `total=823,448 B`, `critical_emergency_writes_total=115`, `rejected_statuses=2`).
  - Documented complete Section 11 acceptance tables, caller-coverage matrix, overflow bound formula, idle alert trigger guarantees, and Owner Decision Register in `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md`.
- **Phase 4 Status**: Remains **OPEN**. **Phase 5 Status**: **NOT STARTED**. Do not calibrate governor thresholds, implement unapproved retention/memory quotas, or begin Phase 5 until physical low-spec hardware qualification and policy approvals are completed.
- **Key Deliverables & Implemented Fixes**:
  1. **Durable Detection Scan Status & Typed Timeout Classification**:
     - Added `ScanResult`, `ScanStatus` (`COMPLETE_NO_FINDINGS`, `COMPLETE_WITH_FINDINGS`, `PARTIAL_SCAN_BUDGET_EXCEEDED`, `PARTIAL_SCAN_RULE_TIMEOUT`, `FAILED`), `CreateScanStatusEvent`, and durable SQLite persistence (`detection_scan_status` table with `UNIQUE(tenant_id, source_event_id)`) across `agent/internal/detection/types.go`, `agent/internal/detection/durable_status.go`, `agent/internal/detection/engine.go`, and `agent/internal/storage/sqlite.go`.
     - Updated `Engine.Evaluate` to return `*ScanResult`, set transient `ev.Metadata["detection_status"]`, persist terminal scan outcomes (preserving `RulesEvaluated + RulesSkipped == TotalRules` across attempted rules even if an unexpected panic unwinds `evaluateRuleSafeWithStatus`, and protecting all `rule.ID()` error/timeout/validation/persistence/panic logging calls via `safeRuleID`), and surface `FAILED` warnings in `agent/cmd/endpoint/main.go`.
     - Replaced string-based timeout classification with strictly typed `errors.Is` checks against `ErrRuleScanTimeout` (mapped from `yara_x.ErrTimeout` in `yara_rule.go`) and `context.DeadlineExceeded`, ensuring non-timeout errors containing the word `"timeout"` produce `FAILED`.
  2. **Reference-Counted Same-Event Lock Registry & Complete Artifact Read Validation**:
     - Replaced `sync.Map` delete-on-unlock with `eventLockRegistry` in `agent/internal/detection/engine.go` keyed by `(tenantID, eventID)` with per-entry mutex, reference counting, and broadcast channel-generation notifications (`close(r.notifyCh)`) under `r.mu` on both acquire and release. Verified `ClearArtifactCache(ev.TenantID, ev.EventID)` runs via defer before lock release.
     - Hardened `GetArtifactBytes` (`agent/internal/detection/artifact_cache.go`) to use typed composite key `artifactCacheKey{tenantID, eventID}`, open the file descriptor before statting, read exact size via `io.ReadFull` (rejecting short reads/`io.ErrUnexpectedEOF`), probe for concurrent post-stat growth, compare pre/post `Stat()` metadata, and never cache failed reads (note: reduces TOCTOU without claiming atomic OS snapshots).
  3. **Admission Cutoff & Best-Effort YARA-X Timeout Semantics**:
     - Extracted `callRuleSafe` in `agent/internal/detection/engine.go` so the `2.5s` `DefaultMaxCumulativeScanDuration` acts as a subsequent-rule **admission cutoff** measuring strictly `rule.Evaluate(ev)` duration (and elapsed time up to per-rule panics), excluding finding creation, validation, and SQLite persistence. An active rule runs to completion/abort without preemption and may exceed `2.5s`.
     - Updated `PerRuleScanTimeout` in `agent/internal/detection/yara_rule.go` from `1s` to `2s` (best-effort scanner timeout, not a guaranteed minimum execution floor or hard deadline) after proving `yara-x` v1.20.0's 1 Hz integer-second heartbeat aliased `1s` scans onto `ErrTimeout` in `0.58ms–3.05ms` (2/10 failures at `1s`, 10/10 passes at `2s`).
  4. **SQLite Quota Safety Fix, Storage Capacity & Aggregate Memory Engineering (`docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md`)**:
     - **SQLite Quota-Enforcement Fix & Audit (`agent/internal/storage/sqlite.go`)**: Configured `PRAGMA auto_vacuum = INCREMENTAL` on new DBs before table creation and guarded `migrateToIncrementalAutoVacuum` (`integrity_check` -> `wal_checkpoint(TRUNCATE)` busy abort -> `VACUUM` with `~1-2x` temp space -> non-destructive failure return without `.corrupt` rename). Rewrote `enforceQuota()` to account for reusable `freelist_count`, compact (`incremental_vacuum` + `wal_checkpoint(TRUNCATE)`) before deleting, halt cleanly (`0` deletes) on `busy != 0`, bound stalled/per-call batches (`3` / `250`), and wrap each 50-row `PENDING`-only `DELETE` + `agent_state.dropped_*` update inside an atomic `sql.Tx` (`pruneQuotaBatchLocked`). Reconciled clean single-DB `BenchmarkPhase4_StorageCombined_20EPS_2HourSimulation`: `firstPruneAt=47,500`, `dropped=6,500`, `events=41,000`, `statuses=47,500`, `pages=11,520`, `freelist=0`, `emergencyAt=0`. Verified `TestStorage_QuotaEnforcement_MaxOvershootBoundedUnderRepeatedWrites` (`46,360 B` max overshoot across `1,800` sequential live writes / `14` prune cycles over `1 MiB`) and `TestStorage_QuotaPruning_TransactionalCounterConsistency`. Documented unchanged pruning audit facts (`WARNING` remains Tier-3 prunable, `DELETE` filters by `severity` not `category`, no `health.Signal` emitted on quota pressure yet).
     - **Capacity Model & Retention Policy Proposal**: Measured 144k mixed-status growth (`20.67 MB/hr`), Option A (`3.77 MB/hr`), Option B (`1.37 MB/hr`), recommended Option C Hybrid (`2.15 MB/hr`), and combined unpruned offline growth (`71.82–71.91 MB/hr` net DB; `events` alone `47.14 MB/hr`). Documented transactional watermarked clean rollups, protected-evidence export/saturation rules, and why 50 MiB offline raw JSON `CanonicalEvent` buffering reaches pruning around ~39.6 min even with Option C. No unapproved retention policy implemented yet.
     - **Memory-Lease & YARA-X Bundle Status**: Confirmed `AcquireArtifactBytes()` is proposed-only (0 Go code references; production `yara_rule.go:125` uses `GetArtifactBytes` + `ClearArtifactCache`). Benchmarked consolidated single-bundle `NewNamespace` compilation (`90.05 MiB -> 21.44 MiB` RSS; `44.6x` 5 MiB speedup), and proved in `TestExperiment_YaraXConventionalVsConsolidated_Readiness` that conventional separate rules preserve valid findings across middle-rule timeout (`findings=2`) whereas consolidated `Scanner.Scan` aborts with `ErrTimeout` and `matchedNamespacesOnTimeout=[]` — keeping production YARA-X compiler architecture unchanged pending owner review.
- **Remaining Open Gates**: Owner approval of `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md` before implementing unapproved retention/memory limits (`StorageBudgetBytes` remains `0`; `MaxArtifactSizeBytes` remains `50 MiB`); physical low-spec OT gateway qualification, Linux runtime CI execution, and Docker live infrastructure verification remain open.

## Phase 4 Independent Audit Remediation & YARA-X Resource Bounding (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Phase 4 Status**: Remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5 until physical low-spec hardware qualification and storage budget calibration are performed.
- **Key Deliverables & Implemented Fixes**:
  1. **Governor Adaptation State-Ordering Race Elimination**:
     - Redesigned `AdaptationManager` in `agent/internal/governor/adaptation.go` with dual synchronization: `stateMu sync.RWMutex` for non-blocking state reads, and `dispatchMu sync.Mutex` strictly serializing collector registration, initial state dispatch, and transition broadcasts.
     - Deduplicated collector registrations to prevent repeated state delivery.
     - Added deterministic concurrency regression tests in `agent/internal/governor/adaptation_test.go` (`TestAdaptationManager_ConcurrentRegisterAndTransition_NoStaleNormal`, `TestAdaptationManager_DeduplicateRegistration`, `TestAdaptationManager_NoDeadlockOnReentrantQuery`) passing with 0 data races under `-race`.
  2. **YARA-X File Read Amplification Elimination & Event-Scoped Bounded Cache**:
     - Implemented `agent/internal/detection/artifact_cache.go`: caches preallocated bounded artifact slices scoped by `(eventID, path)` with bounded preallocation up to 50 MB (`MaxArtifactSizeBytes`).
     - Verified in `TestYaraRule_64RulesWorkloadEvaluatesArtifactOnce`: 64 dynamic YARA rules evaluating a 5 MB artifact execute with exactly 1 disk read and 63 cache hits (64x reduction in disk I/O and heap allocations).
     - Engine evaluation safely purges the event's memory via `defer ClearArtifactCache(ev.EventID)` upon evaluation completion.
  3. **Cumulative Scan Duration Budget & Bounded Compilers**:
     - Added `DefaultMaxCumulativeScanDuration = 2500 * time.Millisecond` in `agent/internal/detection/engine.go` to halt runaway rule evaluation if cumulative scanning takes longer than 2.5 seconds. Telemetry event durability and prior findings are strictly preserved.
     - Added `PerRuleScanTimeout = 1 * time.Second` and `scanner.Destroy()` via defer to immediately release native scanner memory.
     - Enabled `yara_x.EnableIncludes(false)`, `yara_x.ErrorOnSlowPattern(true)`, and `yara_x.ErrorOnSlowLoop(true)` in `NewYaraRule` to reject slow regex patterns, slow loops, and include directives before scanning begins.
  4. **Compilation Timeout Wait Deadline & CGO Boundary**:
     - Documented the architectural CGO non-preemption boundary in `loader_cgo.go`. CompilationTimeout serves as an authoritative wait deadline for the caller. Done channels are buffered (capacity 1) to eliminate worker goroutine leaks.
  5. **Rule Bundle Trust Boundary & Symlink Sandboxing**:
     - Documented in `manifest.go`, `loader_cgo.go`, and `loader_nocgo.go` that SHA-256 verifies local file integrity against manifest declarations, while publisher authentication is an explicit Phase 9 PKI gate. Dynamic rule directories must be restricted to root/Administrator permissions on the local OS.
     - Added `os.Lstat` verification on `rules_dir` in `LoadAndValidateManifest` to reject directory symbolic links.
  6. **Linux Shell Scripts CRLF Normalization & .gitattributes**:
     - Normalized `scripts/verify-linux.sh`, `tools/validate_linux_usb.sh`, and `tools/build_linux_usbvalidator.sh` from CRLF to LF.
     - Added `*.sh text eol=lf` to `.gitattributes`.
     - Verified clean syntax on all three scripts via `bash -n` (exit code 0).
  7. **Endpoint Runtime Governor Integration Clarification**:
     - Updated `agent/cmd/endpoint/main.go` logging and commentary to clearly distinguish completed collector adaptation infrastructure (fully registered and active) from active runtime autonomous daemon enforcement (on-demand mode; background loop only active in observational `-measure-duration` mode).
     - Preserved `StorageBudgetBytes: 0` to ensure automated storage pressure evaluation remains safely gated pending hardware qualification.
  8. **Comprehensive Verification**:
     - All 15 runnable checks in `scripts/verify-phase4.ps1 -Race -NativeDetection` pass cleanly.
     - Full Go unit/integration test suites passing under Go 1.26 with race detector (`-race`) and native `libyara_x_capi` 1.20.0.
     - Frontend dashboard build and lint passing with 0 errors/warnings.

## Phase 4 Native YARA-X Verification, Governor Race Analysis & Storage Budget Calibration (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Phase 4 Status**: Remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5 until physical low-spec hardware qualification and storage budget calibration are performed.
- **Key Deliverables & Verification Outcomes**:
  1. **Native YARA-X Compilation & Execution (CGO Enabled)**:
     - Discovered local MSYS2 MinGW-w64 toolchain (GCC 16.1.0, Target `x86_64-w64-mingw32`) and native `libyara_x_capi` 1.20.0 in `C:\msys64\mingw64`.
     - Implemented `TestLoadDynamicRules_EndToEndNativeExecution` in `agent/internal/detection/loader_cgo_test.go`: proves dynamic manifest loading, native rule compilation, positive artifact matching, derived finding generation (`RuleID`, `RuleVersion`, `evidence_event_ids`), and negative match rejection on harmless artifacts.
     - Ran native YARA-X component workload tests (`TestWorkload_YaraX_ComponentIntegration_PositiveVersusHarmlessDetection`): 30 harmless events (avg 3.8ms scanner, 591µs pipeline), 30 detection events (avg 605µs scanner, 1.03ms pipeline, 2.03x storage amplification), 100% durable event accounting.
     - Ran Go race detector across Governor, EventQueue, Integration, and Native YARA-X workloads under CGO: 0 data races.
  2. **Security & Concurrency Refinements**:
     - Added strict 64-character hexadecimal decoding verification in `agent/internal/detection/manifest.go` (`hex.DecodeString`) to reject non-hex SHA-256 strings before file inspection.
     - Refined lock scope in `agent/internal/governor/adaptation.go`: `c.SetResourceState(currentState)` is called outside `AdaptationManager.mu` to guarantee lock inversion freedom.
     - Updated `scripts/verify-phase4.ps1` to auto-discover both `C:\msys64\mingw64` and `C:\msys64\ucrt64`.
     - Ran `scripts/verify-phase4.ps1 -Race -NativeDetection`: 15/15 runnable checks PASS; 1 dependency gate (Linux runtime execution) explicitly reported as BLOCKED as expected on Windows host.
  3. **Backend Integration & Docker Infrastructure Blocker**:
     - Verified Docker Desktop installation (`Version: 29.7.2`).
     - Blocker identified: `com.docker.service` (Docker Desktop Service) is stopped and cannot be started without Windows Administrator privileges (`Cannot open com.docker.service service on computer '.'`). Consequently, the Docker engine named pipe (`//./pipe/dockerDesktopLinuxEngine`) is unavailable.
     - Clear Windows instructions provided for launching Docker Desktop elevated to start Compose services (`5433:5432` PostgreSQL, `6379:6379` Valkey).
  4. **Phase 4 Resource Qualification & Anti-Extrapolation Rule**:
     - Ran real bounded endpoint measurement mode (4s duration, 2s interval) producing structured report (`windows_qualification_report.json`).
     - Result: `cpu_percent` 0.19%, `rss_bytes` 77.1 MB, `persistence_bytes` 3.4 MB (WAL), `queue_depth` 0, 0 dropped events.
     - Qualification Finding: Current machine (16 logical CPUs, 8 GB RAM, NVMe SSD) is decidedly NOT representative of the target low-spec OT gateway (2 vCPU, 2-4 GB RAM, eMMC). Per `low_spec_acceptance_criteria.md`, workstation measurements are documented strictly as preliminary pipeline validations, not physical low-spec hardware qualification.
  5. **Storage Budget Calibration Policy**:
     - Analyzed real observed persistence growth: baseline 418 KB, 30 harmless events (+360 KB), 30 detection events (+804 KB with 2.03x amplification), WAL expansion up to 3.4 MB.
     - Proposed defensible budget policy: 100 MiB default persistence budget (70 MiB soft SQLite quota, 30 MiB WAL/spill headroom; 70% Saver threshold, 90% Emergency threshold) for standard OT gateways; 50 MiB for embedded nodes.
     - Identified evidence gaps: long-duration WAL checkpointing behavior and partition free-disk sensing.
     - Invariant preserved: `StorageBudgetBytes: 0` remains configured in production pending formal policy approval.

## Phase 4 Dynamic YARA-X Rule Loader & Safe Resource Governor Adaptation (2026-11-11)
- **Status**: Completed on branch `feature/phase-4-rules-governor-completion`.
- **Phase 4 Status**: Remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5 until physical low-spec hardware qualification and storage budget calibration are performed.
- **Key Deliverables & Implemented Features**:
  1. **Manifest-Backed YARA-X Rule Loader (`agent/internal/detection/`)**:
     - Spec and schema: `docs/implementation/phase_4_optional_yarax_rules_dir_design.md`.
     - Manifest schema verification: `agent/internal/detection/manifest.go` enforces mandatory `manifest.json` with `manifest_version: "1.0"`, bounds rules to $\le 64$, bounds individual rule file size to $\le 256\text{ KiB}$, and bounds manifest size to $\le 512\text{ KiB}$.
     - Strict path sandboxing: rejects directory traversal (`..`), forward/backward slashes, volume specifiers (`:`), and symbolic links (`os.ModeSymlink`). Requires `.yar` or `.yara` extensions.
     - Cryptographic integrity: strictly verifies computed SHA-256 digests against manifest declarations; tampered files or checksum mismatches fail bundle validation and abort loading.
     - Pure-Go / CGO portability:
       - `loader_cgo.go` (`//go:build cgo`): compiles validated sources under a 5.0s compilation timeout. Implements degraded startup: individual rule compilation errors are logged as observable warnings without failing the entire bundle, appending valid rules to `activeRules`.
       - `loader_nocgo.go` (`//go:build !cgo`): runs full bundle manifest and integrity checks. When valid, returns an explicit operational warning stating CGO/native YARA-X is disabled in this binary, preventing silent false-positives while maintaining clean cross-compilation on platforms without 64-bit C toolchains.
     - Built-in baseline preservation: `RealIOCExecRule` (`LOCAL-IOC-EXEC-001`, pure Go) remains unconditionally active.
     - Configuration precedence: CLI flag `-rules-dir` takes strict precedence over `agent.json:rules_dir`.
  2. **Safe Resource Governor Adaptation (`agent/internal/governor/adaptation.go`)**:
     - `AdaptableCollector` interface and `AdaptationManager`: coordinates synchronous, non-blocking state propagation from `governor.Transition` to registered non-critical collectors.
     - Safety-Critical Invariant: Safety-critical OT security collectors (`process`, `network`, `usb`) do NOT implement `AdaptableCollector` and are NEVER suspended or throttled regardless of host pressure.
     - Non-Critical Telemetry Adaptation:
       - `filesystem.Collector`: In `StateNormal`, all events are admitted. In `StateResourceSaver`, high-frequency `FILE_MODIFY` events are throttled/dropped (recorded in `DroppedEventsTotal()`), while structural mutations (`FILE_CREATE`, `FILE_DELETE`, `FILE_RENAME`) are admitted. In `StateEmergency`, non-critical filesystem collection is completely suspended, protecting host disk/queue capacity.
       - `inventory.Collector`: In `StateNormal`, standard periodic snapshots execute. In `StateResourceSaver`, periodic snapshot frequency is throttled (50% deferred, doubling effective interval). In `StateEmergency`, periodic snapshot collection is suspended (recorded in `SkippedCyclesTotal()`).
     - Recovery: Dynamic transitions back to `StateNormal` restore full event processing and scheduling.
  3. **Verification Suite**:
     - Full Go unit and integration test suite passing with `CGO_ENABLED="0"` (all 20+ packages).
     - `go vet ./...` clean with zero warnings.
     - Code formatting: `gofmt -l` clean.
     - Frontend dev server running on `http://localhost:5173/` (Vite v8.2.2).
     - Frontend validation: `npm test` (request isolation), `oxlint` (0 errors, 0 warnings), production build `tsc -b && vite build` passing cleanly.

## Phase 4 Qualification & Evidence Hardening Checkpoint (2026-11-10)
- **Status**: Completed on branch `fix/correctness-remediation-checkpoint`.
- **Phase 4 Status**: Remains **OPEN**. Do not calibrate governor thresholds or begin Phase 5.
- **Key Deliverables & Harness Corrections**:
  1. **Hardened Linux Runtime Verification Harness (`scripts/verify-linux.sh`)**:
     - Accepts an explicit external target directory (`$1` or `EVIDENCE_EXPORT_DIR` / `OUTPUT_DIR`).
     - Enforces exclusive directory creation (`RUN_DIR="${TARGET_BASE_DIR}/linux_${TIMESTAMP}_${SHORT_REV}"`), refusing overwrite if the directory already exists.
     - Inspects and records environment metadata: source revision, clean/dirty state, OS/kernel (`uname -a`), Linux distro (`/etc/os-release`), Go toolchain (`go version`), CGO environment, and native library availability (`pkg-config --modversion yara_x_capi`).
     - Performs pre-execution and post-execution source boundary checks; flags any dirty state or revision change as invalidating.
     - Runs all tests with `-count=1` and explicit timeouts (`-timeout 60s` / `-timeout 120s`).
     - Saves exact commands, timestamps, real exit codes, and raw stdout/stderr across `commands.log` and `transcript.log`.
     - Distinguishes `PASS`, `FAIL`, and `BLOCKED` in summary tables and returns nonzero exit code (code 2) when mandatory dependencies are blocked.
     - Replaced unsupported `-version` flag probe with binary provenance capture via `go version -m` (`endpoint_metadata.txt`) and a bounded harmless monitoring run (2s duration, 1s interval) in an isolated directory, verifying exit code 0 and valid report generation (`linux_smoke_report.json`).
  2. **Fresh Linux Runtime Evidence (`linux_20261110_103917_57a49bd0`)**:
     - Executed natively in WSL2 Ubuntu (`Linux LAPTOP-I95U6305 6.6.87.2-microsoft-standard-WSL2`, Go 1.26.0) from clean committed revision `57a49bd004c4818b6da982606ba7e202cb7d1112`.
     - Results: Core Storage (PASS), EventQueue (PASS), Governor (PASS), ResourceReport (PASS), Forwarder (PASS), Ingestion (PASS), Delivery Boundaries & Crash Regressions (PASS), Diagnostic Retention & Error Regressions (PASS), CGO Race Detector on Governor/EventQueue/Storage (PASS), Native Linux Endpoint Build (PASS), Binary Provenance (PASS), Bounded Runtime Smoke Run (PASS), Smoke Report Verification (PASS).
     - Native YARA-X library and component workload gates are truthfully reported as `BLOCKED` because `libyara_x_capi` is not installed on this local WSL host (it is built from source in Linux CI via `cargo cinstall`).
     - Preserved earlier cached partial log as historical evidence at `docs/evidence/phase4/historical/linux_runtime_verification_4a68a80_cached.txt`.
     - Full fresh run artifacts imported into `docs/evidence/phase4/runs/linux_20261110_103917_57a49bd0/`.
     - Notice: WSL2 results verify OS subsystem correctness, not physical low-spec hardware qualification.
  3. **Strict Accepted Evidence Provenance (Dirty Override Eliminated)**: Removed `ALLOW_DIRTY_EVIDENCE` from the accepted qualification evidence path. Accepted evidence export (`EVIDENCE_EXPORT_DIR` or `EVIDENCE_EXPORT_TO_REPO=true`) strictly rejects any dirty working tree (`preCheck.Dirty` or `postCheck.Dirty`), failing immediately with `OutcomeInvalid`. Added regression `TestYaraX_QualificationEvidenceRefusesDirtyOverride_RetainsDiagnostics` proving that even with `ALLOW_DIRTY_EVIDENCE=true` in the environment, export is refused, 0 evidence files are written to the target export directory, and failure diagnostics are retained under `invalid_<runID>` with an `INVALID` manifest.
  4. **Dual-Cause Diagnostic Error Propagation**: Replaced every discarded `diagMgr.FinalizeFailure` result in `workload_detection_yarax_test.go` with `failWithDiagnostics(outcome, reason, origErr)`. When diagnostic persistence fails (e.g., an unwritable persistent diagnostic root), both the original workload/provenance failure AND the diagnostic retention failure are visibly reported in the test log (`t.Fatalf("%s: %v (CRITICAL: diagnostic retention also failed: %v)")`), and the test exits nonzero. Added regression `TestWorkload_YaraX_DiagnosticFinalizationFailure_PreservesBothCauses` verifying both causes are visible and exit code is nonzero.
  5. **Diagnostic Error Propagation & Harness Finalizer**: Updated `RunDiagnosticManager.FinalizeFailure` in `agent/internal/integration/provenance_helpers.go` to explicitly capture read, write, copy, and close errors, joining them with the original failure via `errors.Join`. Partial reports are ONLY listed in `manifest.PartialReports` if their exclusive copy succeeds. Added `RegisterTestingFinalizer(t)` to guarantee assertion failures, parsing errors, or early returns retain complete diagnostic manifests, command transcripts, and staged partial reports outside temporary test directories. Added explicit subtest failure guards in `workload_reports_test.go` preventing failed subtests from exporting accepted evidence runs. Added regression test `TestDiagnosticErrors_WriteAndCopyFailure` asserting behavior when diagnostic roots are unwritable or partial reports are locked/unreadable.
  6. **Retention After Actual Testing Framework Cleanup**: Replaced direct `os.Exit` calls in child helper tests with `t.Fatalf`, allowing the Go testing framework to execute all registered `t.Cleanup()` callbacks and remove `t.TempDir()`. In `TestDiagnosticRetention_FailedAndInvalidRuns`, the parent test verifies the child process exited nonzero, asserts that child temporary artifacts were cleaned up by the testing framework, and proves that persistent failure diagnostics remain intact outside the child temp directory.
  7. **Persisted Detection Component Evidence**: Updated `workload_detection_yarax_test.go` to export comprehensive YARA-X component JSON evidence exclusively to `docs/evidence/phase4/runs/<runID>/yarax_component_evidence.json` (or `EVIDENCE_EXPORT_DIR`). The artifact records exact source git revision (`source_revision`), dirty state (`dirty: false`), Go toolchain, native `libyara_x_capi` version, raw nanosecond observation slices, Nearest-Rank summaries, asserted source and finding IDs, storage metrics (2.03x amplification ratio), and explicit boundary definitions. Added `TestWorkload_YaraX_ComponentEvidenceExport` regression proving exclusive creation and overwrite refusal.
  8. **Removal of Double Scanning from Pipeline Measurements**: Separated detection evaluation into two distinct, clearly labeled experiments:
     - *Experiment 1 (Pure Rule Scanner Benchmark)*: Stated warm-up (5 harmless + 5 malicious), followed by direct in-memory `yaraRule.Evaluate(ev)` evaluation of 30 harmless (avg 1.29ms) and 30 malicious events (avg 995µs), checking scanner errors and verifying match conditions without SQLite or ingestion hooks.
     - *Experiment 2 (Pipeline Ingestion & Durability Benchmark)*: Evaluates full `OnCommitted -> detEngine.Evaluate(ev)` pipeline via `countingRuleWrapper`, strictly asserting exactly 1 rule evaluation per event in both harmless (`countingRule.Count() == 30`, 0 findings) and malicious phases (`countingRule.Count() == 30`, 30 derived findings with deterministic UUIDv5 identities and causal linkage). Verified post-close independent SQLite reopen durability.
  9. **Bounded and Reaped Crash Subprocesses**: Wrapped external crash test processes in `ManagedCrashProcess` in `delivery_boundaries_test.go` with 20-second context deadlines, bounded stdout/stderr buffers, immediate `t.Cleanup` registration, guaranteed single reap via `sync.Once` with a 5-second wait deadline, and barrier file write failure checking. Asserted exact event IDs, sequence numbers (1, 2, 3), and `PENDING` states after recovery across storage crash, uncommitted transaction rollback, and in-flight forwarder crash tests. Explicitly documented that process termination tests OS-level crashes (SIGKILL / TerminateProcess) and does not establish physical power loss or hardware cache durability.
  10. **Full Verification**: All checks in `scripts/verify-phase4.ps1 -Race -NativeDetection` pass with 100% success under local UCRT64 CGO toolchain (saved in `docs/evidence/phase4/verification_latest.txt`), accurately flagging Linux Runtime Execution Gate as `BLOCKED` until Linux CI environment satisfies all dependencies.
- **Next Checkpoint**: Prepare the bounded opt-in endpoint YARA-X rule-loading design (`--rules-dir`) for review. Do not implement before review.

## Phase Status
- **Phase 0 (Bootstrap)**: COMPLETE
- **Phase 1 (Vertical Slice)**: COMPLETE
- **Phase 2A (Agent Foundation)**: COMPLETE
- **Phase 2B (Agent Storage & Integrity)**: COMPLETE / FROZEN
- **Phase 2C.0 (Process Telemetry Contract)**: COMPLETE
- **Phase 2C.1 (Process Lifecycle Engine)**: COMPLETE
- **Phase 2C.2 (Linux Process Collector)**: COMPLETE
- **Phase 2C.3 (Windows Collector)**: COMPLETE (Windows snapshot/reconciliation)
- **Phase 2C.4 (Cross-Platform Validation)**: COMPLETE / CLOSED
- **Phase 2C.5 (Endpoint Runtime Wiring & Integration)**: COMPLETE
- **Phase 2C (Overall)**: COMPLETE
- **Phase 2D (Filesystem Telemetry)**: COMPLETE
- **Phase 2E.1 (Inventory Collector)**: COMPLETE
- **Phase 2E.2 (Network Collector)**: COMPLETE
- **Phase 2E.3.1 (Windows USB)**: COMPLETE (Physical Win32 events captured via real-host testing)
- **Phase 2E.3.2 (Linux USB)**: COMPLETE (Real-Host Validated)
- **Phase 2E.4 (Cross-Source Regression & Data Integrity)**: COMPLETE / FROZEN
- **Phase 2 (Overall)**: COMPLETE / FROZEN

## Phase 3 Status
- **Phase 3 (Detection Core)**: COMPLETE
  - **Gate 1 (Boundary Setup)**: CLOSED
  - **Gate 2 (Foundation Hardening)**: CLOSED
  - **Gate 3 (Detection Engine Robustness)**: CLOSED

## Out-of-Sequence Preparatory Work
- **Phase 3.1A / Phase 3.1B (Passive Capture & Modbus/TCP Foundation)**: OUT-OF-SEQUENCE PREPARATORY WORK / FROZEN. Recorded as "out-of-sequence preparatory OT sensing work already present in the repository". It is preserved without extension. It does not alter the official phase sequence automatically.

## Official Next Phase
- **Phase 4 (Rural Hardening)**: The official next milestone per `docs/implementation/roadmap.md` and master prompts.
- *Note*: No Phase 2F, 2G, or 2H exist. Resource governor belongs to Phase 4 (Rural Hardening).

---

## Phase 2E.4 Final Closure Record

### 1. Error Cause Preservation
- Storage error wrapping now preserves both `ErrStoreFailedBeforeCommit` and underlying context cancellations:
  `fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)`.
- Asserted deterministically in unit tests:
  - `errors.Is(err, ErrStoreFailedBeforeCommit) == true`
  - `errors.Is(err, context.Canceled) == true`

### 2. Event ID Ownership & Invariants
- All 6 active collectors (Process, Filesystem, Inventory, Network, USB Windows, USB Linux) strictly generate `event_id` (UUID v4) prior to queuing into `centralEvents`.
- SQLite storage strictly rejects empty `event_id` (`ErrStoreFailedBeforeCommit`) and never fabricates replacement identities.
- Idempotent upsert preserves `event_id` through bounded retries. Obsolete/dead event ID generation code removed.

### 3. Shared Production Ingestion Engine
- Extracted `agent/internal/ingestion/engine.go` providing one authoritative ingestion loop used identically by:
  - `agent/cmd/endpoint/main.go` (production runtime)
  - `agent/internal/integration/ingestion_test.go` (focused integration suite)
  - `agent/internal/integration/cross_source_test.go` (broad cross-source regression suite)
- Completely eliminated production logic duplication across test suites.

### 4. Global Shutdown Semantics & Drain Boundary
- Shutdown is governed by a single global 10-second drain deadline:
  - Collectors stop immediately upon lifecycle cancellation (`ctx.Done()`).
  - Remaining `centralEvents` (bounded at 200) are drained under a context derived from the global deadline.
  - The deadline never resets per event.
  - In-flight cancellations with `FAILED_BEFORE_COMMIT` and `context.Canceled` are retried under the global drain context with the SAME `event_id`.
  - Uncommitted events remaining after global deadline expiration transition to observable terminal handling (`FAILED_BEFORE_COMMIT`); no events are silently discarded.

### 5. DLQ & Recovery Semantics
- UNCERTAIN outcomes trigger bounded retry (3 attempts) preserving the original `event_id`.
- DLQ records serve strictly as recovery metadata keyed by `event_id` (not a new telemetry event).
- DLQ context derives from the active store context (no `context.Background()` escapes).
- Emergency spill to disk is best-effort fallback before terminal exit.

### 6. Broad Cross-Source Regression Gate
- Comprehensive regression suite in `agent/internal/integration/cross_source_test.go` covering all 6 sources:
  1. Process Collector
  2. Filesystem Collector
  3. Inventory Collector
  4. Network Collector
  5. Windows USB (live or simulation harness)
  6. Linux USB (appropriate platform path)
- Validated:
  - Concurrent collection across all sources under active load.
  - Channel pressure against exact production capacity (200).
  - Durable SQLite state verification via direct row count and query inspection.
  - Storage contention across 10 concurrent goroutines storing 300 events with 0 errors/deadlocks.
  - Shutdown under active collection and blocked storage conditions.

### 7. Acceptance Criteria Verification
- **AC-1 (No Silent Drops)**: PASS. Arbitrary 2s timeout eliminated; natural backpressure and global bounded drain enforced.
- **AC-2 (Strict Event ID Ownership)**: PASS. All collectors assign `event_id`; SQLite validates non-empty.
- **AC-3 (Event ID Preservation)**: PASS. Same `event_id` preserved across retries and DLQ recovery.
- **AC-4 (Single Global Shutdown Deadline)**: PASS. 10s drain boundary without per-event reset.
- **AC-5 (Explicit Terminal Handling)**: PASS. Events after deadline expire with explicit terminal failure.
- **AC-6 (No Fabricated DLQ Identity)**: PASS. DLQ recovery strictly preserves original `event_id`.

## Known Platform Limitations
- **Race Detector Toolchain**: `go test -race ./...` on local Windows MinGW fails due to toolchain limitation (`cc1.exe: sorry, unimplemented: 64-bit mode not compiled in`). Linux CI race validation is configured in the CI workflow and has been verified.

## Phase 3 Gate 4 Status
- Gate 4: CLOSED
- Linux race: VERIFIED
- Real YARA-X Linux CI: VERIFIED

## Official Next Phase
Phase 4: ACTIVE
Phase 4.1 / Gate 1: CLOSED
Phase 4.2: CLOSED
Phase 4.3 — Real Resource Signal Collection: IN PROGRESS (Acceptance Blockers Identified)
- **Phase 4.3.1 (OS Provider Contract & Mock Verification)**: CLOSED
- **Phase 4.3.2 (Windows OS Resource Provider)**: CLOSED (cumulative source review approved; CPU continuity, overflow guards, storage configuration integrity, and checked storage accumulation verified under Windows UCRT64/CGO)
- **Phase 4.3.3 (Linux OS Resource Provider)**: CLOSED (cumulative source review approved; CPU continuity, overflow guards, RSS estimate/overflow guards, regular-file storage checks, storage configuration integrity/defensive copy, real Linux-source smoke test, sleep-free deterministic clock advancement, and checked storage accumulation verified under Ubuntu Go 1.26)
- **Phase 4.3.4 (Resource Signal Wiring & Integration)**: PARTIAL / ACCEPTANCE BLOCKERS IDENTIFIED:
  - **OS Resource Providers**: COMPLETED.
  - **On-Demand Coordinator Integration**: COMPLETED STARTUP BASELINE (constructed in main.go; invokes initial baseline Step synchronously at startup to prime CPU continuity and sample initial metrics; ongoing runtime invocation remains uninvoked pending Phase 4 batch/lifecycle policy).
  - **Continuous Endpoint Sampling**: NOT ENABLED (unapproved background 5s ticker removed from endpoint runtime).
  - **Storage-Pressure Policy**: UNRESOLVED (missing authoritative persistence budget policy; StorageBudgetBytes remains 0, leaving storage pressure blocked).
  - **Governor Race Validation**: PENDING CI EXECUTION (dedicated governor race step added to .github/workflows/ci.yml; awaiting Linux CI run).

Phase 4.3 remains open until storage budget policy is established and CI race test evidence is collected. See docs/implementation/phase_4_3_4_resource_signal_wiring.md.

The next Phase 4 work is to benchmark representative low-spec endpoints, calibrate provisional thresholds, and define safe enforcement and priority behavior against the Phase 4 gate-0 acceptance criteria.

## 2026-11-01 Targeted Source Audit (non-phase changing)

A maintenance review of the exported ZIP corrected emergency-spill append durability,
server ingress bounding/validation, event VARCHAR length validation,
read-handler row scanning, consumer restart recovery/cancellation,
endpoint configuration validation, and the dashboard's same-origin polling flow.
The full Go 1.26 test matrix, PostgreSQL/Valkey integration suite, and npm build
remain **unverified** in this review environment; they must be run on a properly
provisioned host/CI before a production-readiness claim. See
`docs/implementation/2026-11-01-project-audit.md`. Existing Phase 4
acceptance blockers are unchanged.


## 2026-11-01 Phase 4 Correctness-Remediation Checkpoint (non-phase changing)

A focused correctness remediation checkpoint was executed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

### 1. Authoritative Endpoint Identity
- **Defect/Risk**: Endpoint startup previously generated an ephemeral identity from file prior to storage initialization; SQLite subsequently migrated or retained its own authoritative identity and unlinked the file, allowing subsequent restarts or conflicting files to drift runtime and health identities.
- **Remediation**:
  - SQLite storage (`agent_state`) is established as the sole authoritative source of truth for runtime consumers (`db.GetDeviceID()`).
  - Added accessor `healthMgr.DeviceID()` in `agent/internal/health/health.go` ensuring health reporting stays synchronized with SQLite.
  - Ingestion engine explicitly binds `AssetID` matching `db.GetDeviceID()`.
  - Added comprehensive multi-boot regression test in `agent/internal/ingestion/engine_test.go` (`TestIngestion_EndpointIdentityLifecycleAcrossRestarts`) proving:
    1. First boot: legacy identity migrated into SQLite and unlinked.
    2. Second boot: missing legacy file successfully opens existing SQLite database and preserves identity and sequence continuity (`SeqNo = 2`).
    3. Third boot: conflicting legacy `identity.json` file is ignored, SQLite retains authoritative identity, rogue file is unlinked, and sequence continuity (`SeqNo = 3`) is preserved without altering historical events.
    4. Fourth boot: corrupt/malformed legacy file is unlinked, SQLite opens normally, sequence continuity (`SeqNo = 4`) and health identity remain consistent.

### 2. Deterministic Retry Eligibility
- **Defect/Risk**: `GetPendingEvents` evaluated retry eligibility using driver-dependent time representation or host clock (`CURRENT_TIMESTAMP`), causing potential flakiness around date boundaries, timezone offsets, and high attempt backoffs. Tests previously relied on fake `UPDATE events SET next_attempt_at = NULL` manipulation.
- **Remediation**:
  - Added thread-safe deterministic clock seam `s.getClock()` and `s.SetClock(clock func() time.Time)` in `SQLiteStorage`.
  - Standardized all retry timestamp persistence and queries to UTC formatted string (`2006-01-02 15:04:05`) evaluated via parameterized SQL: `AND (next_attempt_at IS NULL OR datetime(next_attempt_at) <= datetime(?))`.
  - `MarkFailed` computes bounded exponential backoff clamped at 1 hour using the deterministic UTC clock.
  - Added `TestStorage_RetryEligibility_DeterministicClock` in `sqlite_test.go` validating ineligibility before deadline, eligibility at/after deadline, non-UTC timezone offsets (`+05:30 IST`), UTC midnight date-boundary rollover (`23:59:30 UTC -> 00:00:15 UTC`), and database reopen schedule preservation.
  - Updated `offline_test.go` integration tests to advance the deterministic clock rather than clearing database columns.

### 3. Idempotency Before Quota Side Effects
- **Defect/Risk**: Event duplicate check previously risked triggering quota pruning or failing with false quota exhaustion before checking whether the incoming event was already committed or dead-lettered.
- **Remediation**:
  - `SQLiteStorage.Store` checks both `events` and `dead_letter_queue` tables for duplicate `event_id` and matching serialized payload BEFORE calling `enforceQuota`.
  - Added `TestStorage_IdempotencyDLQ_IntegrityAndPressureContract` proving identical retries under severe quota pressure succeed without pruning or seq_no changes, while payload conflicts return explicit integrity errors without corrupting evidence.

### 4. Dashboard Read Contract
- **Defect/Risk**: Dashboard lacked configurable API base, had fixed endpoints, and triggered cascading render warnings in OxLint due to synchronous state resets inside `useEffect`.
- **Remediation**:
  - Provided configurable API base supporting `VITE_API_BASE_URL` environment variable and runtime UI input bar.
  - Properly encoded `tenant_id` query parameter (`encodeURIComponent`) on `/v1/events` and `/v1/alerts`.
  - Added visible error banner displaying HTTP error status and body.
  - Eliminated synchronous `setState` in `useEffect` by moving reset logic into input change handlers (`handleTenantChange`, `handleApiBaseChange`), resolving OxLint warnings.
  - Verified dashboard: 0 lint errors, 0 warnings, build succeeded.

### 5. Unified Phase 4 Verification Harness
- Created `scripts/verify-phase4.ps1` supporting `-Race` and `-NativeDetection` flags.
- Reports environment-blocked dependencies (local Windows MinGW missing 64-bit CGO/gcc compiler, missing local `pkg-config`/`yara_x_capi`) separately from runnable tests without substituting stubs or weakening assertions.
- Verification results: All runnable checks PASSED (100%).

### 6. Remaining Acceptance Gaps (Phase 4 Remains OPEN)
- Authoritative storage budget policy (`StorageBudgetBytes`) remains unresolved.
- Calibration of resource thresholds from real low-spec endpoint hardware benchmarks.
- Explicit real detection workload and queue-age/recovery measurements.
### 6. Remaining Acceptance Gaps (Phase 4 Remains OPEN)
- Authoritative storage budget policy (`StorageBudgetBytes`) remains unresolved.
- Calibration of resource thresholds from real low-spec endpoint hardware benchmarks.
- Explicit real detection workload and queue-age/recovery measurements.
- Safe resource adaptation and priority queue enforcement.

## 2026-11-01 Phase 4 Bounded Measurement-Readiness Checkpoint (non-phase changing)

A focused measurement-readiness checkpoint was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

### 1. Repository Provenance & Baseline Relationship
- **Repository Path**: `D:\Desktop\OT-SOC\redcyberfox-ot-soc`
- **Active Branch**: `fix/correctness-remediation-checkpoint`
- **Remotes**: `origin: git@github.com:kevhim/OTSOC.git`, `otsoc: git@github.com:kevhim/OTSOC.git`
- **Ancestry**: The previous Phase 4 reference commit `57e8b4b` on `feature/phase-4-3-4-resource-wiring` is an ancestor of `main` (merged via PR #2 at `2eb305d`). `fix/correctness-remediation-checkpoint` branched from `main` at `cd08520` (incorporating PR #2, #3, #4, and #5) and contains commits `bb02344` (correctness fixes) and `1eaa923` (UCRT64 CGO toolchain discovery for race and native detection).

### 2. Accounting of Measurement Capabilities
- **`agent/cmd/resourcebench`**: MISSING. Zero occurrences across all git branches/commits; never existed in repository.
- **`agent/internal/resourcereport`**: MISSING. Zero occurrences across all git branches/commits; never existed in repository.
- **Endpoint measurement options (`-measure-duration`, `-measure-interval`)**: SUPERSEDED / IMPLEMENTED. Implemented in `agent/cmd/endpoint/main.go` as a dedicated bounded measurement mode. Defaults to 0 (normal runtime remains completely passive without background tickers).
- **Report destination isolation & bounded output**: MISSING dedicated file sink; current console logger outputs bounded `[MEASUREMENT SAMPLE #N]` snapshots.
- **Single global shutdown drain deadline**: PRESENT. Enforced in `agent/cmd/endpoint/main.go` (10s timer on `drainCtx`) and `agent/internal/ingestion/engine.go` (global drain boundary).
- **Bounded forwarder response reads**: PRESENT. Enforced in `agent/internal/forwarder/forwarder.go` via `io.LimitReader(resp.Body, 64*1024)` to cap HTTP response reads.
- **Measurement documentation & raw evidence**: MISSING raw empirical datasets; provisional metrics and contract defined in `phase_4_gate_0_resource_governor.md`.

### 3. Sampling Semantics & Execution Model
- **Periodic Ticker Removal**: Commit `ba41e75` removed the unapproved 5-second background sampling ticker per Architecture Rules 1 and 4, and Gate-0 Section 10 (prohibiting unapproved background polling).
- **Execution Model**: Normal runtime calls `Coordinator.Step` synchronously once at startup to establish CPU continuity baselines. Describing startup-only invocation as "continuous monitoring" is architecturally inaccurate.
- **Bounded Measurement Mode**: Configured via `-measure-duration` and `-measure-interval`. Spawns a bounded goroutine invoking `governor.RunSampling`, logging structured metrics snapshots, and initiating clean shutdown upon completion. Normal production runtime (`-measure-duration 0`) remains completely passive and unaffected. Resource enforcement remains strictly observational.

### 4. Dashboard Request Isolation Verification
- **Defect/Risk**: Rapid tenant switching in the dashboard could cause delayed responses from Tenant A to arrive after Tenant B was selected, corrupting UI state with stale data.
- **Remediation**: Added `queryGenRef` (`useRef<number>(0)`) in `dashboard/src/App.tsx`. Both `/v1/events` and `/v1/alerts` responses verify `!abortController.signal.aborted && currentGen === queryGenRef.current` before committing state.
- **Verification**: Added `dashboard/src/request_isolation.test.mjs` verifying that delayed Tenant A responses are discarded and Tenant B responses are committed cleanly. Ran `npm --prefix dashboard test` (1/1 PASS).

### 5. Storage Budget Contract Specification
- **SQLite Soft Quota (50 MiB)**: Pruning threshold internal to SQLite (`enforceQuota` in `sqlite.go`) targeting low-priority unforwarded events (DEBUG/INFO/WARNING).
- **Total Persistence Footprint**: Sum of physical regular-file sizes: `agent.db` + `agent.db-wal` + `agent.db-shm` + `agent_emergency_spill.log`.
- **Reserved Headroom**: Minimum physical host disk free space reserved for host OS and industrial control processes.
- **Physical Free-Disk Observations**: OS-level free space queries. Missing or failed measurements must be reported with `Valid: false`, never zero or infinite.
- **Hard Enforcement (Future Work)**: In Phase 4.3, enforcement remains observational. `StorageBudgetBytes` remains 0 until calibrated against realistic OT workloads and hardware constraints.

### 6. Real Detection Workload Specification
- **Active Rule**: Production endpoint (`agent/cmd/endpoint/main.go`) loads only `RealIOCExecRule` (`LOCAL-IOC-EXEC-001`, `v1.0`, `CRITICAL`), which evaluates `ev.Metadata["executable_path"] == "/opt/malicious/bin/miner"`.
- **Finding Generation**: Deterministic UUIDv5 finding identity based on tenant, rule ID, rule version, and evidence event ID; stored durably as `detection/finding`.
- **Native YARA-X Separation**: Native YARA-X rules (`YaraRule`) compile under CGO with `libyara_x_capi` (v1.20.0) but are NOT loaded by default on ordinary endpoints. Active detection is not inferred from native linkage.

### 7. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS (including UCRT64 64-bit CGO race detection and native YARA-X suite).
- `npm --prefix dashboard test`: PASS.
- `npm --prefix dashboard run lint`: PASS (0 errors, 0 warnings).
- `go build -v ./agent/cmd/endpoint`: PASS.
- Linux runtime validation: Outstanding on local Windows host; verified via GitHub Actions CI workflow.

## 2026-11-01 Phase 4 Bounded Endpoint Measurement Reports & Workload Demonstration (non-phase changing)

A focused checkpoint implementing machine-readable measurement reports, shared shutdown coordination, and a reproducible harmless workload demonstration was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun.

### 1. Bounded Machine-Readable Measurement Reports (`agent/internal/resourcereport`)
- **Package Architecture**: Extracted reporting logic into `agent/internal/resourcereport` containing `types.go`, `config.go`, `manifest.go`, `reporter.go`, `runner.go`, `shutdown.go`, and `report_test.go`.
- **CLI Options**: Added opt-in flags `-measure-report <path>`, `-measure-profile <desc>`, `-measure-duration <duration>`, and `-measure-interval <interval>` in `agent/cmd/endpoint/main.go`. Defaults to disabled (`0`), preserving zero-overhead passive production runtime.
- **Bounding & Safety Validations**:
  - Validates `duration > 0`, `interval >= 100ms`, `interval <= duration`, and bounds sample limits (`expected <= maxSamples`, default 10,000).
  - Validates report file size limits (`MaxOutputBytes`, default 10 MiB) before writing.
  - Refuses overwrite using exclusive creation (`os.O_CREATE|os.O_EXCL|os.O_WRONLY`).
  - Rejects destination conflicts against `agent.db`, `agent.db-wal`, `agent.db-shm`, `identity.json`, `agent.json`, and `agent_emergency_spill.log`.
  - Rejects report paths inside monitored directories (`cfg.MonitorPaths`) to prevent self-generated filesystem telemetry.
  - Visible logging on write errors without panicking or interrupting ordinary monitoring.
  - Preserves nulls for missing/unready measurements (`*float64`, `*uint64`), never fabricating zero.
- **Manifest & Contributing Files**: Captures git commit SHA, dirty state, OS, arch, toolchain, logical CPU count, profile description, loaded rule IDs/versions, sampling bounds, and lists every persistence file with path, size, and existence boolean.
- **Summary**: Records total samples, degraded samples, reporting errors, shutdown outcome, and the mandatory non-qualification notice.

### 2. Single Shared Shutdown Path & Drain Deadline Coordination
- **Coordinator**: `resourcereport.ShutdownCoordinator` unifies shutdown initiation across measurement timer expiry and OS signals (SIGINT, SIGTERM).
- **Single Drain Deadline**: Starts the single global 10-second drain deadline timer exactly once via `sync.Once`.
- **Invariant**: Bypassing the deadline with `cancel()` alone is prevented; `drainCtx` is guaranteed to expire if draining stalls. Tested under concurrent timer/signal overlap and pending ingestion.

### 3. Harmless Workload Demonstration & Rule Verification
- **Production-Path Integration Test (`agent/internal/integration/workload_demonstration_test.go`)**:
  - Exercises collector event creation -> enrichment boundary (`TenantID`, `SiteID`, `AssetID`) -> SQLite durability -> detection engine -> derived finding durability -> clean shutdown.
  - Ingests bounded recipe of 11 source events: 5 benign process events, 1 harmless IOC fixture event (`executable_path == "/opt/malicious/bin/miner"`), and 5 benign filesystem events.
  - Detection rule `RealIOCExecRule` (`LOCAL-IOC-EXEC-001`, `v1.0`, `CRITICAL`) fires synchronously on the IOC event.
  - Generated finding is assigned a deterministic UUIDv5 identity and explicitly linked via `evidence_event_ids: [iocSourceEventID]`.
  - Reopened SQLite database durably confirms 12 events total (11 source + 1 derived finding) with intact evidence linkage after clean shutdown.
- **Windows Collector Platform Scope Mismatch**: Explicitly documented that the executable-path IOC fixture is a metadata-matching test rule, not YARA file scanning. Real Windows process collectors monitor real Windows executables (`C:\...`) and cannot emit the Linux fixture path `/opt/malicious/bin/miner` during normal OS monitoring.
- **Windows Developer-Host Smoke-Run**:
  - Executed compiled `endpoint.exe` in an isolated directory with `-measure-report windows_smoke_report.json -measure-profile "windows-developer-host-smoke-run" -measure-duration 3s -measure-interval 1s`.
  - Produced 3-sample 3975-byte JSON report accurately capturing process CPU, RSS growth, write-I/O rate, and contributing persistence files (`agent.db`: 4096B, `agent.db-wal`: 201912B, `agent.db-shm`: 32768B).
  - Explicitly labeled as **developer-host smoke-run evidence, not representative low-spec qualification**.

### 4. Shared Dashboard Tenant Request Isolation
- Extracted shared request execution logic into `dashboard/src/tenant_query.ts`.
- Both production UI ([`App.tsx`](file:///d:/Desktop/OT-SOC/redcyberfox-ot-soc/dashboard/src/App.tsx)) and automated test ([`request_isolation.test.mjs`](file:///d:/Desktop/OT-SOC/redcyberfox-ot-soc/dashboard/src/request_isolation.test.mjs)) import and exercise this exact shared function.
- Proves delayed responses from Tenant A cannot commit state after switching to Tenant B.

### 5. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS (Gofmt, Go Vet, Dashboard Lint/Build, Storage, Ingestion, Core Components/Reports, Integration/Workload, UCRT64 64-bit Race, Native YARA-X).
- `npm --prefix dashboard test`: 1/1 PASS.
- `npm --prefix dashboard run lint`: 0 errors, 0 warnings.
- `go build -v ./agent/cmd/endpoint`: PASS.
- Linux runtime validation: Outstanding on local Windows host; verified via GitHub Actions CI workflow.

## 2026-11-01 Phase 4.4 Measurement Finalization, Backpressure Semantics & Ingestion-Outcome Reconciliation Checkpoint (non-phase changing)

A focused checkpoint correcting measurement finalization sequencing, defining backpressure semantics, and establishing rigorous accounting boundaries was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Resource governor thresholds remain uncalibrated and observational until representative multi-sample workloads are measured.

### 1. Finalize-After-Drain Lifecycle Contract
- **Sampling vs Finalization Separation**: `resourcereport.RunMeasurementRunner` strictly separates sampling ticks from report finalization. When measurement duration expires, it triggers the shared shutdown path via `shutdownCoord.Trigger("MEASUREMENT_COMPLETE")` and returns.
- **Ordered Drain & Shutdown Sequence (`agent/internal/resourcereport/shutdown_pipeline.go`)**:
  - Unified production shutdown implemented in `resourcereport.ExecuteShutdown` and shared between `endpoint/main.go` and integration tests without duplication:
    1. OS signal or measurement expiry requests shared shutdown via `ShutdownCoordinator`.
    2. OS collectors (`procCol`, `fsCol`, `invCol`, `netCol`, `usbCol`, `healthMgr`) stop; any `Stop()` errors are captured.
    3. Event queue closes `In()` non-blockingly via `eventQ.Close()`.
    4. Ingestion engine drains all remaining events to durable SQLite storage (`ingestWg.Wait()`, `eventQ.WaitDrain()`).
    5. Upstream forwarder stops (`fwd.Stop()`); any `Stop()` errors are captured.
    6. Measurement runner goroutine is joined (`MeasureJoin`); any runner errors are captured.
    7. Global drain deadline check: errors recorded if the drain timer expired.
    8. Durable storage state (`InspectDurableStorage`) and final pipeline accounting are captured BEFORE closing the database.
    9. Final machine-readable report is persisted (`reporter.Finalize`). If shutdown/stop errors occurred, outcome reflects `_WITH_ERRORS: ...`.
    10. SQLite database is closed (`db.Close()`); any close error is captured.
    11. Any shutdown/stop/report/DB errors propagate to process exit status (`os.Exit(1)`).
- **Production-Path Regression (`agent/internal/integration/queued_drain_report_test.go`)**:
  - `TestMeasurement_FinalizeAfterDrain_QueuedEventsReconciled`:
    - Holds ingestion behind an explicit barrier (`cfg.BeforeProcess`).
    - Enqueues a batch of 20 events into `eventQ` in memory.
    - Runs the actual measurement runner (`RunMeasurementRunner`), triggering real duration timer expiry and shared shutdown.
    - Releases the ingestion barrier.
    - Executes the shared `resourcereport.ExecuteShutdown` production sequence.
    - Confirms all 20 events drain, commit to SQLite, and are reconciled in the final report JSON.
  - `TestMeasurement_ShutdownCapturesErrors`:
    - Verifies that collector and forwarder stop failures are captured, alter `ShutdownOutcome` with `_WITH_ERRORS`, and return an aggregated error.

### 2. Precise Accounting & Reconciliation Semantics
- **Ingestion-Outcome Reconciliation**:
  - The equation $$\text{IngestedTotal} = \text{CommittedTotal} + \text{FailedBeforeCommitTotal} + \text{RecoveredDLQTotal} + \text{SpilledDiskTotal} + \text{DroppedTotal}$$ is strictly designated as **Ingestion-Outcome Reconciliation**.
  - It verifies local ingestion loop terminal outcomes and durability boundaries. It is NOT labeled as end-to-end delivery reconciliation and DOES NOT claim proof of zero telemetry loss across upstream network tiers or retention pruning.
- **Explicit Component Distinctions**:
  - **Source Telemetry vs Derived Findings**: `InspectDurableStorage` explicitly separates `source_telemetry_events` from `derived_findings_events` (categorized as `detection/finding`).
  - **Accepted HTTP Responses vs Unique Events**: `HTTPAcceptedTotal` in `ForwarderAccounting` is defined strictly as total accepted HTTP responses (HTTP 202) received, including repeats/retries caused by local deletion failures or retries. It does NOT claim unique-event delivery.
  - **HTTP Acknowledgements vs Local Removals**: Separates `http_accepted_total` from `local_removed_total` (successful SQLite deletions) and `local_removal_errors_total`.
  - **Backlog & Retained State**: Records `initial_backlog_pending_events`, `durable_pending_events`, `durable_dlq_events`, and `durable_total_events`.
  - **Unsupported Metrics**: Unsupported future metrics (e.g., `pruned_events_total`) remain explicitly `nil` (`null` in JSON), never fabricated as zero.
- **Snapshot Stability**: `IngestionEngine` and `Forwarder` guard accounting snapshots with mutexes (`accMu`), preventing live atomic counter skew and ensuring instantaneous reconciled snapshots.

### 3. Defined Backpressure Semantics (`agent/internal/eventqueue`)
- **Instrumented Enqueue API (`Enqueue`, `TryEnqueue`)**:
  - Replaces inferred channel counting with an instrumented API `Enqueue(ctx context.Context, ev *events.CanonicalEvent) error`.
  - Directly tracks `BlockedEnqueueAttemptsTotal` when a producer attempts to enqueue into a queue at 100% capacity.
  - Features a FIFO waiter queue with deterministic context cancellation support: producers whose contexts expire while waiting are cleanly unblocked (`ctx.Err()`) without queue corruption or dangling state.
  - Channel `In()` is maintained as an adapter for legacy channel-based collectors.
- **Pressure Episodes (`PressureEpisodesTotal`)**:
  - Counts discrete transitions into the saturated state (`count == capacity`). A continuous episode of saturation increments this counter exactly once.
- **Time Spent Full (`TimeSpentFullSeconds`)**:
  - Measures the exact cumulative elapsed duration in seconds the queue spent at 100% saturation.
- **Unit & Race Tests**: [`queue_test.go`](file:///d:/Desktop/OT-SOC/redcyberfox-ot-soc/agent/internal/eventqueue/queue_test.go) tests FIFO delivery, age progression, instrumented enqueue with multiple blocked concurrent producers, context cancellation unblocking, `TryEnqueue`, pressure episodes, and concurrent senders under the 64-bit UCRT64 CGO race detector.

### 4. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS.
- `npm --prefix dashboard test`: 1/1 PASS.
- `npm --prefix dashboard run lint`: 0 errors, 0 warnings.
- `go build -v ./agent/cmd/endpoint`: PASS.
- Linux runtime validation: Outstanding on local Windows host; verified via GitHub Actions CI workflow.

## 2026-11-05 Phase 4 Queue Memory Bounding, Production Metric Scoping & Truthful DB Close Checkpoint (non-phase changing)

A focused checkpoint completing the queue memory bound, production metric scoping, and truthful storage finalization contract was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Resource governor thresholds remain uncalibrated and observational until representative multi-sample workloads are measured.

### 1. Bounded Queue-Owned Memory (`agent/internal/eventqueue`)
- **Explicit Waiter Admission Bounds**: In addition to the fixed ring buffer (`capacity`, default 200), `EventQueue` defines and enforces an explicit bound on the waiter admission queue: `maxWaiters int` (configured in `New(capacity, maxWaiters...)`, defaulting to `capacity` if omitted).
- **Enforced Memory Boundedness**: When `len(q.waiters) >= q.maxWaiters`, `Enqueue` immediately rejects with `ErrQueueAtCapacity` instead of allowing unbounded slice growth. Total queue-owned events and waiter records are strictly bounded by `capacity + maxWaiters + 1` (including at most 1 item held in the channel adapter).
- **Mixed Channel / Direct-API Saturation Resolution**: Fixed the channel adapter (`inPump` -> `enqueueFromAdapter`) so that when direct `Enqueue` callers have saturated both the ring buffer and the waiter allowance, subsequent events received via `In()` are NOT silently discarded and do NOT terminate the queue with `ErrQueueAtCapacity`. The adapter waits via `admissionAvailable` condition variable for waiter/ring capacity, preserving FIFO ordering and strict memory bounds.
- **Explicit Close Semantics & Deadlock Elimination**: Repaired `Close()` so that calling `Close()` while the adapter and direct callers are blocked and no consumer is progressing cleanly and immediately unblocks all pending waiters with `ErrQueueClosed`, unblocks the adapter, signals `notEmpty` so `outPump` drains accepted ring items, and closes `done` without deadlock.
- **Observable Failure Behavior**: Preserves cancellation, FIFO order, and observable failure behavior (`ErrQueueAtCapacity` or `ErrQueueClosed`), never silently discarding submissions.
- **Pending Submission Drain on Close**: When the queue closes while submissions are pending, pending waiters immediately receive `ErrQueueClosed` while already committed ring buffer items drain cleanly to `Out()`.

### 2. Scoped Production Backpressure Metrics
- **Metric Scoping**: Collectors submit events via `In()`, whose adapter calls `Enqueue(context.Background(), ev)`. The metric `AdapterBlockedEnqueueAttemptsTotal` (aliased as `BlockedEnqueueAttemptsTotal` and `BackpressureEventsTotal` for backward compatibility) is explicitly documented and scoped to adapter waits against the queue rather than claiming an exact count of all concurrent OS collectors waiting on the Go channel rendezvous.
- **Sustained Saturation, Concurrency & Close Verification**:
  - `TestEventQueue_SustainedSaturationAndMemoryBounds`: Tests filling ring buffer (2 items), filling waiter queue (2 items), rejecting the 5th item with `ErrQueueAtCapacity`, dequeuing 1 item to admit the oldest waiter, admitting a new waiter into the freed slot, and verifying exact FIFO delivery of all 5 items.
  - `TestEventQueue_CloseWhileSubmissionsPending`: Tests filling ring buffer and waiter queue, closing queue while submissions are pending, asserting all pending submissions receive `ErrQueueClosed`, and verifying committed ring buffer events drain completely.
  - `TestEventQueue_MixedAPISaturation_NoDropNoTerminate`: Tests saturating ring (2) and waiter allowance (2) via direct `Enqueue`, then submitting through `In()`, asserting adapter waits without dropping event or terminating queue, and verifying exact FIFO delivery across all 5 events once consumers progress.
  - `TestEventQueue_CloseWhileAdapterBlocked`: Tests saturating ring and waiter allowance, submitting via `In()`, verifying adapter is blocked, closing queue while no consumer progresses, asserting immediate unblock of all waiters with `ErrQueueClosed`, and clean drain of accepted ring items without deadlock.

### 3. Truthful Report Finalization & Storage Close Sequencing
- **Ordered Finalization Sequence (`agent/internal/resourcereport/shutdown_pipeline.go`)**:
  - Step 7: Inspects durable SQLite storage (`InspectDurableStorage`) and takes instantaneous snapshots of ingestion and forwarder accounting BEFORE closing storage.
  - Step 8: Closes the SQLite database (`params.Storage.Close()`) and captures any close error into `shutdownErrors`.
  - Step 9: Finalizes the report (`reporter.Finalize(outcome)`), incorporating any DB close error into `ShutdownOutcome` on disk (e.g. `<OUTCOME>_WITH_ERRORS: storage close: ...`).
  - Step 10: Propagates any collected shutdown error (including storage close failures) into the final returned error and process exit status (`os.Exit(1)`).
- **Simulated DB Close Failure Test (`agent/internal/integration/queued_drain_report_test.go`)**:
  - `TestMeasurement_ShutdownCapturesDBCloseFailure`: Wraps `Storage` with a failing mock on `Close()`, runs `ExecuteShutdown`, asserts that the returned error contains `simulated db close failure`, and reads the persisted report JSON from disk to assert that `ShutdownOutcome` truthfully recorded `MEASUREMENT_COMPLETE_WITH_ERRORS: storage close: simulated db close failure: disk I/O lock`.

### 4. Bounded Windows Workload Measurement Reports (`docs/evidence/phase4/`)
- **Native Endpoint Subprocess Execution (`TestWorkload_WindowsMeasurementReports`)**: Exercises the compiled production binary (`endpoint.exe`) in isolated test directories under 4 distinct scenarios:
  1. `windows_idle_report.json`: 3s duration, 1s interval. Baseline background collection (inventory + network), 2 events ingested/committed/forwarded/removed. RSS: 21.9 MB, CPU: ~0.19%, Queue Depth: 0, 0 dropped. Reconciled valid.
  2. `windows_sustained_report.json`: 4s duration, 1s interval. Sustained 200ms file creation stream (26 events total). Ingested: 26, Committed: 26, HTTP Accepted: 26, Local Removed: 26. RSS: 23.4 MB, WAL: 1.27 MB, IO: 362-453 KB/s. Reconciled valid.
  3. `windows_burst_report.json`: 4s duration, 1s interval. Rapid burst of 35 files (72 events total). Ingested: 72, Committed: 72, HTTP Accepted: 72, Local Removed: 72. RSS: 25.78 MB, WAL: 3.73 MB, Peak Write IO: 3.68 MB/s. Reconciled valid.
  4. `windows_offline_report.json` & `windows_reconnect_report.json`: 2-phase lifecycle on identical database:
     - Offline Phase: 3s duration against unreachable port (`54321`), 22 events ingested and durably committed to SQLite `state = 'PENDING'`. Forwarder attempted 22 and retried 22 with exponential backoff (`next_attempt_at`). HTTP accepted: 0. Retained pending: 22.
     - Reconnect Phase: Server online, same DB reopened, 22 initial backlog detected. Forwarder drained all 22 backlog + 2 startup events = 24 accepted via HTTP 202, local removed: 24, remaining pending in SQLite: 0.
- **Evidence Documentation**: Synthesized and recorded in `docs/evidence/phase4/windows_workload_evidence.md`.
- **Developer-Host Smoke Evidence Disclaimer**: All reports explicitly labeled as developer-host smoke evidence. Representative low-spec qualification and governor threshold calibration remain open. Phase 4 remains open; Phase 5 not begun.

### 5. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS.
- `npm --prefix dashboard test`: 1/1 PASS.
- `npm --prefix dashboard run lint`: 0 errors, 0 warnings.
- `go test -v ./agent/internal/integration -run TestWorkload_WindowsMeasurementReports`: 4/4 PASS (17.78s).
- `go build -v ./agent/cmd/endpoint`: PASS.
- `go build -v ./server/cmd/api`: PASS.

## 2026-11-05 Phase 4 Retry Evidence Validity, Fresh Binary Provenance & Adapter-Held Event Preservation Checkpoint (non-phase changing)

A focused checkpoint fixing retry-evidence validity, enforcing fresh binary provenance, and guaranteeing adapter-held event preservation during queue closure was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Resource governor thresholds remain uncalibrated and observational until representative multi-sample workloads are measured.

### 1. Adapter-Held Event Preservation During Close (`agent/internal/eventqueue`)
- **Preservation Contract**: Senders completing `q.In() <- ev` transfer ownership to the queue adapter (`inPump` / `enqueueFromAdapter`). Previously, `Close()` called `closeAbortedAdapter` which silently discarded the event if the adapter was blocked on ring admission. The abort mechanism was completely removed.
- **Drain Sequencing**: When `Close()` is invoked, `q.closing` is set so direct `Enqueue` and `TryEnqueue` callers immediately fail with `ErrQueueClosed`. The adapter-held event (`q.adapterHeldEvent`) is preserved; as consumer goroutines drain items from `q.ring`, `admissionAvailable` signals the adapter, which admits the event into the ring before `inPump` terminates. `outPump` then drains all accepted ring events (including the adapter-held event) in exact FIFO order.
- **Strict Memory Bounds**: Total events retained across ring, waiter allowance, and adapter remain strictly bounded by $\le \text{capacity} + \text{maxWaiters} + 1$.
- **Synchronization Hooks for Deterministic Regression**: Added `AdapterHeldEvent()`, `AdapterWaiting()`, and `SetAdapterBlockedHook(fn func(*events.CanonicalEvent))` to allow tests to synchronize on the exact moment the adapter holds an event without flaky sleeps.
- **Verification**: `TestEventQueue_ClosePreservesAdapterHeldEvent_DeterministicRegression` validates filling ring (2) and waiters (2), sending via `In()`, verifying adapter holds event, calling `Close()` repeatedly while consumption is paused, asserting direct waiters receive `ErrQueueClosed`, resuming consumption, and asserting all items drain in strict FIFO order (`ring-1`, `ring-2`, `adapter-held-1`). 12/12 unit tests pass under `-race` with 64-bit UCRT64 CGO.

### 2. Guaranteed Fresh Binary Provenance (`agent/internal/integration/workload_reports_test.go`)
- **Elimination of Root Binary Reuse**: Removed `getOrBuildEndpointExe` which previously relied on potentially stale repository-root `endpoint.exe`.
- **Isolated Per-Test Build**: `buildFreshEndpointWithProvenance` always compiles a fresh `endpoint.exe` directly into `t.TempDir()`.
- **VCS Buildinfo Inspection**: Evaluates compiled binary metadata via `go version -m <path>`, extracting `vcs.revision` and `vcs.modified`.
- **Strict Provenance Validation**: Validates binary revision and dirty state against git status (`git rev-parse HEAD` and `git status --porcelain`). Fails visibly if metadata is missing or mismatched.
- **Historical Subprocess Bounds Limitation**: Documentation prematurely claimed all subprocess commands were bounded; however, git queries, binary compilation, and build metadata inspection were previously executed without explicit timeout contexts.

### 3. Real Retry Recovery & Mock Receiver Accounting
- **Preservation of Retry Timestamps**: Completely removed `UPDATE events SET next_attempt_at = NULL` manipulation. The offline phase shuts down after 3 seconds, leaving 22 pending events with legitimate exponential backoff timestamps ($10\text{s} + 9\text{s}\text{ jitter} = 10\text{--}19\text{s}$ in the future).
- **Natural Backoff Expiration**: The reconnect scenario runs natively for 22 seconds without modifying any database column or system clock. Within this 22s window, the forwarder's 5s background retry loop naturally discovers all 22 eligible events.
- **Mock HTTP 202 Receiver Accounting**: Replaced `mockIngestServer` with `mockIngestReceiver`, explicitly documenting that HTTP 202 acknowledgement does not establish central durable database ingestion (PostgreSQL/Valkey).
- **Identity & Sequence Continuity**: Recorded all 22 offline event IDs and sequence numbers prior to reconnect; asserted that every single recorded offline event arrived at the mock receiver and was deleted locally from SQLite (`count(state = 'PENDING') == 0`).
- **Reports**: Persisted both `windows_reconnect_report.json` and `windows_retry_recovery_report.json` to `docs/evidence/phase4/`.

### 4. Historical Evidence Disclaimers (`docs/evidence/phase4/windows_workload_evidence.md`)
- Documented that historical reconnect runs manually cleared retry deadlines and were rerun under natural 22s execution.
- Added explicit disclaimer that the mock receiver is an HTTP 202 endpoint and does not establish central durable ingestion.
- Added explicit disclaimer that the loaded rule (`LOCAL-IOC-EXEC-001`) did not match harmless filesystem events; no detection findings were generated, and detection-match cost is not claimed.
- Added explicit disclaimer that short developer-host smoke runs do not establish representative performance or zero loss in production OT environments.

### 5. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS.
- `go test -v -race -count=1 ./agent/internal/eventqueue/...`: 12/12 PASS.
- `go test -v -race -count=1 ./agent/internal/storage/...`: 21/21 PASS.
- `go test -v -race -count=1 ./agent/internal/resourcereport/...`: 8/8 PASS.
- `go test -v -count=1 ./agent/internal/integration -run TestWorkload_WindowsMeasurementReports`: 4/4 PASS (41.95s).
- `go build -v ./agent/cmd/endpoint`: PASS.
- `go build -v ./server/cmd/api`: PASS.

## 2026-11-10 Phase 4 Measurement Evidence Provenance, Report Preservation & Subprocess Bounds Checkpoint (non-phase changing)

A focused checkpoint implementing comprehensive subprocess execution bounding, toolchain provenance extraction, historical report preservation, and clean committed evidence generation was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Resource governor thresholds remain uncalibrated and observational until representative multi-sample workloads are measured on constrained OT hardware.

### 1. Comprehensive Subprocess Timeout Governance (`agent/internal/integration`)
- **Explicit Timeout Bounding**: Corrected earlier documentation that prematurely claimed all subprocess commands were bounded. In this release, every external command is strictly governed by an explicit timeout context via `ExecCommandWithTimeout`:
  - `git rev-parse HEAD`: 5.0 s timeout
  - `git status --porcelain`: 5.0 s timeout
  - `go build -v -o <temp>/endpoint.exe ...`: 90.0 s timeout
  - `go version -m <temp>/endpoint.exe`: 10.0 s timeout
  - `endpoint.exe (windows-smoke-idle)`: 13.0 s timeout (3s duration + 10s margin)
  - `endpoint.exe (windows-smoke-sustained)`: 14.0 s timeout (4s duration + 10s margin)
  - `endpoint.exe (windows-smoke-burst)`: 14.0 s timeout (4s duration + 10s margin)
  - `endpoint.exe (windows-smoke-offline)`: 13.0 s timeout (3s duration + 10s margin)
  - `endpoint.exe (windows-smoke-reconnect)`: 37.0 s timeout (22s duration + 15s margin)
- **Diagnostic Capture & Deadline Reporting**: All stdout and stderr streams are captured; if a timeout occurs (`errors.Is(ctx.Err(), context.DeadlineExceeded)`), failures are reported visibly with diagnostic command output.
- **Commands Log**: Deterministically logs command, working directory, timeout, execution duration, and exit status in `commands.log`.

### 2. Toolchain Metadata & Binary Provenance Parsing
- **Absolute Path Toolchain Parsing**: Extracted `ParseBinaryProvenanceOutput` in `agent/internal/integration/provenance_helpers.go` to handle absolute executable paths printed by `go version -m` across Windows (`C:\...\endpoint.exe: go1.27.0`) and POSIX paths.
- **Strict Provenance Contract**: Requires `toolchain`, `vcs.revision`, and `vcs.modified` to be explicitly present in build metadata; fails visibly if any field is missing without silent defaulting.
- **Cryptographic Binary Identity**: Computes hex-encoded SHA-256 hash (`ComputeFileSHA256`) of the compiled binary (`d949af478cd55535bcaf69344d670edbcc31b32ab5070bf4ac87e67f37016257`) and records it in `provenance.json`.

### 3. Historical Evidence Preservation & Unique Run Directories
- **Historical Preservation**: Recovered original reports from git revisions into immutable directories:
  - `docs/evidence/phase4/historical/run_d6fd8bd_initial/`: reports from initial run with manual SQL deadline clearing (`d6fd8bd`).
  - `docs/evidence/phase4/historical/run_5cbe40b_retry_recovery/`: reports from natural retry recovery run that had uncommitted working tree state (`5cbe40b`, `dirty: true`).
- **Unique Run Isolation**: Completed runs are isolated in unique run directories (e.g. `docs/evidence/phase4/runs/run_20261110_054251_8240a569/`), storing raw reports, `commands.log`, and `provenance.json` together.
- **Exclusive Creation**: `WriteEvidenceExclusive` enforces `os.O_CREATE | os.O_EXCL`, strictly refusing to overwrite existing files.

### 4. Generation from Clean Committed Source (`dirty: false`)
- **Committed Baseline**: Built from clean checkout commit `8240a5692a335dd1c9d20e2a2755e95554a0b7e9`.
- **Isolated Run Execution**: Scenario outputs were staged in `t.TempDir()`, ensuring evidence generation did not mutate the working tree during collection.
- **Manifest Validation**: All scenario reports (`idle`, `sustained`, `burst`, `offline`, `reconnect`) validated their embedded manifest against the binary provenance (`source_revision: 8240a56...`, `dirty: false`, `toolchain: go1.27.0`, `logical_cpus: 22`).

### 5. Truthful Degraded Measurement Accounting
- **Degraded Status Clarity**: Documented that all samples (11/11 in reconnect, 4/4 in sustained/burst, 3/3 in idle/offline) report `sampling_error: storage budget is unconfigured or unresolved`.
- **Distinction of Signals**:
  - Fully Available Raw Metrics: CPU (%), RSS (bytes), persistence file sizes (`agent.db`, `agent.db-wal`, `agent.db-shm`), write I/O (bytes/sec), queue depth, saturation %, and oldest event age.
  - Unavailable Storage Pressure: `StorageBudgetBytes` remains intentionally blocked at `0` pending an authoritative host disk budget policy.
  - Integrity: No artificial budget was invented and no errors were suppressed.

### 6. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS.
- `go test -v -count=1 ./agent/internal/integration -run "TestParseBinaryProvenance|TestWriteEvidenceExclusive|TestExecCommandWithTimeout"`: 5/5 PASS.
- `go test -v -race -count=1 ./agent/internal/eventqueue/...`: 12/12 PASS.
- `go test -v -race -count=1 ./agent/internal/storage/...`: 21/21 PASS.
- `go test -v -race -count=1 ./agent/internal/resourcereport/...`: 8/8 PASS.
- `go test -v -count=1 ./agent/internal/integration -run TestWorkload_WindowsMeasurementReports`: 4/4 PASS (40.58s).
- `go build -v ./agent/cmd/endpoint`: PASS.
- `go build -v ./server/cmd/api`: PASS.

## 2026-11-10 Phase 4 Evidence Export Protection, Source Stability Boundaries & Diagnostic Capture Checkpoint (non-phase changing)

A focused checkpoint implementing overwrite-free evidence export, multi-checkpoint source stability verification, unified subprocess diagnostic capture, and raw evidence reconciliation was completed on branch `fix/correctness-remediation-checkpoint`.
Phase 4 acceptance remains **OPEN**; Phase 5 has not begun. Resource governor thresholds remain uncalibrated and observational until representative multi-sample workloads are measured on constrained OT hardware.

### 1. Overwrite Path Elimination & Safe Evidence Export (`workload_reports_test.go`)
- **Canonical Overwrite Elimination**: Completely removed automatic overwriting of canonical reports (`docs/evidence/phase4/*.json`) in `workload_reports_test.go`.
- **Exclusive Run Export**: Extracted `ExportEvidenceRun` in `provenance_helpers.go`, exporting files exclusively via `WriteEvidenceExclusive` into unique run directories. If any target file already exists, export fails immediately and leaves unrelated files untouched.
- **External Export Safety**: When `EVIDENCE_EXPORT_DIR` is set to an external path, zero writes are made to the repository root.
- **Error Propagation**: All export, file creation, write, and close errors are explicitly checked and propagated; no errors are discarded with `_ = ...`.
- **Regression**: Added `TestExportEvidenceRun_RefusesOverwriteAndPreservesUnrelatedFiles` asserting export refusal on existing files and non-corruption of adjacent unrelated artifacts.

### 2. Multi-Boundary Source Tree Stability Verification
- **Tri-Boundary Stability Checks**: Implemented `CheckSourceBoundary` verifying git revision and uncommitted status across 3 discrete checkpoints:
  1. `pre-compilation`: Verifies clean committed checkout before building (`dirty: false` required for qualification runs).
  2. `post-compilation`: Verifies source revision and status did not mutate during compilation.
  3. `post-workload`: Verifies source revision and status did not mutate during scenario execution prior to export.
- **Fail Visibly & Preserve State**: If revision changes or working tree becomes dirty, the run is marked invalid, fails visibly, and refuses export into repo runs. The harness never invokes `git reset`, `git clean`, or `git stash`.
- **Boundary Semantics Disclosure**: Documented that boundary checks establish consistency at discrete checkpoints; they do not prove that no transient edit occurred between checkpoints. An isolated committed checkout should be used for qualification evidence.
- **Regression**: Added `TestCheckSourceBoundary_ValidAndRecordsStatus`.

### 3. Unified Subprocess Lifecycle & Diagnostic Capture (`ManagedSubprocess`)
- **Consistent Execution Abstraction**: Unified git, compilation, inspection, and workload executions under `StartManagedSubprocess` and `RunBoundedCommand`.
- **Truthful Exit Codes & Outcomes**:
  - `ExitCode` is typed as `*int` and set to `nil` when the process never started (exit codes are never fabricated).
  - Preserves wrapped `*exec.ExitError` exit codes via `errors.As`.
  - Distinguishes `SUCCESS`, `NONZERO_EXIT`, `TIMEOUT`, `CANCELLED`, and `LAUNCH_FAILURE`.
- **Bounded Buffer Capture**: Stdout and stderr are captured into thread-safe bounded buffers (`DefaultMaxOutputBytes = 256 KB`), appending an explicit `[OUTPUT TRUNCATED]` marker if exceeded.
- **Diagnostics**: Records all command invocations, working directories, timeouts, durations, outcomes, and real exit codes in `commands.log` and `provenance.json`.
- **Regressions**: Added 5 focused unit tests covering output capture, wrapped exit code extraction, launch failure, timeout, and truncation.

### 4. Raw Evidence & Documentation Reconciliation
- **Reconciled Sample Counts**: Reconciled documentation from earlier historical values (4 sustained, 11 reconnect) to match the exact raw JSON evidence from clean run `run_20261110_054251_8240a569` (5 sustained samples, 12 reconnect samples) and newest run `run_20261110_064202_a56298ce` (4 sustained samples, 11 reconnect samples).
- **Timer Boundary Variation Explanation**: Documented that sampling counts naturally vary at timer boundaries depending on whether initial sample collection precedes or coincides with the interval ticker, and whether the final sample is recorded immediately prior to shutdown.
- **Metric Verification**: Checked all published memory (RSS), persistence storage bytes, write I/O rates, and CPU percent values against raw JSON reports.
- **Truthful Scope Disclaimers**: Retained explicit limitations regarding unconfigured storage budget, HTTP 202 transport acknowledgement vs central durability, absence of detection-match cost on synthetic noise, and developer-host smoke limitations.

### 5. Verification Outcomes
- `scripts/verify-phase4.ps1 -Race -NativeDetection`: 9/9 PASS.
- `go test -v -count=1 ./agent/internal/integration -run "TestParseBinaryProvenance|TestWriteEvidenceExclusive|TestExecCommandWithTimeout|TestSubprocess|TestExportEvidenceRun|TestCheckSourceBoundary"`: 12/12 PASS.
- `go test -v -race -count=1 ./agent/internal/eventqueue/...`: 12/12 PASS.
- `go test -v -race -count=1 ./agent/internal/storage/...`: 21/21 PASS.
- `go test -v -race -count=1 ./agent/internal/resourcereport/...`: 8/8 PASS.
- `go test -v -count=1 ./agent/internal/integration -run TestWorkload_WindowsMeasurementReports`: 4/4 PASS (75.71s; exported to `docs/evidence/phase4/runs/run_20261110_064202_a56298ce/`).
- `go build -v ./agent/cmd/endpoint`: PASS.
- `go build -v ./server/cmd/api`: PASS.

## 2026-11-10 Phase 4 Remaining Qualification Gates & Delivery Failure Boundary Validation Checkpoint (non-phase changing)

A comprehensive qualification audit and verification session addressing all Phase 4 remaining gates was completed on branch `fix/correctness-remediation-checkpoint`.
**Final Qualification Decision**: `PHASE 4 PARTIAL — REMAINING QUALIFICATION GAPS`.
Phase 4 remains **OPEN**; Phase 5 has not begun.

### 1. Degraded Resource Samples Investigation (`degraded_samples_investigation.md`)
- **Root Cause Established**: Traced degraded sample status (`degraded_samples = total_samples`) to `agent/cmd/endpoint/main.go:163` where `CoordinatorConfig{StorageBudgetBytes: 0}` is configured. Because `CalculateStoragePressure(used, 0)` refuses to fabricate a budget, it returns `ErrMissingStorageBudget` ("storage budget is unconfigured or unresolved"), populating `sample.SamplingError` and triggering `r.degradedSamples++` in `reporter.go:51-53`.
- **Resource Counter Audit**:
  - Valid: `CPUPercent` (`GetProcessTimes`), `RSSBytes` (`GetProcessMemoryInfo`), `PersistenceBytes` (`os.Stat` sum), `ContributingFiles` (file-by-file breakdown), `WriteIOBytesPerSec` (`GetProcessIoCounters` rate), `QueueDepth`, `QueueCapacity`, `QueueSaturationPercent`, `QueueOldestEventAgeSeconds`, `BlockedEnqueueAttemptsTotal`, `PressureEpisodesTotal`, `GovernorState`, `Connectivity`.
  - Missing/Blocked: `StoragePressure` (cannot compute ratio without authoritative budget).
  - Estimated: Zero.
  - Inactive/Null: `EventsDroppedTotal`, `EventsAggregatedTotal`, `PrunedEventsTotal`.
- **Non-Concealment Compliance**: Degraded samples are reported truthfully without artificial budget injection or error filtering.

### 2. Realistic YARA-X Detection Workload (`workload_detection_yarax_test.go`)
- **Native Detection Execution**: Built and executed `TestWorkload_YaraX_PositiveVersusHarmlessDetection` using native `libyara_x_capi` (v1.20.0).
- **Comparative Overhead Analysis**:
  - Harmless Workload (30 events): 25.2 ms total duration, 425 µs avg latency, 778 KB storage growth, 0 findings.
  - Positive Detection Workload (30 events): 35.5 ms total duration, 868 µs avg latency, 1,582 KB storage growth, exactly 30 derived findings persisted with deterministic UUIDv5 identities.
  - Storage Amplification: 2.03x (source telemetry + derived finding event persistence).
  - Event Loss: Strictly 0 events lost; 100% durable event accounting.

### 3. Delivery Failure Boundary Validation (`delivery_boundaries_test.go`, `DELIVERY_GUARANTEES.md`)
- **7 Deterministic Boundary Tests Implemented & Passing**:
  1. `TestDeliveryBoundary_ReceiverUnavailable`: Connection refused transport failure; network transitions to OFFLINE; events preserved PENDING with retry backoff.
  2. `TestDeliveryBoundary_ReceiverReconnecting`: Server recovers; network transitions to ONLINE; backlog drained and removed upon HTTP 202.
  3. `TestDeliveryBoundary_TimeoutDuringUpload`: Partial upload timeout; event preserved PENDING; network transitions to OFFLINE.
  4. `TestDeliveryBoundary_DuplicateAckAndRetry`: Lost response / duplicate ACK; retried with same `event_id` and `seq_no`; idempotently accepted by receiver.
  5. `TestDeliveryBoundary_AgentRestartWithPendingSQLiteEvents`: Process terminates with pending events; storage reopened; all 5 events preserved with exact `event_id` and monotonic `seq_no`.
  6. `TestDeliveryBoundary_AbruptTerminationDuringForwarding`: Process crashes during deletion transaction; SQLite rollback preserves event in PENDING state.
  7. `TestDeliveryBoundary_AckWithoutDurableReceiverPersistence`: Edge contract verified; event deleted locally upon HTTP 202; demarcation of edge vs central platform durability documented.
- **Delivery Guarantees Documented**: Full formal specification in `docs/architecture/DELIVERY_GUARANTEES.md`.

### 4. Target Low-Spec Hardware Acceptance Criteria (`low_spec_acceptance_criteria.md`)
- **Formal Thresholds Defined**: Profile established for 2 vCPU / 2-4 GB RAM / eMMC OT edge gateways: steady-state CPU $\le 5\%$, burst CPU $\le 20\%$, RSS $\le 100 \text{ MB}$, storage growth $\le 10 \text{ MB/hr}$, write I/O $\le 500 \text{ KB/s}$, queue saturation $< 50\%$, detection latency $\le 50 \text{ ms}$, zero event loss.
- **Anti-Extrapolation Rule**: Mandates that multi-core development workstation results (i5-10300H) must NOT be extrapolated to qualify low-spec field hardware.

### 5. Linux Platform Differences & CI Validation (`linux_platform_differences.md`)
- **Platform Mechanics Analyzed**: Subprocess lifecycle (Job Objects vs POSIX process groups/signals), filesystem locking (mandatory Win32 vs advisory POSIX), timing resolution (15.6 ms vs high-res monotonic), SQLite WAL mapping, and event ingestion (ReadDirectoryChangesW vs inotify).
- **Anti-Inference Rule**: Windows results must not be used to infer Linux runtime safety.

### 6. Verification Outcomes
- `go vet ./agent/... ./server/... ./pkg/...`: PASS.
- `go test -v ./agent/internal/integration -run "TestDeliveryBoundary|TestWorkloadDemonstration|TestProvenance"`: 8/8 PASS.
- `go test -v ./agent/internal/integration -run "TestWorkload_YaraX|TestDeliveryBoundary|TestSubprocess"` (with CGO): 14/14 PASS.
- `go test -race -v ./agent/internal/integration -run "TestWorkload_YaraX|TestDeliveryBoundary|TestSubprocess"` (with CGO): 14/14 PASS.
- `go build -o endpoint.exe ./agent/cmd/endpoint`: PASS.

## 2026-11-10 Phase 4 Platform Test Compilation Separation, Strict YARA-X Provenance, Bounded Crash Output & Cleanup Survival Checkpoint (non-phase changing)

A focused qualification hardening checkpoint was completed on branch `fix/correctness-remediation-checkpoint`.
**Final Qualification Decision**: `PHASE 4 PARTIAL — REMAINING QUALIFICATION GAPS`.
Phase 4 remains **OPEN**; Phase 5 has not begun.

### 1. Platform-Specific Test Compilation Separation
- **Defect Addressed**: `provenance_test.go` previously referenced Windows-only `syscall` identifiers (`CreateFile`, `UTF16PtrFromString`) inside runtime `runtime.GOOS == "windows"` branches. In Go, runtime conditions do not skip compile-time type checking and symbol resolution, causing Linux cross-compilation (`GOOS=linux go test -c ./agent/internal/integration`) to fail with undefined symbols.
- **Remediation**:
  - Moved platform-specific unreadable file fixtures into build-tagged files:
    - `agent/internal/integration/provenance_windows_test.go` (`//go:build windows`): Windows Win32 `syscall.CreateFile` with `shareMode = 0` (exclusive lock failing subsequent opens with `ERROR_SHARING_VIOLATION`).
    - `agent/internal/integration/provenance_unix_test.go` (`//go:build !windows`): broken symlink (`/nonexistent/...`), ensuring deterministic `ENOENT` failure on `os.ReadFile` even when executed as root in Docker/CI containers where DAC `0000` permissions are bypassed.
  - Kept shared test files (`provenance_test.go`) completely free of platform-specific symbols.
  - Verified Windows compilation and Linux cross-compilation separately. Cross-compilation verified with `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c ./agent/internal/integration`.
  - Disclosed anti-inference rule: cross-compilation is compilation evidence only; Linux runtime validation requires execution in a native Linux environment (CI `ubuntu-latest`).

### 2. Strict YARA-X Evidence Provenance & Dual Boundary Verification
- **Dual Checkpoint Verification**: `TestWorkload_YaraX_ComponentIntegration_PositiveVersusHarmlessDetection` in `workload_detection_yarax_test.go` enforces pre-collection and post-collection boundary verification via `CheckSourceBoundary`.
- **Committed Clean Baseline Enforcement**: For accepted qualification evidence export (`EVIDENCE_EXPORT_DIR` or `EVIDENCE_EXPORT_TO_REPO=true`), the harness strictly requires a clean committed working tree (`dirty: false`). If dirty changes exist or revision changes during collection, the run is invalidated, export is refused, and failure diagnostics are retained.
- **Pre-Export Assertion Verification**: All assertions (Phases A through E, finding identity, causal linkage, reopen durability, performance invariants) are strictly evaluated before evidence export.
- **Historical Evidence Preservation**: Historical dirty smoke run (`docs/evidence/phase4/runs/yarax_20261110_090634/yarax_component_evidence.json`) is preserved. Clean evidence from commit `b31da96` is exported to `docs/evidence/phase4/runs/yarax_20261110_093542_b31da96c/yarax_component_evidence.json` with `source_revision: b31da96...`, `dirty: false`, zero event loss, and full nearest-rank latency percentiles.

### 3. Bounded Crash Subprocess Output & Noisy Child Regression
- **Bounded Buffers**: Replaced unbounded `*bytes.Buffer` in `ManagedCrashProcess` (`delivery_boundaries_test.go`) with thread-safe `*boundedBuffer` (`CrashStreamLimitBytes = 64 KB`). Added accessors (`Stdout`, `Stderr`, `StdoutTruncated`, `StderrTruncated`, `Truncated`, `ExitCode`, `Diagnostics`).
- **Termination vs Cleanup Distiction**: Forced termination via `Process.Kill` is distinguished from cleanup failure (`timeout waiting for crash subprocess reap`).
- **Noisy Child Subprocess Regression**: Implemented `TestCrashBoundary_NoisyChildProcess_BoundedOutputAndReap` using child helper mode `noisy_child`. The child emits continuous high-volume output; the test proves output is capped at the configured limit, truncation is flagged (`Truncated() == true`), the `[OUTPUT TRUNCATED]` notice is present, and the child is reaped within 5s with zero process leaks.

### 4. Component Evidence Cleanup Survival & Typed Structures
- **Typed Evidence Model**: Defined `YaraXComponentEvidence` and `ExportYaraXComponentEvidence` with staging and exclusive export to target directories (`WriteEvidenceExclusive`).
- **Cleanup Survival Subtest**: Replaced dummy JSON testing in `TestWorkload_YaraX_ComponentEvidenceExport` with an isolated subtest (`t.Run("StageAndExportInSubtest")`). Staging artifacts are created in `subT.TempDir()`; export writes to a persistent parent directory. After subtest returns and testing framework runs `t.Cleanup()`, the test asserts:
  1. Staging directory no longer exists.
  2. Exported evidence in persistent directory remains readable and complete with required provenance and timing fields.
  3. Repeated export strictly refuses overwrite.
  4. Write failure handling is verified when export destination is unwritable.

### 5. Strengthened Mandatory Verification Suite (`scripts/verify-phase4.ps1`)
- **Omission & Pattern Mismatch Detection**: Added checks in `scripts/verify-phase4.ps1` detecting Go test output containing `[no tests to run]` or `warning: no tests to run`, preventing unexecuted test suites from passing.
- **Linux Cross-Compilation Check**: Added step [11/11] verifying that `./agent/internal/integration` cross-compiles cleanly for Linux.
- **Dependency & Runtime Gate Transparency**: Explicitly reports Linux runtime execution gate as `BLOCKED` (requires native Linux runner). Explicitly identifies CGO-disabled omission of native YARA-X tests when `-NativeDetection` is omitted.
- **Verification Outcomes**: 13/13 runnable checks PASS, 1 BLOCKED dependency (Linux runtime execution gate). Full verification transcript saved to `docs/evidence/phase4/verification_latest.txt`.

## 2026-11-30 Phase 4 Evidence Preservation, Storage-Loss Accounting, Health Signals, Unified Scan-Status Quota & Migration Preflight Checkpoint (`test1.6.5` — non-phase changing)

- **Branch / Baseline**: `feature/phase-4-rules-governor-completion` (preserving baseline HEAD `92ffae2e71920a748b79e2ec4ff16ee0afad170d`, stashes untouched, uncommitted; **Phase 4 OPEN, Phase 5 NOT STARTED**).
- **Approved Constants Preserved**: `StorageBudgetBytes: 0` (`agent/cmd/endpoint/main.go`), `MaxArtifactSizeBytes: 50 MiB` (`artifact_cache.go`), conventional per-rule YARA-X in production, existing severity tiers (`DEBUG`/`INFO`/`WARNING` prunable; `CRITICAL`/`FATAL` protected).
- **1. Detection Evidence Preservation (`agent/internal/storage/loss_accounting.go`, `sqlite.go`)**:
  - Audited `events`, `detection/finding`, `detection_scan_status`, `Metadata["evidence_event_ids"]`, `source_event_id`, and `tenant_id`.
  - Added durable `finding_evidence_refs` table (with legacy backfill on `Init()`) tracking `ACTIVE`, `PRUNED_UNEXPORTED` (`QUOTA_PRUNED_FINDING_EVIDENCE`), `FINDING_PRUNED` (`QUOTA_PRUNED_FINDING`), `FORWARDED_ACKED` (on HTTP 202 `RemoveEvent`), `SOURCE_NOT_IN_EVENTS`, and `SOURCE_IN_DLQ`.
  - Increments `agent_state.evidence_loss_total`, emits `SignalTypeStorageEvidenceLoss`, and preserves `detection_scan_status` (no silent detachment). Documented comparative evaluation of Options A, B, and C awaiting owner policy approval in `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md` Section 7.
- **2. Bounded Telemetry-Loss Accounting (`telemetry_loss_ranges`)**:
  - Audited all 7 event/telemetry paths (quota pruning, pre-commit `STORAGE_EMERGENCY` rejections, queue overflow, DB pre-commit I/O errors, forwarder backoff retries / DLQ moves, HTTP 202 `RemoveEvent` exclusions, process termination rollback).
  - Implemented contiguous sequence coalescing + strict `maxLossRangeRows = 256` saturation folding (`compactLossLedgerOnePairTx`) retaining `tenant_id`, `source`, exact `event_count` sums, `rejected_before_commit_total` with retry deduplication (`maxRecentRejectedDedup = 256`), `RemoveEvent` exclusion from loss counters, and `ErrScanStatusNotFound` non-clean honesty.
- **3. Non-Blocking Post-Unlock Health Signaling (`agent/internal/health/health.go`, `agent/internal/storage/health_signals.go`, `agent/cmd/endpoint/main.go`)**:
  - Added `health.Notifier`, non-blocking `(*Manager).Notify`, atomic `DeliveryFailures()`, and distinct transitions (`NORMAL`, `PRUNING`, `RECOVERED`, `EMERGENCY`, `REJECTED_BEFORE_COMMIT`, `EVIDENCE_LOSS`) with anti-flooding deduplication and `90%` hysteresis recovery clearing (`storage_pressure_state = 'OK'`). Signals dispatch strictly outside `SQLiteStorage.mu` and internal tracker locks.
- **4. Unified SQLite Quota (`interfaces.ScanStatusStore`, `durable_status.go`, `sqlite.go`)**:
  - `RecordDurableScanStatus` and `GetDurableScanStatus` route through `SQLiteStorage.StoreScanStatus` / `GetScanStatusRecord` under `s.mu` and `enforceQuotaLocked()`, protecting `FAILED`/`COMPLETE_WITH_FINDINGS` as `CRITICAL` while preventing unbounded un-governed scan-status growth even with zero subsequent event writes.
- **5. Legacy Migration Preflight (`agent/internal/storage/preflight*.go`)**:
  - Enforces `PRAGMA wal_checkpoint(TRUNCATE)` busy-reader check (`ErrMigrationBusyWAL`, `BLOCKED_BUSY_WAL`) and free-space check (`>= 2*dbBytes + 1 MiB` DB dir, `>= dbBytes + 1 MiB` temp dir; `ErrMigrationInsufficientSpace`, `BLOCKED_INSUFFICIENT_SPACE`) without renaming intact DBs to `.corrupt.*`, persisting `migration_status` metadata and automatically retrying/completing once cleared.

## 2026-12-02 Phase 4 Final Loss-Accounting, Evidence-Lifecycle & Migration Corrections (`test1.6.6` — non-phase changing)

- **Branch / Baseline**: `feature/phase-4-rules-governor-completion` (preserving baseline HEAD `92ffae2e71920a748b79e2ec4ff16ee0afad170d`, stashes untouched, uncommitted; **Phase 4 OPEN, Phase 5 NOT STARTED**).
- **1. Transactional & Restart-Safe Rejected-Write Idempotency (`telemetry_rejected_events`)**: Replaced pre-commit in-memory slice dedup with transactional SQLite `telemetry_rejected_events` (bounded 256-entry window + `rejected_dedup_evicted_total`), eliminating TX-failure dedup poisoning and post-restart double counting without fabricating `seq_no`.
- **2. Attribution-Preserving Saturation Ledger**: Removed `<SATURATED_MULTIPLE>` placeholder rewriting; added `telemetry_loss_attribution_rollups` (`<= 256` unique streams) + `telemetry_loss_unattributed_overflow` (explicit `attribution_degraded`, `seq_range_lost`, `finding_ids_truncated`), preserving exact aggregate counts without merging unrelated tenants.
- **3. Queue Overflow Durable Accounting (`storage/queue_loss_bridge.go`)**: Wired unlocked `ExternalLossSink` on `EventQueue` (`ErrQueueAtCapacity`/`TryEnqueue`) and `filesystem.Collector` (`StateEmergency`/`StateResourceSaver`) through a bounded 64-bucket `ExternalLossBridge` flushed asynchronously + on `ExecuteShutdown`, with `.queue_loss_unrecorded.json` sidecar reconciled automatically on `SQLiteStorage.Init()`.
- **4. Complete Evidence Reference Lifecycle (`finding_evidence_refs`)**: Added `SOURCE_IN_DLQ`, `FINDING_IN_DLQ`, `ACKED_AFTER_EVIDENCE_LOSS`, `SOURCE_TENANT_MISMATCH`, tenant-scoped transitions across `RemoveEvent`/`MoveToDLQ`/prune, resolved-finding cleanup, and bounded terminal-ref compaction (`<= 256`, `compacted_evidence_refs_total`, `evidence_refs_saturated`).
- **5. Health Notification Suppression, Retry & Startup Sync**: Fixed ABAB failure-log alternation via per-signal `loggedFailureKeys` in both `storageHealthTracker` and `health.Manager`, retained bounded pending states across full-channel failures, emitted persisted `PRUNING`/`EMERGENCY` on both `Init()` and delayed `SetHealthNotifier()`, and cleared stale pressure on recovery.
- **6. SQLite VFS Temp-Dir & `temp_store = MEMORY` Preflight**: Aligned Windows (`GetTempPathW`, ignoring `SQLITE_TMPDIR`) and Unix (`SQLITE_TMPDIR -> TMPDIR -> /var/tmp -> /usr/tmp -> /tmp -> cwd -> dbDir`) with `modernc.org/sqlite@v1.57.0`; forced `PRAGMA temp_store = FILE;` around `VACUUM;` (restoring `MEMORY` afterward) so low-spec gateways do not hold `vacuum_db` in RAM and match preflighted disk space (`2*db + 1 MiB` DB dir, `db + 1 MiB` temp dir).
- **7. Scan-Status Quota Boundary**: Confirmed zero production raw-SQL bypasses, tracked `critical_emergency_writes_total`, and verified missing status returns `ErrScanStatusNotFound`.


