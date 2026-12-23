# Phase 4.3.6 — Closed-Loop Resource Governor Actuation & Constrained Burst Qualification

**Date:** 2026-12-10  
**Branch / HEAD:** `feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`  
**External Evidence Directory (Immutable Outside Repo):** `OTSOC-phase4-qualification-20261210-171500` (`CPU_MEMORY_CONTAINER_PROXY` — Docker Debian 12 `otsoc-linux-yarax:v1.20.0`, `go1.26.11 linux/amd64`, `--cpus=2 --memory=2g --memory-swap=2g`, WSL2 kernel `6.18.33.2-microsoft-standard-WSL2`, host CPU `13th Gen Intel(R) Core(TM) i7-13620H`, `cpu.max = 200000 100000`, `cpuset = 0-15`, `libyara_x_capi 1.20.0`)  
**Phase Status:** **Phase 4 remains OPEN**; **Phase 5 NOT STARTED**; **`StorageBudgetBytes = 0`**; **`SQLiteStorage.quotaBytes = 50 MiB`**; existing CPU (`80%`/`90%`), Memory (`200`/`300 MiB`), and Queue (`70%`/`90%`) thresholds unchanged.

---

## 1. Closed-Loop Actuation Trace & Collector Scope

End-to-end runtime closed loop verified across code inspection, `-race` unit/integration tests, and constrained Linux execution:

```text
OSResourceProvider (SQLiteResourceProvider -> linuxProvider / windowsProvider)
  -> Coordinator.Step(ctx, RuntimeSignals)   [driven serially by Design 3 Supervisor]
  -> Governor.EvaluateDimensions             [independent CPU / Memory / Queue / 4-state Storage]
  -> Transition -> AdaptationManager.OnTransition(tr) [serialized via dispatchMu]
  -> Registered Non-Critical Collectors.SetResourceState(state):
       1. filesystem.Collector  (NORMAL: all ops; RESOURCE-SAVER: drops Write/FILE_MODIFY; EMERGENCY: suspends all)
       2. inventory.Collector   (NORMAL: 1x interval; RESOURCE-SAVER: skips odd ticks = 2x interval; EMERGENCY: suspends ticks)
  -> ExternalLossSink (COLLECTOR_THROTTLED) & Health Signals (CPU_CAPACITY_UNVERIFIED, governor_storage_readiness)
  -> 30s Recovery Dwell -> recovery_timer -> Coordinator.Step -> StateNormal -> Collectors restore baseline operation
```

### Unthrottled Safety-Critical Boundaries (Preserved)
- `process.ProcessCollector`, `network.Collector`, `usb.Collector`, and `passivenetwork.Collector` do **not** implement `governor.AdaptableCollector` (`SetResourceState`) and are never registered with `AdaptationManager`.
- `ingestion.Engine`, `detection.Engine` (including native `YaraRule` & `RealIOCExecRule`), `detection_scan_status`, `finding_evidence_refs`, and `forwarder.Forwarder` remain 100% active during `RESOURCE-SAVER` and `EMERGENCY` (`TestClosedLoopGovernor_EndToEndCollectorActuationAndProtection`, `TestDetection_YaraXCPUPressure_ClosedLoopAdaptationAndEvidencePreservation`).

---

## 2. Empirical Burst Requalification Comparison (`2026-12-07` vs `2026-12-10`)

Both full-duration scenarios executed unshortened under `--cpus=2 --memory=2g --memory-swap=2g` in `production_supervisor` mode (`10s` normal cooldown, `2s` emergency bypass, `30s` ceiling, `30s` recovery, `StorageBudgetBytes = 0`, live `filesystem` + `inventory` `5s` collectors attached to `AdaptationManager`, synthetic stream + local mock HTTP `202` boundary — not physical eMMC gateway qualification and not PostgreSQL durability):

### 2.1 Scenario 4 — Extreme Burst (`extreme_burst_5m`, 5 min = `300s`, 3 × 10s @ `200 eps`, `6,000` events)

| Metric | Historical (`2026-12-07`, pre-4.3.4 measurement mode, `OTSOC-...-155241`) | Requalified (`2026-12-10`, `production_supervisor`, `OTSOC-...-171500`) | Proposed Target (`low_spec_acceptance_criteria.md`) |
|---|---:|---:|---|
| Run ID | `extreme_burst_5m_20261207T105919Z_445` | `extreme_burst_5m_20261210T114800Z_79` | Unapproved target |
| Actual Duration | `300.36s` (`300` samples) | `300.22s` (`300` samples) | `300s` |
| Peak Cgroup-Adjusted CPU | `58.50%` (avg `11.82%`) | `56.50%` (avg `5.63%`) | `<= 30.0%` (`FAIL_THRESHOLD_EXCEEDED`) |
| Peak / Avg Provider CPU (Step windows) | `58.43%` / `11.82%` (1s measurement ticks) | `18.00%` / `6.87%` (11 Supervisor steps over `10s–30s` windows) | `—` |
| CPU Confidence / Effective Cores | Unclassified (`runtime.NumCPU` skew fixed in 4.3.4) | `known` (`cgroup_v2_quota_and_cpuset`, `2.0` cores) | `—` |
| Peak / Min Process RSS | `23.02 MiB` (`24,137,728 B`) / `—` | `27.93 MiB` (`29,290,496 B`) / `17.68 MiB` (`18,538,496 B`) | `<= 100 MB` |
| Peak Write I/O Rate | `41.20 MiB/s` Peak (avg `2.34 MiB/s`) | `27.06 MiB/s` (`28,377,100 B/s`) Peak (avg `2.34 MiB/s` / `2,454,696 B/s`) | `<= 500 KB/s` sustained |
| Persistence Max / Final (DB+WAL+SHM) | `7.39 MiB` (`7,749,424 B`) / `7.39 MiB` | `7.56 MiB` (`7,929,624 B`) / `7.56 MiB` | `<= 50 MiB` quota |
| Peak Queue Saturation | `100.0%` (`4,936` episodes, `4,927` blocked) | `15.5%` (`31/200`, `0` episodes, `0` blocked) | `< 85%` |
| Supervisor Steps / Transitions | `0` transitions (measurement ticker blocked by `Budget=0`) | `11` steps (`8` ceiling beats, `max_ceiling_drift = 0.448ms`, avg `-0.274ms`), `0` transitions | `—` |
| Live Collector Activity | Not wired | `fs`: `150` create / `369` modify / `145` other (`0` drops); `inv`: `60` snapshots (`mean = 5.000s`, `0` skips) | `—` |
| Conservation / Scan Status | `6,000 / 6,000` (`valid=true`), `scan_status=6,000`, `watermark=6,000` | `6,000 / 6,000` (`valid=true`), `scan_status=6,000`, `watermark=6,000` | `0` event loss |

### 2.2 Scenario 3 — Standard Burst (`standard_burst_15m`, 15 min = `900s`, 10 × 30s @ `100 eps`, `30,000` events)

| Metric | Historical (`2026-12-07`, pre-4.3.4 measurement mode, `OTSOC-...-155241`) | Requalified (`2026-12-10`, `production_supervisor`, `OTSOC-...-171500`) | Proposed Target (`low_spec_acceptance_criteria.md`) |
|---|---:|---:|---|
| Run ID | `standard_burst_15m_20261207T110622Z_79` | `standard_burst_15m_20261210T115338Z_9` | Unapproved target |
| Actual Duration | `901.65s` (`901` samples) | `900.61s` (`900` samples) | `900s` |
| Peak Cgroup-Adjusted CPU | `62.00%` (avg `23.41%`) | `56.50%` (avg `17.84%`) | `<= 20.0%` (`FAIL_THRESHOLD_EXCEEDED`) |
| Peak / Avg Provider CPU (Step windows) | `61.69%` / `23.41%` | `55.30%` / `29.52%` (48 Supervisor steps over `10s–30s` windows) | `—` |
| CPU Confidence / Effective Cores | Unclassified (`StorageBlocked` short-circuit) | `known` (`cgroup_v2_quota_and_cpuset`, `2.0` cores) | `—` |
| Peak / Min Process RSS | `28.67 MiB` (`30,064,640 B`) / `—` | `33.71 MiB` (`35,352,576 B`) / `18.09 MiB` (`18,968,576 B`) | `<= 100 MB` |
| Peak Write I/O Rate | `12.52 MiB/s` Peak (avg `4.02 MiB/s`) | `15.05 MiB/s` (`15,781,882 B/s`) Peak (avg `4.19 MiB/s` / `4,397,877 B/s`) | `<= 500 KB/s` sustained |
| Persistence Max / Final (DB+WAL+SHM) | `19.31 MiB` (`20,246,392 B`) / `19.31 MiB` | `20.92 MiB` (`21,934,256 B`) / `20.92 MiB` | `<= 50 MiB` quota |
| Peak Queue Saturation | `100.0%` (`18,392` episodes, `18,328` blocked) | `9.0%` (`0` episodes, `0` blocked) | `< 85%` |
| Supervisor Steps / Transitions | `0` transitions (`StorageBlocked` short-circuit) | `48` steps (`20` ceiling beats, `123` cooldown-suppressed, `max_ceiling_drift = 0.849ms`, avg `-0.122ms`), `0` transitions | `—` |
| Live Collector Activity | Not wired | `fs`: `450` create / `1,073` modify / `445` other (`0` drops); `inv`: `180` snapshots (`mean = 5.000s`, `0` skips) | `—` |
| Conservation / Scan Status | `30,000 / 30,000` (`valid=true`), `scan_status=30,000`, `watermark=30,000` | `30,000 / 30,000` (`valid=true`), `scan_status=30,000`, `watermark=30,000` | `0` event loss |

### 2.3 Bottleneck & Governor Transition Assessment (Truthful Analysis)
1. **Why Governor Stayed `NORMAL` (`0` transitions) While Both Bursts Failed Proposed CPU/Write-I/O Targets:**
   - Instantaneous 1s peak CPU reached **`56.50%`** (`< 80%` `CPUSaverThreshold`), RSS stayed `<= 33.71 MiB` (`< 200 MiB` `MemorySaverBytes`), and queue saturation stayed `<= 15.5%` (`< 70%` `QueueSaverRatio`). Thus existing provisional governor thresholds were never breached.
   - Additionally, in Scenario 4 (`10s` bursts), because `Coordinator.Step` measures mean CPU between consecutive `Step`s (`10s` cooldown / `30s` ceiling), `Supervisor` reported `18.00%` max step-window CPU while 1s instantaneous procfs CPU hit `56.50%`. Conversely, in Scenario 3 (`30s` bursts), `10s` `ingestion_batch` triggers sampled inside the burst and saw `55.30%` provider CPU closely matching `56.50%` 1s cgroup CPU.
2. **Actual Resource Bottleneck Identified:**
   - Throttling non-critical `filesystem` (`~2 events/s`) and `inventory` (`1 snapshot/5s`) telemetry does **not** materially reduce burst CPU or write I/O during `100–200 eps` telemetry bursts.
   - Nearly all CPU (`56.50%`) and sustained write I/O (`2.34–4.19 MiB/s` avg, `15.05–27.06 MiB/s` peak) originates from **unbatched per-event synchronous SQLite WAL transactions** (three separate SQLite commit/update paths per event: `Store()`, `StoreScanStatus()`, and `RemoveEvent()`). Under non-race `2 vCPU` execution, `TestPhase3_DetectionPipeline_Stress` measured single-writer `Store()` + `StoreScanStatus()` throughput at **`74.59 events/sec`** (`134.11s` for `10,000` events creating `20,000` findings), confirming SQLite transaction frequency — not optional collectors — as the primary CPU and write-I/O bottleneck.

---

## 3. Supervisor Response Contracts & Operational Shutdown Policy

- **Emergency Response Decomposition (`3.4004s` Windows / `3.4010s` Linux observed in `TestQualification_Full30sSupervisoryCeilingAndRecovery`):**
  - **2s Emergency Bypass Cooldown (`DefaultSupervisorEmergencyBypassCooldown = 2s`):** Minimum inter-step spacing for urgent events after the prior `Coordinator.Step` completed (`~1.900s` remaining delay when urgent trigger arrived `0.100s` after Step A).
  - **Provider Sampling Time / In-Flight Step Delay (`1.500s` simulated slow step):** Either delays completion of an already-active Step A (pushing `lastStepAt` later before the `2s` bypass timer begins) or adds directly to Step B execution before transition completes.
  - **OS Scheduling Jitter (`~0.39–1.05ms`):** Timer/goroutine wakeup variance under 2-CPU contention.
  - **Actual End-to-End Response Time:** `max(0, 2s - elapsedSinceLastStep) + inFlightStepRemaining + nextStepSamplingTime + osJitter` = **`~3.400–3.401s`** under the `1.5s` slow-step fault test.
- **Practical Maximum `Coordinator.Step` Execution Budget:** `DefaultCoordinatorStepBudget = 500ms` (typical `< 1ms` for OS/procfs/cgroup/stat reads). Concurrent `Coordinator.Step` calls remain strictly prohibited; exceeding `500ms` logs a warning and increments `SupervisorStats.StepsOverBudget`.
- **Operational Shutdown Fail-Stop Policy (`DefaultSupervisorStopWarnTimeout = 5s`):** `Supervisor.Stop()` waits synchronously on `wg.Wait()` without spawning orphan goroutines or forcibly killing a hung provider so `Storage.Close()` (Step 9) can **never** race `SampleStorage()`. If a provider ignores `ctx.Done()` past `5s`, `Stop()` logs `ERROR: [Governor Supervisor] Shutdown fail-stop warning...` while preserving the storage lock until either the provider returns or external init/systemd escalation (`SIGKILL`) terminates the process cleanly (relying on SQLite WAL recovery at next startup).

---

## 4. Constrained Linux Process Overhead & Long-Idle Comparison (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`)

- **Extended `40.5s` `NORMAL` Idle (crossing live `30s` `supervisory_ceiling` wakeup):** CPU **`0.0208%`**, RSS **`9,420 KiB -> 9,796 KiB`** (`+376 KiB`), `beats = 1`.
- **`RESOURCE-SAVER` (`2.5s` window + `1,000` coalesced normal triggers):** CPU **`0.0480%`**, RSS **`10,292 KiB`**, `steps = 2`, `coalesced = 998`.
- **`EMERGENCY` (`2.5s` window crossing `2s` bypass + `500` urgent triggers):** CPU **`0.0839%`**, RSS **`10,800 KiB`**, `bypasses = 2`, `deferred = 0`.
- **Recovery (`RecoveryDuration = 500ms`):** **`553.69ms`**, `recTimers = 1`, `finalState = NORMAL`.
- **`TestAudit_SupervisorProcessResourceOverhead` (`2s` idle + `2,000` burst triggers):** `idleCPU = 0.072%`, `burstCPU = 2.207%` (`attempts = 2000`, `coalesced = 1998`, `steps = 1`, `urgentBypasses = 5`, `urgentDeferred = 50`, `recoveryDur = 38.71ms`).
- **`BenchmarkSupervisor_SteadyStateOverhead-2`:** **`14.33 ns/op`, `0 B/op`, `0 allocs/op`** (`76,416,630` ops).

*(Anti-Extrapolation Note: WSL2 / Docker Desktop measurements on an i7-13620H host do NOT qualify physical Atom/ARM Cortex-A53 eMMC gateways.)*

---

## 5. Sharded Verification Summary & Remaining Open Gates

All Linux shards ran in `otsoc-linux-yarax:v1.20.0` (`CGO_ENABLED=1`, `libyara_x_capi 1.20.0`, `--cpus=2 --memory=2g`):
- **`go vet` & Native Linux Builds (`endpoint`, `qualify`):** `PASS` (`0` warnings).
- **Shard A (`cgroup`, `health`, `collectors/filesystem`, `collectors/inventory`, `eventqueue`, `forwarder`, `resourcereport`, `qualification` `-race`):** `PASS` (`0` races).
- **Shard B (`governor` full `-race` incl. 30s ceiling/recovery + 40.5s idle overhead):** `PASS` (`127.296s`, `0` races).
- **Shard C (`TestClosedLoopGovernor_` `-race`):** `PASS` (`9.022s`, `0` races).
- **Shard D (`detection` `-race` excluding `TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix`):** `PASS` (`68.706s`, `0` races).
- **Shard E (`TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix` `-race -timeout 1800s`):** `PASS` (`639.20s` / pkg `640.223s`, `0` races). Together with Shard D, **100% of `./agent/internal/detection` passed under CGO `-race`**.
- **Shard F1 (`TestPhase3_DetectionPipeline_Stress` non-race, `10,000` events):** `PASS` (`134.11s`, `74.59 events/sec`). Excluded from `-race` per `.github/workflows/ci.yml` (`modernc.org/sqlite` TSan slowdown > `600s`).
- **Shard F2 (`integration` `-tags=yara_x -race`, excluding `TestPhase3_DetectionPipeline_Stress` [ran non-race] and 5 clean-repo/writable-`/src` provenance tests in `:ro` container bind mount):** `PASS` (`31.177s`, `0` races).

**Phase 4.3.5 Defect Count Correction:** Phase 4.3.5 identified and remediated **5** software defects (earlier prose summary mistakenly stated "four" while enumerating all 5 items).

**Remaining Open Phase 4 Gates (`Phase 4 = OPEN`, `Phase 5 = NOT STARTED`):**
1. Physical low-spec industrial hardware (`2 vCPU / 2-4 GiB / eMMC`) testing.
2. Unexecuted long/stack scenarios: Scenario 1 (`1h` idle), Scenario 2 (`2h` sustained), Scenario 5 (`4h` offline/reconnect against PostgreSQL + Valkey), Scenario 6 (`30m` Linux positive YARA-X).
3. Owner policy decisions: SQLite/scan-status safe batching architecture to meet `<= 20%` CPU & `<= 500 KB/s` write-I/O targets, authoritative `StorageBudgetBytes` headroom policy, and Slice 4C Stage 2+ retention/bounds approvals.
