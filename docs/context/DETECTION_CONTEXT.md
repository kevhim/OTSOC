# Detection Context

Phase 3 (Detection Core) is COMPLETE (Gate 1, Gate 2, and Gate 3 CLOSED).
Phase 4 (Rural Hardening) detection completeness, concurrency isolation, and resource hardening are implementation complete on branch `feature/phase-4-rules-governor-completion`; acceptance remains **pending independent review** and Phase 4 low-spec hardware qualification (**Phase 4 OPEN; Phase 5 NOT STARTED**).
## Local Detection Foundation
The edge agent now implements a lightweight, deterministic, synchronous local detection engine (`agent/internal/detection`).

### Pipeline Boundary
- Telemetry durability is independently guaranteed.
- CanonicalEvents flow through SQLite `Store()`.
- ONLY upon successful `Store()` does `OnCommitted` invoke detection evaluation.
- Detection failure cannot discard or rollback the original telemetry.
- Findings are emitted as derived CanonicalEvents and stored securely in SQLite.

### Finding Representation
- A finding is just a CanonicalEvent with `source="local_detection"` and `category="detection/finding"`.
- It references the original telemetry event ID via `Metadata["evidence_event_ids"] = []string{originalEventID}`.
- Findings carry metadata like `rule_id`, `rule_version`, `severity`, `confidence`, and `reason`.
- The original telemetry event remains unmodified.

### Finding Identity and Deduplication
- `finding.event_id` is deterministically generated using **UUIDv5 (SHA-1)** mapped against an OID namespace.
- Canonical input string: `tenant_id:rule_id:rule_version:original_event_id`.
- Changing any component strictly produces a distinct finding identity without collisions.
- Duplicate evaluations remain completely idempotent.

### Rule Evaluation Order
- Rule execution is deterministic by iterating through a strictly ordered sequence (`[]Rule`), never relying on arbitrary map iteration.

### Error and Panic Isolation
- If a specific rule panics or returns an explicit evaluation error, the isolation boundary (`defer recover()`) catches the panic, aborts finding generation for that specific rule, and explicitly allows remaining rules and subsequent telemetry to continue processing smoothly without endpoint termination or telemetry rollback.
- Persistence failure of a finding is isolated and never rolls back original telemetry.

### Current IOC Fixture Limitations
- **`LOCAL-IOC-EXEC-001`**: A Foundation / Deterministic IOC Fixture.
- It is NOT a real-world malicious IOC feed and does not use external reputation services.
- Any confidence used by a rule must be explicitly identified as **RULE-DEFINED CONFIDENCE** unless it is actually empirically measured. For the fixture, 100.0 is rule-defined.
- Unsupported ATT&CK mappings (such as T1059 for mere executable path matching) have been removed.
- The Canonical Event currently lacks a reliable hash field, so a hash-based rule (`LOCAL-IOC-HASH-001`) could not be implemented. This is a documented schema/input gap.

### Synchronous Execution
- Benchmark evidence (~8.35 microseconds or 8355 ns/op, 7194 B/op, 100 allocs/op on Windows/amd64 13th Gen Intel i7) supports maintaining a purely synchronous evaluation pipeline for the current deterministic rule set. No async queues or worker pools are required yet.

### Resource Model & Passive/Offline Guarantees
- Bounded event queue and synchronous single-event evaluation in `endpoint/main.go`. No unbounded worker pools.
- Zero network traffic or OT state alterations triggered by rule evaluations.
- Note: Production code uses `GetArtifactBytes` + `ClearArtifactCache` (`AcquireArtifactBytes` byte-weighted leases exist in design proposal only). Existing `MaxArtifactSizeBytes` (50 MiB provisional) + 64 separately compiled YARA-X rules exceeds 100 MB RSS on large artifacts (`138.19 MiB` / `144.90 MB` RSS on 1x 50 MiB scan; `90.05 MiB` / `94.43 MB` compiled baseline); consolidated bundle compilation (`21.44 MiB` / `22.48 MB` compiled RSS, trading per-rule timeout isolation for bundle-timeout abort unless paired with timeout fallback) + `AcquireArtifactBytes()` + Option C hybrid scan-status retention are proposed for owner approval in `docs/decisions/PHASE4_STORAGE_AND_MEMORY_POLICY.md` (Phase 4 OPEN).

### Phase 4 Durable Scan Status, Concurrency Serialization & Resource Budgeting
- `Engine.Evaluate` returns a structured `*ScanResult` and persists terminal scan outcomes (`COMPLETE_NO_FINDINGS`, `COMPLETE_WITH_FINDINGS`, `PARTIAL_SCAN_BUDGET_EXCEEDED`, `PARTIAL_SCAN_RULE_TIMEOUT`, `FAILED`) to SQLite `detection_scan_status` so partial/failed evaluations cannot be mistaken for clean scans. Timeout classification uses strictly typed `errors.Is` matching (`ErrRuleScanTimeout` and `context.DeadlineExceeded`), never error-string heuristics.
- Concurrent calls to `Engine.Evaluate` for the same `(tenantID, eventID)` are serialized by a reference-counted `eventLockRegistry`.
- Event-scoped artifact reads (`GetArtifactBytes`) open the file descriptor first, validate size and completeness (rejecting short reads/`io.ErrUnexpectedEOF` and post-read metadata changes), use typed composite key `artifactCacheKey{tenantID, eventID}`, never cache failed reads, and clear cache entries via `ClearArtifactCache` while the event lock is still held.
- Cumulative rule admission cutoff (`DefaultMaxCumulativeScanDuration = 2.5s`) is evaluated before admitting each subsequent rule, accumulating strictly `rule.Evaluate(ev)` duration (including elapsed time prior to a rule panic) while excluding finding creation, validation, and database writes. It is an admission cutoff for subsequent rules rather than a hard end-to-end preemption deadline: an already-admitted rule runs to completion or scanner abort and may cause total duration to exceed `2.5s`.
- `PerRuleScanTimeout` (`2s`) sets a **best-effort** YARA-X native scanner timeout (`yrx_scanner_set_timeout` integer-second coarse heartbeat). It is neither a hard preemption guarantee nor a guaranteed minimum execution floor; setting `2s` avoids immediate single-tick aliasing seen at `1s` while remaining below the `2.5s` subsequent-rule admission cutoff.
- `RecordDurableScanStatus` and `GetDurableScanStatus` route through `interfaces.ScanStatusStore` when backed by `SQLiteStorage` (falling back to raw `StoreScanStatusSQL` only for bare `*sql.DB` tests/benchmarks, with zero raw-SQL bypasses in production) so scan-status persistence shares `s.mu` serialization, quota compaction/pruning, `critical_emergency_writes_total` saturation accounting, health signaling, validated `(source_event_id, tenant_id, device_id, stream_generation_id, seq_no)` `PENDING_SCAN -> SCANNED` sequence-ledger transitions (`detection_sequence_states` / `detection_status_watermarks` advancing strictly contiguously without compacting `detection_scan_status` rows yet), and `ErrScanStatusNotFound` honesty. Finding-to-source evidence dependencies are tracked in SQLite `finding_evidence_refs` (`ACTIVE`, `FORWARDED_ACKED`, `SOURCE_IN_DLQ`, `FINDING_IN_DLQ`, `PRUNED_UNEXPORTED`, `FINDING_PRUNED`, `ACKED_AFTER_EVIDENCE_LOSS`, `SOURCE_TENANT_MISMATCH`) with strict tenant isolation and bounded terminal-ref compaction (`<= 256`) without altering severity tiers (`DEBUG`/`INFO`/`WARNING` prunable; `CRITICAL`/`FATAL` protected).
