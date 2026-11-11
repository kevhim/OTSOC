# RedCyberFox test1.5 — Independent source review

**Inputs:** `test1.5.zip` and Antigravity's Phase 4 Final Verification and Qualification Report (`Pasted text(10).txt`).  
**Review date:** 2026-11-11.  
**Scope:** Static audit of the supplied source and documentation; local checks possible without Go 1.26 or native YARA-X.  
**Conclusion:** Phase 4 remains open. The new features are present, but some runtime and security conditions remain unmet. The report's claimed Windows CGO and race successes are not independently re-executed here.

## Confirmed source observations and recommendations

### 1. HIGH — Governor adaptation is not operational in ordinary endpoint runtime
- `agent/cmd/endpoint/main.go` constructs `governor.CoordinatorConfig{StorageBudgetBytes: 0}` and runs one initial `coordinator.Step` in on-demand mode; further steps run only in optional measurement mode.
- `agent/internal/governor/coordinator.go` returns with `StorageBlocked=true`, `Evaluated=false` whenever the authoritative budget is zero. Consequently the transition callback will not activate via the normal coordinator path.
- Adaptation hooks and collector policies exist, and unit tests can exercise them, but that alone does not prove automatic production adaptation.
- **Recommended:** Complete approved budget calibration and add a bounded recurring coordination loop with explicit start/stop, backpressure handling and tests. Do not invent thresholds or bypass mandatory qualification.

### 2. HIGH — AdaptationManager collector state-ordering race
- `agent/internal/governor/adaptation.go`: `Register` captures `m.state`, appends the collector, unlocks, then calls `c.SetResourceState(currentState)`; `OnTransition` updates and later applies a new state outside the lock.
- A concurrent transition can apply `EMERGENCY` before the `Register` call applies its stale captured `NORMAL`, leaving the collector in the wrong state without a Go data race (atomic state storage).
- Concurrent transitions may also apply updates out of order.
- **Recommended:** Ensure versioned or serialized application of state changes across registration and transitions without lock inversion; add deterministic adversarial interleaving tests and verify eventual latest-state agreement.

### 3. HIGH — YARA-X per-event work can multiply by number of rules
- `agent/internal/detection/engine.go` synchronously calls every rule during the ingestion callback in `agent/cmd/endpoint/main.go`.
- `agent/internal/detection/yara_rule.go` may read up to 50 MiB and create a scanner **per rule, per event**. The manifest permits 64 rules; this could lead to the same artifact being read many times and cause substantial CPU/I/O/memory pressure on the intended low-spec gateway.
- **Recommended:** Test sustained positive workloads with multiple large artifacts and many loaded rules, add safe cumulative scan budgets, caching/batching if supported by YARA-X, and preserve durable event accounting. Avoid any unapproved action on OT devices.

### 4. MEDIUM — Compilation timeout is not hard cancellation
- `agent/internal/detection/loader_cgo.go` starts a goroutine that calls native compilation; `time.After(5s)` limits how long the caller waits but does not abort native compilation.
- **Recommended:** Identify a safe cancellable compilation mechanism or process-isolated worker with a hard resource/time limit; otherwise describe timeout as a wait deadline and monitor late work. Test repeated timeouts.

### 5. MEDIUM / SECURITY GATE — Manifest lacks trusted-source authentication
- `agent/internal/detection/manifest.go` checks SHA-256 file hashes; its `Signature` field is reserved for Phase 9 and is not verified. An actor who can edit both manifest and rule content can supply matching hashes.
- Directory root is checked with `os.Stat` (follows symlinks); separate `os.Lstat` and `os.ReadFile` leave a path substitution window if directories are writable by untrusted processes.
- **Recommended:** Restrict directory ownership and filesystem permissions in Phase 4; do not refer to bundles as cryptographically authenticated until trusted signatures are actually validated; document PKI as a Phase 9 gate. Consider handle-based, no-follow, bounded reads and immutable deployment practices.

### 6. MEDIUM — Linux shell scripts in ZIP contain CRLF and fail Bash parsing
- `scripts/verify-linux.sh` and `tools/validate_linux_usb.sh` fail `bash -n` when extracted from `test1.5.zip` on this Linux environment. `tools/build_linux_usbvalidator.sh` also has CRLF (its shebang can fail when run directly on Linux).
- Replacing CRLF with LF **in temporary copies only** made `bash -n` pass for all three.
- `.gitattributes` specifies LF checkout only for `*.go`, not `*.sh`.
- **Recommended:** Normalize the three scripts to LF and add `*.sh text eol=lf` to `.gitattributes`; run the Linux verification harness with the actual new revision.

### 7. Environment / readiness observations
- Default `agent.json` has no `monitor_paths` and no `rules_dir`. Filesystem collection and optional YARA-X rule loading will therefore not be active by default; the built-in pure-Go detection rule remains active.
- The report's 100 MiB default persistence policy is **a proposal**, while `StorageBudgetBytes` is zero and a separate `storageQuotaBytes` constant in `agent/cmd/endpoint/main.go` is 50 MiB. Align policies only after hardware measurements and approval.
- Docker Desktop was unavailable according to the supplied Antigravity report. Full PostgreSQL–Valkey–worker–API–endpoint–dashboard live E2E has not been demonstrated in that report.
- A historical WSL2 Linux verification run from Nov 10 exists under `docs/evidence/phase4/runs/linux_20261110_103917_57a49bd0`, but its recorded source revision predates the current YARA-X loader changes and native YARA-X was **blocked** in that run. New Linux runtime verification is still appropriate.
- ZIP has no `.git` directory. Its claimed branch/commit cannot be verified from ZIP alone.
- ZIP includes local `agent.db` and `usb_test.log`. Review and scrub or omit local runtime files before sharing the archive with third parties.

## Checks independently performed on this extracted snapshot

| Check | Outcome |
|---|---|
| ZIP structure | 379 entries, no path traversal entries |
| React tenant-isolation test (`npm test`) | PASS (1 test) |
| Go source `gofmt -l` | PASS (no unformatted files) |
| SQLite `PRAGMA integrity_check` on included `agent.db` | PASS (`ok`) |
| `bash -n scripts/verify-linux.sh` | FAIL — CRLF parsing |
| `bash -n tools/validate_linux_usb.sh` | FAIL — CRLF parsing |
| Temporary LF-normalized copies of 3 shell scripts | PASS `bash -n` |
| Full Go test suite / native YARA-X / race tests | NOT RUN — project requires Go 1.26; installed Go 1.23.2; offline toolchain fetch failed |
| React production build/lint | NOT RUN — dashboard dependencies not installed locally |
| Docker live E2E / physical low-spec hardware | NOT RUN in this review |

## Recommended next milestone

Repair source-level regressions (particularly stale governor state ordering and LF shell scripts), review resource-bound behavior under native YARA-X, then run the exact new revision on Linux CI and a constrained representative gateway. Preserve Phase 4 as OPEN until authoritative storage limits and hardware qualification are recorded, and do not claim production readiness until authentication/tenant controls and live E2E are addressed in their planned phases.
