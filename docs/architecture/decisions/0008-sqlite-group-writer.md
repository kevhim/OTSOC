# 0008 - Edge SQLiteGroupWriter (Strategy C) Architecture & Acceptance Contracts

## Status
Accepted (Feature-Flagged — Disabled by Default) via project-owner authorization on December 12, 2026 in the project conversation (`Decisions A–J`, with `E` and `H` modified).

## Context
Per-event synchronous SQLite WAL transactions in `SQLiteStorage` (`Store`, finding `Store`, `StoreScanStatus`, `RemoveEvent`) produced `3.02–4.02` serialized commits and `~117–126 KiB` write amplification per event, bottlenecking `2`-vCPU burst handling while throttling optional collectors failed to reduce SQLite WAL churn. An isolated prototype (`agent/internal/batchproto/`) established Strategy C (`SQLiteGroupWriter`), and Phase 4.3.8B identified eight production-parity gaps plus modified operational contracts (`E`, `H`).

## Decision
1. **Strategy C Writer (`A`, `B`, `C`, `D`):** Adopt a dedicated single-writer mailbox (`SQLiteGroupWriter`) inside `agent/internal/storage/` with `WriterQueueCap = 256`, `MaxBatchSize = 64`, `WriterLinger = 15ms`, **disabled by default behind a feature toggle** for safe rollback.
2. **Accumulation Window (`E` — Modified):** Limit batch accumulation to at most `50ms` measured from the oldest eligible operation. This is **not** an end-to-end event latency guarantee; total event queue wait must be measured and reported separately.
3. **Isolation & Commit Boundaries (`F`, `G`):**
   - Caller acknowledgement completes strictly **after `tx.Commit() == nil`**.
   - Return `ErrStoreFailedBeforeCommit` for deterministic pre-commit failures and `ErrStoreUncertain` for uncertain commit outcomes.
   - Fall back on recoverable multi-op batch errors to per-operation SQLite `SAVEPOINT`s with failed `EventID`/`StatusID` prerequisite propagation and tenant scoping across standalone findings and `BatchItem.Findings`.
4. **Lock Ordering & Safe Shutdown (`H` — Modified):**
   - The writer loop must **never** acquire `SQLiteStorage.mu`, preventing AB-BA deadlocks with read-only `InspectRetentionReadinessForTenant`.
   - `10s` is a bounded shutdown drain **attempt deadline**, not permission to close the DB underneath an active writer. On deadline expiry, stop accepting new work, report incomplete shutdown, wait for writer goroutine exit, and **only then** call `s.db.Close()`. Drain writer before storage/retention inspection.
5. **Acceptance Contracts (`I`, `J`):**
   - CPU acceptance: Scenario 3 worst individual `30s` burst mean `<= 20%`, Scenario 4 worst individual `10s` burst mean `<= 30%`, tail guardrails `p99`/`1s` peak `<= 40%` (Scenario 3) / `<= 45%` (Scenario 4), zero governor starvation.
   - Write-I/O acceptance: SI decimal `KB/s` (`1,000 B/s`), maximum `60s` rolling average `<= 500,000 B/s`, while also reporting `KiB/s`, burst-only rate, cumulative bytes, and `bytes/event` without masking existing prototype ceiling failures.

## Unresolved Policies Preserved Outside This ADR
- `StorageBudgetBytes = 0`
- `SQLiteStorage.quotaBytes = 50 MiB`
- `PRAGMA journal_mode = WAL` and `PRAGMA synchronous = NORMAL`
- Scan-status retention/compaction, sequence-ledger bounds, memory budgets, and physical industrial gateway hardware criteria remain unapproved and unchanged.

## Architectural Invariants
- Preserve all public `interfaces.Storage` / `ScanStatus*` / `StreamIdentityProvider` contracts and avoid SQLite schema migrations.
- Batching must be explicitly opt-in (`Enabled = false` default) with non-destructive runtime/config rollback to the legacy synchronous path.
