# Phase 4.3.8S — Cumulative WAL Instrumentation & Scenario 3 Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. SQLite Driver & WAL Hook Audit

Audited `modernc.org/sqlite` (`v1.57.0` in `agent/go.mod`) via `go doc modernc.org/sqlite`:
- **Supported hooks:** `RegisterConnectionHook(ConnectionHookFn)`, `CommitHookFn`, `RollbackHookFn`, `PreUpdateHookFn`, `HookRegisterer`.
- **Not supported:** `sqlite3_wal_hook` / `RegisterWALHook` and `sqlite3_wal_checkpoint_v2` hooks are **not** exposed by `modernc.org/sqlite`.
- **Limitation:** Exact per-transaction cumulative WAL-frame counting across WAL reuse cannot be obtained from driver WAL hooks without modifying or bypassing the pure-Go driver.
- **Measurable alternatives:**
  1. `WALBytesGrownTotal` / `TxWALBytesByCombo`: positive WAL file-size growth observed after each serialized writer transaction.
  2. `TotalWriteBytes` / `ComputeMax60sRollingWriteIO`: Linux `/proc/self/io` `write_bytes` delta (captures cumulative process write I/O even when WAL space is reused).

---

## 2. E/F Reconciliation (from `q_e.json` & `q_f.json`)

- **Experiment E (`q_e`, 5% findings):** `CommitCount = 428`, `Sum(TxCombinationCounts) = 428`, `WALBytesGrownTotal = 12,413,560`, `Sum(TxWALBytesByCombo) = 12,413,560`.
- **Experiment F (`q_f`, no findings):** `CommitCount = 438`, `Sum(TxCombinationCounts) = 438`, `WALBytesGrownTotal = 12,429,280`, `Sum(TxWALBytesByCombo) = 12,429,280`.

---

## 3. Scenario 3 & Decision J Verdict

- **Scenario 3 Decision J (`<= 500,000 B/s`):** **FAIL / UNRESOLVED**. Full 15-minute Scenario 3 qualification was not executed in this session (Docker Desktop daemon was stopped after server restart).
- **Physical hardware qualification:** eMMC 5.1 / SATA DOM qualification remains outstanding.
