# Phase 4.3.8R — WAL Measurement Validation, Transaction Reconciliation & Scenario 3 Remediation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Exact WAL Metric Definition (`recordWALAndDBDelta`)

`recordWALAndDBDelta(combo)` (`agent/internal/storage/group_writer.go`) calls `w.s.statSQLiteSizes()` (`os.Stat` on `.db`, `-wal`, `-shm`) after each serialized writer transaction:
- When `walSz > w.lastStatWALBytes`, it adds `walGrow = walSz - w.lastStatWALBytes` to `WALBytesGrownTotal` and `TxWALBytesByCombo[combo]`.
- Negative deltas (truncation) are not subtracted; instead `WALCheckpointsObserved` is incremented when `walSz < w.lastStatWALBytes || (dbSz > w.lastStatDBBytes && walSz <= w.lastStatWALBytes)`.
- **Limitation:** `TxWALBytesByCombo` measures **positive WAL file-size growth observed after each serialized writer transaction**, not cumulative WAL frames written when WAL space is reused after a checkpoint.

---

## 2. Checkpoint & WAL-Reuse Test (`TestGroupWriter_WALReuseAfterCheckpoint`)

Added `agent/internal/storage/group_writer_wal_reuse_test.go` covering:
1. WAL growth without checkpoint (`WALBytesGrownTotal > 0`).
2. Explicit `PRAGMA wal_checkpoint(TRUNCATE)`.
3. Subsequent writes after checkpoint, verifying `sum(TxCombinationCounts) == CommitCount`.
- Passed in `otsoc-linux-yarax:v1.20.0` with `-race -tags yarax` (`ok redcyberfox/agent/internal/storage 1.497s`).

---

## 3. Physical Commit Reconciliation (`q_e` & `q_f`)

- **`q_e`:** `CommitCount = 428`, `Sum(TxCombinationCounts) = 428`, `Sum(TxWALBytesByCombo) = 12,413,560 == WALBytesGrownTotal`.
- **`q_f`:** `CommitCount = 438`, `Sum(TxCombinationCounts) = 438`, `Sum(TxWALBytesByCombo) = 12,429,280 == WALBytesGrownTotal`.
- **Scenario 3 Decision J:** Remains **UNRESOLVED / FAIL** (`<= 500,000 B/s` ceiling not met; full 15-minute Scenario 3 optimization/qualification remains open).
