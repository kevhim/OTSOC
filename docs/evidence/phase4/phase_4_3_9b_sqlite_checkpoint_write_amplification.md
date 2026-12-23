# Phase 4.3.9B — SQLite Checkpoint Write Amplification Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Current Checkpoint Configuration & Invocation Paths

- **`PRAGMA wal_autocheckpoint`:** Set to `12000` frames (`~12.3 MiB` at `page_size=1024`) on `w.conn` (`agent/internal/storage/group_writer.go:266`) and `s.db` (`agent/internal/storage/sqlite.go:379`); legacy disabled uses `page_size=4096`, `wal_autocheckpoint=1000`.
- **Explicit `PASSIVE` checkpoints:** `group_writer.go:1136` (on `w.conn`) and `sqlite.go:2381` (on `s.db`).
- **Explicit `TRUNCATE` checkpoints:** `sqlite.go:1754` (footprint/readiness inspection) and `preflight.go:279` (pre-migration).
- **`WALCheckpointsObserved` (`group_writer.go:1547-1548`):** Increments when `walSz < w.lastStatWALBytes || (dbSz > w.lastStatDBBytes && walSz <= w.lastStatWALBytes)` after a serialized writer transaction.

---

## 2. Root-Cause Conclusion

- In Scenario 3 (`s3_mode_a_1.json`, `s3_mode_c_1.json`), `WALCheckpointsObserved` was `21` (Mode A) and `26` (Mode C) over 15 minutes (`900.3s`), with `wal_autocheckpoint = 12000` already batching ~12.3 MiB of WAL per checkpoint.
- Checkpoints are **not** the primary driver of the `1,105.63 KB/s` (Mode A) / `1,011.16 KB/s` (Mode C) max 60s rolling WIO; the dominant driver remains the `30,000` `STORE` + `30,000` `SCAN_STATUS` + `30,000` `FORWARDER` operations (`7,531` commits).
- No checkpoint configuration was altered.

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED**.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
