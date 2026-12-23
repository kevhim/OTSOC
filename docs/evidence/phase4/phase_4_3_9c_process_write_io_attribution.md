# Phase 4.3.9C — Process-Level Write-I/O Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Measurement Implementation Audit

- **`/proc/self/io` (`agent/internal/qualification/cgroup.go:167`):** Reads `write_bytes` for the single `qualify` process (in-process agent + mock receiver; no child processes).
- **`TotalWriteBytes` (`harness.go:1455`):** `*envSnap.ProcIOWriteBytes - *startObsSnap.ProcIOWriteBytes` over `900.3s`.
- **`ComputeMax60sRollingWriteIO` (`harness.go:1473`):** 60-second rolling window over `CumWriteBytes` samples.

---

## 2. Process Write-Path Inventory (Scenario 3)

1. **SQLite `.db`, `-wal`, `-shm` (`SQLiteStorage` + `SQLiteGroupWriter`):** Dominant source (`537.60 MB` Mode A / `513.68 MB` Mode C total process writes; `7,531` / `7,525` commits; `21` / `26` checkpoints).
2. **Evidence output (`resource_report.json`):** `1.20 MB` (`1,204,776 B` Mode A, `1,200,960 B` Mode C) written at shutdown (`~0.22%` of total).
3. **Filesystem collector (`fs_watch`) & logging:** Negligible (`< 10 KB` logs; watch-only).

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
