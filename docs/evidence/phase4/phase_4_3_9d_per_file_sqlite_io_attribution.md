# Phase 4.3.9D — Per-File SQLite I/O Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Container Tracing Capability & Limitation

- Checked `otsoc-linux-yarax:v1.20.0` for `strace`, `bpftrace`, and `perf`: none are installed in the container image.
- Consequently, per-FD syscall (`pwrite64`/`write`) separation between `.db`, `-wal`, and `-shm` cannot be directly traced inside `otsoc-linux-yarax:v1.20.0` without installing external tracing tools.

---

## 2. Aggregate vs Non-SQLite Attribution (from `s3_mode_a_1` & `s3_mode_c_1`)

- **Total process `write_bytes` (`/proc/self/io`):** `537,600,000 B` (Mode A), `513,675,264 B` (Mode C).
- **Evidence output (`resource_report.json`):** `1,204,776 B` (Mode A), `1,200,960 B` (Mode C) (`~0.22%` of total).
- **Remaining process writes (~99.78%):** Attributable to SQLite `.db` / `-wal` / `-shm` activity (`7,531` / `7,525` commits, `21` / `26` checkpoints).

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED**.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
