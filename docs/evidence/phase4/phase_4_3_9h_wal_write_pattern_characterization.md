# Phase 4.3.9H — SQLite WAL Write-Pattern Characterization

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Phase 4.3.9G Run Accounting Note

- Due to PowerShell variable expansion of `\$i` in Phase 4.3.9G, `strace_a_.log` (1 Mode A run) and `strace_c_.log` (1 Mode C run) were produced rather than 6 separate files.

---

## 2. WAL Syscall Write-Size Distribution (`agent.db-wal`)

- **Mode A (`strace_a_.log`):** `27,277` WAL calls, `14,302,664 B`, `5` syncs (`min=24`, `median=1024`, `mean=524.3`, `max=1024`):
  - `1024 B` (1 SQLite page): `13,648` calls
  - `<= 32 B` (WAL/frame header): `13,629` calls
- **Mode C (`strace_c_.log`):** `25,111` WAL calls, `13,147,680 B`, `4` syncs (`min=24`, `median=24`, `mean=523.6`, `max=1024`):
  - `1024 B` (1 SQLite page): `12,545` calls
  - `<= 32 B` (WAL/frame header): `12,566` calls

---

## 3. Recommended Controlled Experiment

- **Target:** Reduce dirty-page count per event (`13,648` / `12,545` 1024B pages for `2,000` events = `~6.3–6.8` dirty pages/event) by batching/coalescing `StoreScanStatuses` or `detection_sequence_states` updates where durability boundaries permit, behind an opt-in feature flag (`disabled` by default).
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
