# Phase 4.3.9I — SQLite WAL Frame-Level Validation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Exact WAL Write-Size & Offset Validation (`wal_frame_check.py`)

| Metric | Mode A (`strace_a_.log`) | Mode C (`strace_c_.log`) |
|---|---:|---:|
| `32 B` at `offset = 0` (WAL file header) | 2 calls (64 B) | 2 calls (64 B) |
| `24 B` at `offset = 32 + 1048k` (frame header) | 13,627 calls (327,048 B) | 12,564 calls (301,536 B) |
| `1024 B` at `offset = 56 + 1048k` (page payload) | 13,648 calls (13,975,552 B) | 12,545 calls (12,846,080 B) |
| `unaligned` writes | **0** | **0** |
| `unique_offsets` / `repeated_offsets` (WAL reuse) | 23,129 / 4,148 | 22,971 / 2,140 |

- **Conclusion:** Every single WAL `pwrite64` syscall aligns **100%** with the SQLite WAL format (`32 B` header at `0`, `24 B` frame header at `32 + 1048k`, `1024 B` page payload at `56 + 1048k`), with `0` unaligned writes.

---

## 2. Dirty-Page Hypothesis Assessment
- Frame count (`~13,627–13,648` in Mode A; `~12,545–12,564` in Mode C) measures **total WAL frames written** (including repeated writes to the same B-tree/root/freelist pages across commits), **not** unique dirty pages per event.

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
