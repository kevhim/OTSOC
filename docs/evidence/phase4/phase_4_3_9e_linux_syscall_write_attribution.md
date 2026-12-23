# Phase 4.3.9E — Linux Syscall-Level Write Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Diagnostic Environment & Command

- **Image:** Disposable `otsoc-linux-yarax:v1.20.0` container with `strace` installed (`--cap-add=SYS_PTRACE`, `--cpus=2 --memory=2g`).
- **Command:** `strace -f -e trace=openat,write,pwrite64,fdatasync,fsync,close -s 0 -o /out/strace_a.log /tmp/qualify_prod -group-writer=true -eps=100 -duration=20s -finding-every=20 -forward-statuses=true -receiver-mode=mode_a_http200`

---

## 2. Per-FD Write Syscall Totals (`strace_a.log`)

| FD | Write Syscall Bytes | Write Calls | Sync Calls (`fdatasync`/`fsync`) | Role |
|---|---:|---:|---:|---|
| `fd:7` | 14,249,424 B (14.25 MB) | 27,229 | 8 | SQLite `-wal` |
| `fd:12` | 2,258,412 B (2.26 MB) | 1,919 | 0 | Pipe / socket / temp |
| `fd:4` | 1,060,864 B (1.06 MB) | 1,036 | 3 | SQLite `.db` |
| `fd:11` | 503,808 B (0.50 MB) | 492 | 1 | SQLite `.db` / `-wal` |
| `fd:13` | 323,834 B (0.32 MB) | 1,880 | 0 | Pipe / socket |
| `fd:1` | 8,777 B | 1 | 0 | `stdout` (`bench_a.json`) |

- **Root-cause conclusion:** SQLite `-wal` (`14.25 MB`, `27,229` writes) + `.db` (`1.06 MB`) directly account for the dominant share of all file-write syscalls.

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED**.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
