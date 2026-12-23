# Phase 4.3.9F — Syscall Attribution Parser Validation and Coverage

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Path-Aware `strace -f -yy` Diagnostic (`100 EPS × 20s`, Mode A)

- **Command:** `strace -f -yy -e trace=openat,close,dup,dup2,dup3,write,writev,pwrite64,pwritev,fdatasync,fsync,rename,renameat,renameat2,unlink,unlinkat,ftruncate -s 0 -o /out/strace_yy_a.log /tmp/qualify_prod -group-writer=true -eps=100 -duration=20s -finding-every=20 -forward-statuses=true -receiver-mode=mode_a_http200`
- **Reconciliation:** `TOTAL_SUCCESSFUL_WRITE_BYTES = 16,210,494 B == SUM_CATEGORIES = 16,210,494 B` (`0` unattributed bytes).

| Category / Path | Write Syscall Bytes | Share | Syncs |
|---|---:|---:|---:|
| `sqlite_wal` (`agent.db-wal`) | 14,512,480 B | 89.53% | 4 |
| `sqlite_db` (`agent.db`) | 1,686,528 B | 10.40% | 4 |
| `other_file` (`bench_yy_a.json` 8,777 B + `agent.db-journal` 2,080 B) | 10,857 B | 0.07% | 4 |
| `pipe_socket_anon` (`anon_inode:[eventfd]`) | 600 B | 0.00% | 0 |
| `sqlite_shm` (`agent.db-shm`) | 29 B | 0.00% | 0 |

- **Syscall counts:** `pwrite64 = 29,369`, `write = 76`.
- **Limitation:** Tracing data is diagnostic only (not Decision J qualification evidence) and measures userspace write syscalls, not block-layer or physical eMMC/NAND writes.

---

## 2. Final Verdict
- **SQLite `.db` + `-wal` + `-shm` + `-journal` accounts for 99.93%** of all successful write syscall bytes.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
