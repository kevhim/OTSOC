# Phase 4.3.9G — Comparative SQLite File-Write Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Mode A vs Mode C `strace -f -yy` Comparison (`100 EPS × 20s`, `otsoc-linux-yarax:v1.20.0`)

| Run | Total Bytes | `agent.db-wal` | WAL % | `agent.db` | `agent.db-journal` | `agent.db-shm` | `other` | `pipe/sock` | `unattributed` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Mode A (`strace_a_.log`) | 15,892,993 | 14,302,664 | 89.99% | 1,579,008 | 2,080 | 32 | 8,713 | 496 | 0 |
| Mode C (`strace_c_.log`) | 14,620,450 | 13,147,680 | 89.93% | 1,461,248 | 2,080 | 32 | 8,714 | 696 | 0 |

- **`agent.db-journal` (`2,080 B`):** Written during initial database creation/PRAGMA setup before `PRAGMA journal_mode = WAL;` takes effect.
- **Conclusion:** SQLite WAL dominance is consistent across both Mode A (`89.99%`) and Mode C (`89.93%`), with `0` unattributed bytes.

---

## 2. Decision J & Next Experiment
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- **Next experiment:** Reduce WAL frame generation per event (`STORE` + `SCAN_STATUS`) without altering `WAL` or `synchronous = NORMAL`.
