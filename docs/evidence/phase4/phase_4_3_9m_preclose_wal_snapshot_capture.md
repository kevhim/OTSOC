# Phase 4.3.9M — Pre-Close WAL Snapshot Capture

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Pre-Close Barrier & Snapshot Capture

Added diagnostic-only `-preclose-snapshot-dir` (`PreCloseSnapshotDir`) to `agent/cmd/qualify_prod/main.go` and `agent/internal/qualification/prod_bench.go` right before `db.CloseWithContext(ctx)` (after `FlushGroupWriter` and all workload drains complete).

### SHA-256 Hashes (`100 EPS × 10s`, `otsoc-linux-yarax:v1.20.0`)
- **Mode A (`snap_a`):**
  - `agent.db`: `129d76a5dd185ae0002de27a6520d93af46bf04a0065e66139d5375cba116fd9`
  - `agent.db-shm`: `2f7bc530dc516cff74626edba0766a3102a7fd15d47cb0f145c9ba3003a29ba5`
  - `agent.db-wal`: `2b1fb6e6cc1976266678a1184b95d7e80e50db8387b220a508720d86ccf492e8` (`10,546,056 B`)
- **Mode C (`snap_c`):**
  - `agent.db`: `129d76a5dd185ae0002de27a6520d93af46bf04a0065e66139d5375cba116fd9`
  - `agent.db-shm`: `97f9e0014dceae4a438dcfb8070040e65b1b0143113b4ccb1c3c6c9c3a33e220`
  - `agent.db-wal`: `1f6dd805a6d552810da3bebe2fe137ca8cc3f905c5241745667e1dc199d23c7f` (`10,000,048 B`)

---

## 2. WAL Frame & Page Identity Results (`parse_wal_frames.py`)

| Metric | Mode A (`snap_a/agent.db-wal`) | Mode C (`snap_c/agent.db-wal`) |
|---|---:|---:|
| WAL magic / format / page_size | `0x377f0682` / `3007000` / `1024` | `0x377f0682` / `3007000` / `1024` |
| Total valid-salt frames / trailing | `10,063` / `0` | `9,542` / `0` |
| Commit markers (`db_size > 0`) | `279` | `279` |
| Unique `pgno` / repeated `pgno` | `671` / `648` | `597` / `522` |
| Avg frames per unique `pgno` | `15.00` | `15.98` |
| Top `pgno`s | `1 (276), 22 (240), 23 (238), 24 (238)` | `1 (276), 22 (240), 23 (238), 24 (238)` |

- **Conclusion:** A small set of pages (`pgno 1, 22, 23, 24, ...`) is rewritten ~240–276 times across `279` commits (`15.00–15.98` frames per unique page).

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
