# Phase 4.3.9N — WAL Checksum Validation and Database Page Ownership

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Rolling WAL Checksum Validation (`validate_wal_and_ownership.py`)

- **Mode A (`snap_a/agent.db-wal`):** `hdr_cksum_ok = True`, `frames = 10,063`, `valid_cksum = 10,063`, `invalid_cksum = 0`.
- **Mode C (`snap_c/agent.db-wal`):** `hdr_cksum_ok = True`, `frames = 9,542`, `valid_cksum = 9,542`, `invalid_cksum = 0`.

---

## 2. Database Page Ownership (`dbstat` on `snap_a`)

| `pgno` | Page Type | Owner (`dbstat`) | Mode A Frames |
|---:|---|---|---:|
| 1 | `internal` | `sqlite_schema` | 276 |
| 22 | `leaf` | `detection_sequence_states` | 240 |
| 23 | `leaf` | `sqlite_autoindex_detection_sequence_states_1` | 238 |
| 24 | `leaf` | `idx_detection_sequence_states_event` | 238 |
| 8 | `leaf` | `idx_events_severity` | 197 |
| 4 | `leaf` | `events` | 196 |
| 7 | `leaf` | `idx_events_pending` | 196 |
| 3 | `leaf` | `agent_state` | 172 |
| 6 | `leaf` | `sqlite_autoindex_events_2` | 163 |

- **Conclusion:** `pgno 22, 23, 24` belong to `detection_sequence_states` and its two indexes, confirming that per-event `detection_sequence_states` + `events` B-tree/index leaf updates are the highest-frequency WAL page-modification targets.

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
