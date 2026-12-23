# Phase 4.3.8Y — STORE and SCAN_STATUS Write Amplification Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Sequence-Ledger Accounting (`SeqWr = 60,000`)

- `opStoreEvents` (`30,000` events) inserts `30,000` `detection_sequence_states` rows (`SequenceLedgerWrites++`).
- `opStoreScanStatuses` (`30,000` statuses) updates/marks those `30,000` `detection_sequence_states` rows (`SequenceLedgerWrites++`).
- Total: `30,000 + 30,000 = 60,000` logical sequence-ledger writes.

---

## 2. Schema & Index Footprint (`s3_mode_a_1.json`)

| Table / Index | Pages | Bytes |
|---|---:|---:|
| `detection_scan_status` | 10,175 | 10,419,200 |
| `idx_detection_scan_status_stream_ack` | 3,037 | 3,109,888 |
| `sqlite_autoindex_detection_scan_status_2` | 2,316 | 2,371,584 |
| `sqlite_autoindex_detection_scan_status_1` | 1,493 | 1,528,832 |
| `idx_detection_scan_status_transport_state` | 580 | 593,920 |

- `detection_scan_status` + its 4 indexes total **`17,601` pages (`18.02 MB`)** at the end of Scenario 3 (with retention/compaction disabled).

---

## 3. Recommended Optimization & Remaining Phase 4 Requirements

- **Primary target:** `detection_scan_status` row/index write amplification (`49–53%` of WAL growth) and per-event `detection_sequence_states` dual-write (`60,000` writes for `30,000` events).
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- **Remaining Phase 4 requirements:** Scenario 3 Decision J remediation + full 15-minute re-qualification, Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification.
