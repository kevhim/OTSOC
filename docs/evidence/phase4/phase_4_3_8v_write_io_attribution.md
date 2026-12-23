# Phase 4.3.8V — Scenario 3 Write-I/O Root Cause Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Validation of Phase 4.3.8U Measurements

- `TotalWriteMB` / `total_write_bytes` is measured from Linux `/proc/self/io` `write_bytes` on the agent process.
- Units: SI decimal (`1 KB/s = 1,000 B/s`, `1 MB = 1,000,000 B`), with KiB/s also reported.
- **Mode A (`s3_mode_a_1.json`):**
  - `max_60s_rolling_write_io_bytes_per_sec`: **`1,105,625.56 B/s`** (**`1,105.63 KB/s`**) — **FAIL** (`> 500,000 B/s`).
  - `avg_write_io_bytes_per_sec`: **`597,133.92 B/s`** (`597.13 KB/s`), `total_write_bytes`: **`537,600,000 B`**.
  - `peak_cgroup_adjusted_cpu_percent`: `7.00%`, `peak_process_rss_bytes`: `47,976,448 B` (`45.75 MiB`).
- **Mode C (`s3_mode_c_1.json`):**
  - `max_60s_rolling_write_io_bytes_per_sec`: **`1,011,160.82 B/s`** (**`1,011.16 KB/s`**) — **FAIL** (`> 500,000 B/s`).
  - `avg_write_io_bytes_per_sec`: **`570,583.93 B/s`** (`570.58 KB/s`), `total_write_bytes`: **`513,675,264 B`**.
  - `peak_cgroup_adjusted_cpu_percent`: `5.50%`, `peak_process_rss_bytes`: `46,186,496 B` (`44.05 MiB`).

---

## 2. Per-Category Transaction & WAL Attribution

- **Mode A:** `CommitCount = 7531 == Sum(TxCombinationCounts)`, `WALBytesGrownTotal = 12,528,840`, `Ckpts = 21`, `EvIns = 30000`, `EvDel = 30000`, `SSIns = 30000`, `SSAck = 30000`, `SeqWr = 60000`.
  - `SCAN_STATUS`: `3,174` txs (`6.20 MB` WAL growth) | `STORE`: `3,231` txs (`3.69 MB`) | `FORWARDER`: `553` txs (`1.02 MB`) | `SCAN_STATUS + FORWARDER`: `315` txs (`0.98 MB`) | `STORE + FORWARDER`: `258` txs (`0.64 MB`).
- **Mode C:** `CommitCount = 7525 == Sum(TxCombinationCounts)`, `WALBytesGrownTotal = 12,513,120`, `Ckpts = 26`, `EvIns = 30000`, `EvDel = 30000`, `SSIns = 30000`, `SSAck = 0`, `SeqWr = 60000`.
  - `SCAN_STATUS`: `3,181` txs (`6.68 MB` WAL growth) | `STORE`: `3,257` txs (`3.82 MB`) | `FORWARDER`: `509` txs (`0.74 MB`) | `SCAN_STATUS + FORWARDER`: `327` txs (`0.74 MB`) | `STORE + FORWARDER`: `251` txs (`0.53 MB`).

---

## 3. Ranked Write Contributors & Recommended Optimization

1. **`SCAN_STATUS` (`opStoreScanStatuses`):** Largest WAL contributor (`~49–53%` of WAL growth; `30,000` `scan_status_inserts` + `30,000` `sequence_ledger_writes`).
2. **`STORE` (`opStoreEvents`):** Second largest (`~29–30%` of WAL growth; `30,000` `event_inserts` + `30,000` `sequence_ledger_writes`).
3. **`FORWARDER` (`opForwarderBatch`):** `30,000` `event_deletes` + (`30,000` `scan_status_ack_updates` in Mode A, `0` in Mode C), explaining Mode A's `+23.92 MB` higher total write bytes.

**Recommended opt-in optimization:** Coalescing/batching `detection_sequence_states` and `StoreScanStatuses` writes within `executeBatch` (disabled by default behind a feature flag), preserving `WAL`, `synchronous = NORMAL`, `50 MiB` quota, and all ACK/durability semantics.
