# Phase 4.3.8W — Opt-In SQLite Write Coalescing Experiment

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Mode A vs Mode C Difference (`537.60 MB` vs `513.68 MB`)

- **Mode A (`mode_a_http200`):** `30,000` `scan_status_ack_updates` (`opForwarderBatch` ACKs) + `30,000` `event_deletes` -> `537,600,000 B` (`1,105.63 KB/s` max 60s rolling).
- **Mode C (`mode_c_http404`):** `0` `scan_status_ack_updates` + `30,000` `event_deletes` -> `513,675,264 B` (`1,011.16 KB/s` max 60s rolling).
- The `23.92 MB` (`4.45%`) difference is directly attributable to the `30,000` `scan_status_ack_updates` performed in Mode A when the receiver returns `HTTP 200`.

---

## 2. Experiment A & Experiment B Feasibility Analysis

1. **Experiment A (`detection_sequence_states` coalescing):**
   - `detection_sequence_states` stores one row per `(tenant_id, device_id, stream_generation_id, seq_no)` to track per-event detection state (`pending_scan` -> `scanned`) for sequence-gap detection, watermark advancement, and crash recovery.
   - Watermark updates (`seqCache.flushWatermarks`) are **already** coalesced once per transaction in `executeBatch`.
   - Coalescing per-event `detection_sequence_states` rows across different `seq_no`s would lose per-event sequence-state durability and break gap/recovery semantics, so it was **not** implemented.
2. **Experiment B (`StoreScanStatuses` batching):**
   - `StoreScanStatuses` already batches multiple `opStoreScanStatuses` operations into shared `executeBatch` transactions (`3,174` txs for `30,000` scan statuses in Mode A = `~9.45` statuses/tx).

---

## 3. Remaining Phase 4 Exit Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
