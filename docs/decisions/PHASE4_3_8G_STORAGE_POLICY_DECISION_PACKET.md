# Phase 4.3.8G — Owner Storage-Policy Decision Packet (Scenario 3 Decision J)

- **Date:** `2026-12-13`
- **Status:** **PROPOSED / AWAITING EXPLICIT OWNER APPROVAL (DO NOT ACTIVATE)**
- **Current Preserved Settings:** `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `DefaultGroupWriterConfig().Enabled = false`, scan-status retention/compaction **disabled**, **Decision J ceiling = `<= 500,000 B/s` (`500.00 KB/s` SI) max 60s rolling write I/O**.

---

## 1. Empirical Problem Statement (Phase 4.3.8G Reconciled Evidence)

Under the audited time-weighted 60-second rolling write-I/O metric (`bytes_written_within_window / actual_window_duration_seconds`):
- **Scenario 4 (`extreme_burst_5m`, 5 min, `6,000` events):** **PASSES Decision J** in both `Mode A` (`402.32 KB/s` mean across `3` reps: `401.16..404.43 KB/s`) and `Mode C` (`409.32 KB/s` mean across `3` reps: `408.81..410.09 KB/s`).
- **Scenario 3 (`standard_burst_15m`, 15 min, `30,000` events):** **FAILS Decision J** in both `Mode A` (`1,183.87 KB/s` max 60s rolling at `[803.98..863.98s]`, `540.14 MB` total) and `Mode C` (`1,008.13 KB/s` max 60s rolling at `[794.00..853.99s]`, `513.03 MB` total).
- **Why Scenario 3 Exceeds `500 KB/s` Even When `Mode A` ACKs 100% of Statuses:**
  Because scan-status retention/compaction is disabled, all `30,000` `detection_scan_status` rows remain indefinitely in SQLite (`17.20 MiB` in `Mode A`, `14.69 MiB` in `Mode C` across 5 B-trees via `dbstat`), causing random-UUID B-tree index leaf dirtying and `23–27` WAL checkpoints (`wal_autocheckpoint = 12000`) to amplify `/proc/self/io` `write_bytes` from `~573 KB/s` (Cycle 1) to **`1,008–1,184 KB/s`** (Cycle 10).

---

## 2. Decision Options for Owner Review

| Option | Policy Change | Safety / Durability Impact | Expected Scenario 3 Impact | Owner Approval Status |
|---|---|---|---|---|
| **Option 0 (Status Quo)** | Keep `StorageBudgetBytes = 0`, retention disabled | Maximum local scan-status history (`>= 50 MiB` bound only via quota) | **Scenario 3 remains FAIL** (`1,008–1,184 KB/s > 500 KB/s`) | Current default |
| **Option 1 (Recommended): Bounded Post-ACK Scan-Status Compaction Only** | Compact/prune **strictly `status_acked = 1` AND `DBCommitted = true` AND `scan_status = 'COMPLETE_NO_FINDINGS'`** rows beyond `keepRecent` (e.g., `1,000–2,000` most recent ACKed clean rows), **NEVER** deleting unACKed (`status_acked = 0`), `RETRY_WAIT`, `CONFLICT`, `FAILED`, `PARTIAL`, or `COMPLETE_WITH_FINDINGS` statuses | Measured (`4.3.8H/I`): **`-96.2%` `dbstat` (`17.20 -> 0.65 MiB`)**, **`-74.1%` WAL checkpoints (`27 -> 7`)**, RSS `45.53 -> 31.98 MiB`; sequence/watermark idempotency preserved (`TestRetentionPrototype_DuplicateReplayAfterCompactionAndRestart` PASS), though per-row historical clean `payload_sha256` audit detail beyond `keepRecent` is removed | Reduces `Mode A` max 60s rolling WIO **`-19.9%`** (`1,183.87 -> 948.47 KB/s`), **still > `500 KB/s`** because `67.7%` of WIO comes from event ingestion/removal (`Exp B`); `Mode C` retains all `30,000` unACKed rows up to `50 MiB` quota | **PENDING OWNER APPROVAL** |
| **Option 2: Raise `StorageBudgetBytes` / Quota** | Non-zero `StorageBudgetBytes` or `quotaBytes > 50 MiB` | Increases disk ceiling on constrained gateways | Does **not** fix Cycle 10 `1,184 KB/s` write rate | **NOT RECOMMENDED** |

No retention, compaction, or `StorageBudgetBytes` change will be activated without explicit owner approval of Option 1 parameters.
