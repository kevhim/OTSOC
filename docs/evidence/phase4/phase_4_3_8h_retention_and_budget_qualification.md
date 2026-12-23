# Phase 4.3.8H — Scan-Status Retention Policy, Storage Budget & Scenario 3 Remediation

- **Date:** `2026-12-13`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`; `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`; `stash@{0}` & `stash@{1}` intact)
- **Preserved Production Settings:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `PRAGMA WAL`, `PRAGMA synchronous = NORMAL`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, **Decision J = `<= 500,000 B/s` (`500.00 KB/s` SI)**.
- **Phase Gate Verdict:** **Phase 4 OPEN; Phase 5 NOT STARTED; Scenario 3 Decision J remains UNRESOLVED (`948.47 KB/s > 500 KB/s` even with post-ACK compaction prototype).**

---

## 1. Stage 1 — Independent Scan-Status Lifecycle Audit

Traced across [scan_status_retention.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/scan_status_retention.go), [group_writer.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/group_writer.go), and [forwarder.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/forwarder/forwarder.go):
1. **Creation:** `detection.Engine` builds `ScanStatusRecord` with deterministic RFC 4122 UUIDv5 `StatusID` (`events.DeterministicScanStatusID`).
2. **Local Commit:** `StoreScanStatus` / `StoreDetectionBatch` inserts into `detection_scan_status` (table + 4 indexes) with `status_acked = 0`, `transport_state = 'PENDING'`, updating `detection_sequence_states` & `detection_status_watermarks`.
3. **Transport Eligibility:** `GetPendingScanStatuses` selects `status_acked = 0 AND transport_state IN ('PENDING', 'RETRY_WAIT')` with `next_transport_attempt_at` due.
4. **HTTP Receipt & Central Confirmation:** `Forwarder` POSTs `/v1/scan-statuses` (`200 OK` sync, `202 Accepted` async -> `/v1/scan-statuses/receipts`, `404` capability cooldown, `5xx` retry). Only `DBCommitted: true` is authoritative.
5. **Local ACK:** `AckScanStatusBatch` verifies `payload_sha256` and sets `status_acked = 1`, `status_acked_at`, `transport_state = 'ACKED'`.
6. **Retention & Recovery:** `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false` retains all ACKed rows indefinitely; on restart (`Init()`), `status_acked = 0` rows resume delivery and `status_acked = 1` rows remain for deduplication/audit.

---

## 2. Stage 2 — Storage-Policy Alternatives (`Options A, B, C`)

| Dimension | Option A: Bounded Post-ACK Clean Retention *(Recommended)* | Option B: Compacted ACKed Status Roll-Up | Option C: Bounded Durable Backlog (Quota-Gated) |
|---|---|---|---|
| **Bytes / Status** | `~588 B` (`ACKed`), `~503 B` (`unACKed`) | `~120 B` summary ref (estimated) | `~503 B` (`unACKed`) |
| **Max Storage** | `~0.65 MiB` @ `keepRecent = 1,000` (measured) | `~1–2 MiB` (estimated) | Up to `50 MiB` hard quota |
| **Required Indexes** | Existing 4 indexes (unchanged) | Existing + rollup table index | Existing 4 indexes |
| **Write Cost** | Low (`1` bounded `DELETE` batch/sec) | Medium (insert rollup + delete row) | High at `30k` rows (`23–27` WAL ckpts) |
| **Crash Recovery** | Transaction-safe; `status_acked = 0` untouched | Requires atomic rollup+delete tx | `status_acked = 0` untouched |
| **Audit / Evidence** | Preserves `COMPLETE_WITH_FINDINGS`, `PARTIAL`, `FAILED`, and last `N` clean ACKed | Preserves summary counts/IDs | Full raw history until `50 MiB` |
| **Data-Loss Risk** | **Zero** for unACKed/findings; trims only old clean ACKed | **Zero** for unACKed | Rejects `INFO` at `50 MiB`; `CRITICAL`/`FATAL` bypass |

---

## 3. Stage 3 — Storage-Budget Model (`20 / 100 / 250 EPS`)

- **Measured Footprint:** `503 B/row` unACKed (`14.38 MiB` @ `30,000` rows in `dbstat`); `588 B/row` ACKed (`17.20 MiB` @ `30,000` rows in `dbstat`); `CRITICAL`/`FATAL` bypass overrun measured at `+160,448 B` above `256 KiB` test quota (`TestStage6_NearQuotaBacklogRestartAndReconnectRecovery`).
- **Estimated Time to `50 MiB` Quota (`~104,000` unACKed scan statuses @ `503 B/row`, offline/404):**
  - `20 EPS`: `~86.7 min` (`~1.44 h`)
  - `100 EPS`: `~17.3 min`
  - `250 EPS`: `~6.9 min`

---

## 4. Stage 4 & Stage 5 — Opt-In Retention Prototype & Controlled 15m Scenario 3 Experiments

- **Opt-In Prototype:** Added `CompactAckedCleanScanStatuses(ctx, keepRecent, maxDelete)` in [scan_status_retention.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/scan_status_retention.go) (disabled by default; wired only via `-retention-prototype-keep` in [qualify/main.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/cmd/qualify/main.go)). Verified in `TestRetentionPrototype_NonDestructiveAckedCleanCompaction` ([retention_prototype_test.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/retention_prototype_test.go)): unACKed, findings, duplicate ACKs, tenant isolation, and restart recovery all preserved.
- **Scenario 3 (`15m`, `30,000` events, `otsoc-linux-yarax:v1.20.0`, `2 vCPU / 2 GiB`, `keep=1000`):**

| Run | Mode | Status Rows / Acked | Oldest Pending Age (s) | Max 60s Rolling WIO (KB/s SI) | Total Write (MB / B/ev) | `dbstat` Total | WAL Ckpts | Peak RSS |
|---|---|---:|---:|---:|---|---:|---:|---:|
| **Baseline `4.3.8G`** | `Mode A` (`200`) | `30,000` / `30,000` | `0.0` | `1,183.87` (**FAIL**) | `540.14 MB` (`18,005`) | `17.20 MiB` | `27` | `45.53 MiB` |
| **Prototype (`keep=1000`)** | `Mode A` (`200`) | **`1,000`** / `1,000` | `0.0` | **`948.47`** (**FAIL**) | `550.54 MB` (`18,351`) | **`0.65 MiB`** (`-96.2%`) | **`7`** (`-74.1%`) | **`31.98 MiB`** |
| **Baseline `4.3.8G`** | `Mode C` (`404`) | `30,000` / `0` | `900.0` | `1,008.13` (**FAIL**) | `513.03 MB` (`17,101`) | `14.69 MiB` | `23` | `43.67 MiB` |
| **Prototype (`keep=1000`)** | `Mode C` (`404`) | **`30,000`** / `0` | `900.6` | `1,012.78` (**FAIL**) | `511.93 MB` (`17,064`) | `14.72 MiB` | `23` | `44.86 MiB` |

- **Conclusion:** Post-ACK clean compaction (`Option A`) cuts `Mode A` `dbstat` footprint by **`-96.2%`** (`17.20 -> 0.65 MiB`) and WAL checkpoints by **`-74.1%`** (`27 -> 7`) while preserving 100% of `Mode C` unACKed rows, **but** Scenario 3 still exceeds `500,000 B/s` (`948.47 KB/s`) because `3,000` burst events in `30s` across `~7,586` commits still writes `~550 MB` to `/proc/self/io`.
