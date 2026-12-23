# Phase 4.3.8F — Receiver-Mode Reconciliation, Durable Scan-Status Backlog & Scenario 3/4 Qualification

- **Date:** `2026-12-13`
- **Repository / Branch:** `kevhim/OTSOC` (`feature/phase-4-rules-governor-completion` at `4be3ea8c2131bbf09100bad256ea60831bf23a14`, `main` preserved at `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`, `stash@{0}` & `stash@{1}` preserved)
- **Feature Flag / Policy State:** `DefaultGroupWriterConfig().Enabled == false`, `StorageBudgetBytes = 0`, `SQLiteStorage.quotaBytes = 50 MiB`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, scan-status retention/compaction **disabled**, **Decision J ceiling unchanged at `<= 500,000 B/s` (`500.00 KB/s` SI)**, **Phase 4 OPEN**, **Phase 5 NOT STARTED**.
- **PostgreSQL / Valkey Boundary Statement:** All qualification receiver runs in this report use isolated in-process HTTP mocks (`agent/internal/qualification/receiver_modes.go`, `pg_durability_verified: false`). Central PostgreSQL and Valkey durability are **NOT** claimed from mock receiver runs and remain dependent on CI/disposable PostgreSQL + Valkey integration.

---

## 1. Stage 1 — Root Cause of HTTP `404` on `/v1/scan-statuses`

1. **Harness Mock Omission (Not Server Mismatch, Not Deliberate Fault Injection):**
   - `agent/cmd/qualify_prod` (`agent/internal/qualification/prod_bench.go:189-225`) registered both `POST /v1/ingest` (`202 Accepted`) and `POST /v1/scan-statuses` (`200 OK` with `DBCommitted: true`).
   - `agent/cmd/qualify` (`agent/internal/qualification/harness.go:353-368`) pre-dated scan-status forwarding support and registered **only** `POST /v1/ingest`, returning `http.StatusNotFound` (`404`) for all other paths including `/v1/scan-statuses`.
2. **Real Server Route Registration (`server/cmd/api/main.go:108-123`):**
   - Production `newServerMux` registers `/v1/ingest`, `/v1/scan-statuses` (`api.ScanStatusHandler`), `/v1/scan-statuses/receipts` (`api.ScanStatusReceiptHandler`), `/v1/retention/readiness`, `/v1/events`, `/v1/alerts`, and `/health`.
   - `server/internal/api/scan_status.go` implements both synchronous PostgreSQL `200 OK` (`DBCommitted: true`) and optional async Valkey `202 Accepted` (`DBCommitted: false`) + explicit `/v1/scan-statuses/receipts` verification.
   - Added `TestNewServerMux_RegistersIngestAndScanStatusRoutes` in [main_test.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/server/cmd/api/main_test.go) verifying `/v1/ingest`, `/v1/scan-statuses`, and `/v1/scan-statuses/receipts` are wired on `newServerMux` (`405` on GET, `400` validation on empty POST, never `404`).
3. **Client URL & Cooldown Behavior (`agent/internal/forwarder/forwarder.go`):**
   - `Forwarder` constructs `f.apiURL + "/v1/scan-statuses"` (`line 889`) and `f.apiURL + "/v1/scan-statuses/receipts"` (`line 1075`).
   - Prior to Stage 5 remediation, HTTP `404` was handled identically to `5xx` (`line 1014-1031`), burning per-row `RETRY_WAIT` (`1..20` -> `RETRY_EXHAUSTED`) SQLite updates inside `50`-row probes despite the `5s..30s` endpoint cooldown (`line 257-276`).

---

## 2. Stage 2 & Stage 3 — Paired Receiver Modes `A–E` (`100 EPS × 30s`, Linux `2 vCPU / 2 GiB`, `otsoc-linux-yarax:v1.20.0`)

Implemented shared `QualificationReceiver` in [receiver_modes.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/qualification/receiver_modes.go) (`mode_a_http200`, `mode_b_http202`, `mode_c_http404`, `mode_d_offline_reconnect`, `mode_e_http5xx`) and wired `-receiver-mode`, `-async-commit-delay`, `-outage-after`, and `-outage-duration` into `qualify_prod`, `qualify`, `prod_bench.go`, `harness.go`, and `reconcile.go`, alongside `WriteOpAttribution` + `dbstat` `InspectSQLiteTableFootprint` in [batch_types.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/batch_types.go), [group_writer.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/group_writer.go), and [sqlite.go](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/agent/internal/storage/sqlite.go).

| Mode (`100 EPS × 30s`, `5%` findings, `group-writer=true`) | Wall (s) | Events Gen / Acked Statuses | Conserved | Avg CPU (%) | Avg WIO (KB/s SI) | Max 60s WIO (KB/s SI) | Total Written (MB) | B / Event | Final DB / WAL (MiB) | Retry Updates |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| **Mode A (`mode_a_http200`, mock `DBCommitted=true`)** | 30.40 | 3,000 / 3,000 | `true` | 12.75 | 1,109.41 | 1,120.89 | 33.731 | 11,244 | 1.450 / 12.014 | 0 |
| **Mode B Held (`mode_b_http202`, `async-commit-delay=0s`)** | 30.41 | 3,000 / 0 | `true` | 11.02 | 1,071.30 | 1,080.80 | 32.575 | 10,858 | 1.384 / 11.158 | — |
| **Mode B Delayed (`mode_b_http202`, `async-commit-delay=2s`, 30s drain limit)** | 60.04 | 3,000 / 350 | `false` *(drain limit hit)* | 6.96 | 549.18 | 1,086.00 | 32.973 | 10,991 | — | — |
| **Mode C (`mode_c_http404`, pre-opt negative control)** | 30.41 | 3,000 / 0 | `true` | 11.02 | 1,070.83 | 1,083.32 | 32.563 | 10,854 | 1.384 / 11.159 | — |
| **Mode D (`mode_d_offline_reconnect`, 5s..15s TCP drop)** | 43.47 | 3,000 / 3,000 | `true` | 12.01 | 1,068.32 | 1,557.21 | 46.440 | 15,480 | — | — |
| **Mode E (`mode_e_http5xx`, 5s..15s HTTP 503)** | 30.42 | 3,000 / 3,000 | `true` | 12.12 | 1,117.45 | 1,130.49 | 33.989 | 11,330 | — | — |

### Key Stage 3 Attribution Finding (`Mode A` vs `Mode C`)
- **HTTP 200 ACK (`Mode A`) did NOT lower write I/O vs HTTP 404 (`Mode C`):** `Mode A` wrote **33.731 MB** (`11,244 B/ev`) vs `Mode C` **32.563 MB** (`10,854 B/ev`), because `Mode A` executed an additional `3,000` `UPDATE detection_scan_status SET status_acked = 1` mutations across 5 B-trees, while retention/compaction remained disabled (`0` deleted status rows).
- **Root Cause of `11–12.7 KB/event` Kernel `write_bytes`:** With `DefaultGroupWriterLinger = 15ms` and `DefaultGroupWriterAccumulationWait = 50ms`, `100 EPS` produces `~5` events/batch (`685` commits in `30s` = `22.8 commits/s`), dirtying `11,863` 1KB WAL frames (`12.43 MB` WAL + `1.52 MB` DB) with `~2.4×` Linux 4KB OS page-cache writeback amplification (`33.73 MB` `/proc/self/io` `write_bytes`). Note: `/proc/self/io` measures Linux kernel page-cache writeback, **not** physical eMMC NAND flash wear.

---

## 3. Stage 4 — `30,000`-Status Backlog Footprint, `50 MiB` Quota & Recovery

- **30k Linux Backlog Measurement (`250 EPS × 120s`, `mode_c_http404`):**
  - `30,000/30,000` events conserved (`0` pending events/findings), `30,000` retained unACKed scan statuses (`263` pre-opt retry updates, `17` WAL checkpoints, `382.636 MB` `/proc/self/io` `write_bytes`, `12,755 B/ev`).
  - **Exact `dbstat` Footprint of `30,000` Retained `detection_scan_status` Rows (`14.38 MiB` = `28.8%` of `50 MiB` quota):**
    - `detection_scan_status`: `7,581` pages (`7,762,944 B`)
    - `idx_detection_scan_status_stream_ack`: `3,000` pages (`3,072,000 B`)
    - `sqlite_autoindex_detection_scan_status_2` (`source_event_id`): `2,021` pages (`2,069,504 B`)
    - `sqlite_autoindex_detection_scan_status_1` (`PRIMARY KEY status_id`): `1,502` pages (`1,538,048 B`)
    - `idx_detection_scan_status_transport_state`: `620` pages (`634,880 B`)
    - Total `detection_scan_status` + 4 indexes: **`15,077,376 B` (`14.38 MiB`, ~502.6 B/row)**; all other tables were `1` page (`1,024 B`) each.
- **Quota Pressure, Emergency Bypass & Recovery Verification (`TestStage4_BacklogQuotaPressureEmergencyBypassAndReconnectRecovery`):**
  - Verified deterministically against `256 KiB` test quota that non-prunable backlog triggers non-critical `INFO` quota rejection (`rejected_before_commit_total > 0`), `CRITICAL` findings bypass quota (`critical_emergency_writes_total > 0`), and all retained pending `detection_scan_status` rows transition cleanly to `status_acked = 1` upon reconnection.

---

## 4. Stage 5 — Durability-Safe Optimizations Implemented

1. **HTTP `404` Endpoint-Capability Cooldown Separation (`agent/internal/forwarder/forwarder.go`):**
   - Added `sawUnsupported404` on `statusMutationSink`. When `POST /v1/scan-statuses` returns HTTP `404`, `Forwarder` enters the `5s..30s` exponential endpoint cooldown (`statusConsecEndpointFails`) and increments `statusRetryTotal` in memory **without** mutating `detection_scan_status` (`RETRY_WAIT` -> `RETRY_EXHAUSTED`) in SQLite.
   - Result: `ScanStatusRetryUpdates` dropped to **`0`** across both `30s` Mode C and full `15m` Scenario 3 Mode C (`30,000` rows preserved safely in `PENDING`), and recovery to `200 OK` drains/ACKs all rows (`TestForwarder_CoordinatedLoop_ScanStatus404CooldownAndRecovery` PASS).
2. **Forwarder Burst Coalesce Window (`forwarderBurstCoalesceWindow = 500ms`):**
   - Increased inter-wakeup coalescing from `300ms` -> `500ms` when `WriterEnabled()` is active, batching more event deletes + status ACKs per `CommitForwarderBatch` without breaking drain SLAs.
- **Post-Opt `30s` Paired Check (`100 EPS × 30s`):** `Mode A` (`34.370 MB`, `1,122.25 KB/s`, `669` commits, `0` retry updates); `Mode C` (`32.657 MB`, `1,067.76 KB/s`, `682` commits, **`0` retry updates**).

---

## 5. Stage 6 — Full Unshortened Scenario 3 & Scenario 4 Results (`Mode A` vs `Mode C`, Reported Separately)

All four runs executed sequentially inside `otsoc-linux-yarax:v1.20.0` (`--cpus=2 --memory=2g --memory-swap=2g`, `-governor-mode=production_supervisor`, `-sqlite-group-writer=true`, `-opt-in`):

| Workload & Mode | Duration (s) | Events Conserved | Statuses Retained / Acked | Retry Updates | Avg / Peak Cgroup CPU (%) | Decision I (CPU) | Avg WIO (KB/s SI) | Max 60s Rolling WIO (KB/s SI) | Decision J (`<= 500 KB/s`) | Total Write (MB) | Final `detection_scan_status` `dbstat` |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|---:|---:|
| **Scenario 4 (`extreme_burst_5m`) — Mode A (`200 OK`)** | 300.22 | 6,000 / 6,000 (`true`) | 6,000 / **6,000** | 0 | 2.01 / 23.50 | **PASS** (`<=30%` burst, `<=45%` peak) | 218.75 | **917.09** | **FAIL** (`> 500`) | 69.980 | — |
| **Scenario 4 (`extreme_burst_5m`) — Mode C (`404`)** | 300.29 | 6,000 / 6,000 (`true`) | 6,000 / **0** | **0** | 1.90 / 21.00 | **PASS** | 206.41 | **850.94** | **FAIL** (`> 500`) | 66.818 | — |
| **Scenario 3 (`standard_burst_15m`) — Mode A (`200 OK`)** | 900.78 | 30,000 / 30,000 (`true`) | 30,000 / **30,000** | 0 | 4.36 / 21.50 | **PASS** (`<=40%` peak) | 562.88 | **1,173.86** | **FAIL** (`> 500`) | 534.958 | **17.15 MiB** (`17,986,560 B`) |
| **Scenario 3 (`standard_burst_15m`) — Mode C (`404`)** | 900.39 | 30,000 / 30,000 (`true`) | 30,000 / **0** | **0** | 3.93 / 19.50 | **PASS** | 538.47 | **1,117.41** | **FAIL** (`> 500`) | 503.865 | **14.66 MiB** (`15,366,144 B`) |

### Why Decision J Still Fails Without Owner-Approved Retention/Compaction
With `StorageBudgetBytes = 0` and scan-status retention/compaction disabled, retaining all `30,000` `detection_scan_status` rows (`14.66–17.15 MiB` across 5 B-trees) causes random-UUID index leaf splits and `25` WAL checkpoints (`wal_autocheckpoint = 12000`), keeping Scenario 3 max 60s rolling write I/O at **`1,117–1,174 KB/s`** (and Scenario 4 at **`851–917 KB/s`**) regardless of whether the central receiver returns HTTP `200` (`Mode A`) or HTTP `404` (`Mode C`). Safely meeting `<= 500,000 B/s` on sustained workloads requires an explicit owner-approved post-ACK scan-status retention/compaction policy (never auto-deleting unACKed records).
