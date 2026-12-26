# Phase 4 Decision J — Process Write-I/O Baseline & Optimization Plan

## 1. Decision J Measurement Contract
- **Metric:** `max_60s_rolling_write_io_bytes_per_sec <= 500,000 B/s` (SI decimal bytes/sec, strict `>= 59.9s` rolling window over OS `/proc/<pid>/io` `write_bytes` for the agent process).
- **Workload:** `qualify_prod`, `100 EPS`, `120s` diagnostic run (`2 CPUs`, `2 GiB RAM`, `otsoc-linux-yarax:v1.20.0`).

## 2. Reproducible Baseline (`task-16475`, Mode C)
Flags: `-duration=120s -eps=100 -receiver-mode=mode_c_http404 -group-writer=true -experimental-v2-ranges=true -experimental-compact-seq-ranges=true -experimental-group-scan-range-writes=true`
- **Duration:** `120.59s` | **Events:** `12,000` (`conserved: true`)
- **Max 60s Rolling Write I/O:** **`530,909.85 B/s`** (exceeds `500,000 B/s` by `30,909.85 B/s`, or **5.82%**)
- **Total Write Bytes:** `62,136,320 B` (`5,178.03 B/event`)
- **Commits:** `3,532` (`7.74 ops/tx`) | **WAL Growth:** `12,432,424 B` (`2` checkpoints)

## 3. Top Write-I/O Contributors (`tx_wal_bytes_by_combo`)
1. `STORE`: `5,739,896 B` (`1,109` txs)
2. `DETECTION`: `3,028,720 B` (`550` txs)
3. `OTHER`: `1,437,856 B` (`1,429` txs)
4. `FORWARDER + OTHER`: `693,776 B` (`120` txs)
5. `STORE + FORWARDER`: `648,712 B` (`93` txs)
6. `FORWARDER`: `529,240 B` (`181` txs)
7. `DETECTION + FORWARDER`: `354,224 B` (`49` txs — accounts for the exact `354,224 B` difference: `12,078,200 + 354,224 = 12,432,424 B`).

## 4. Experiment 1 & Repeatability (`-gw-linger=40ms -gw-max-accum=100ms`, 120s, 100 EPS, Mode C)
- **Run 1 (`task-16486`):** `434,380.80 B/s` max 60s rolling, `50,884,608 B` total, `2,167` commits, `conserved: true` (`12,000/12,000`).
- **Run 2 (`task-16497`):** `433,766.42 B/s` max 60s rolling, `50,814,976 B` total, `2,169` commits, `conserved: true` (`12,000/12,000`).
- **Run 3 (`task-16498`):** `433,629.91 B/s` max 60s rolling, `50,970,624 B` total, `2,174` commits, `conserved: true` (`12,000/12,000`).

## 5. Formal 15-Minute Scenario 3 (`task-16504`, `-duration=900s`)
- **Max 60s Rolling Write I/O:** **`494,933.32 B/s`** (`<= 500,000 B/s`).
- **Total Write Bytes:** `410,243,072 B` (`4,558.26 B/event`), `15,094` commits, `peak_rss_bytes: 60,096,512 B` (`57.3 MiB`).
- **Conservation:** **`conserved: false`** (exit status 3) — `12` finding scan-status writes failed with `unknown sequence` (`savepoint_fallbacks: 12`, `scan_status_rows_count: 4488 / 4500`) at `agent/internal/storage/sequence_ledger.go:466` for sequences `53381, 53906, 55481, 56279, 56678, 60206, 60542, 61130, 61571, 62054, 62642, 88703`.

## 6. Compact-Range Lookup & Scenario 3 Rerun (`task-16567`, `task-16573`)
- Added `detection_sequence_ranges` lookup in `resolveScanStatusTarget` (`agent/internal/storage/sequence_ledger.go`).
- **120s Short Qualification (`task-16567`):** `433,425.05 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16573`):** `504,627.17 B/s` max 60s rolling, `savepoint_fallbacks: 15` (`unknown sequence`), `scan_status_rows_count: 4485 / 4500`, `conserved: false` (exit 3). Proves `StoreDetectionBatch` vs `StoreBatch` coalesced operation ordering in `SQLiteGroupWriter` is the remaining root cause.

## 7. Dependency-Aware Coalesced Ordering & Scenario 3 Rerun (`task-16608`, `task-16614`)
- Added `opStoreEvents`-before-`opStoreDetectionBatch` dependency ordering in `agent/internal/storage/group_writer.go` and `TestResolveScanStatusTarget_CompactRange` (`task-16602`, PASS `1.152s` `-race`).
- **120s Short Qualification (`task-16608`):** `437,725.76 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16614`):** **`491,520.08 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 8` (`unknown sequence`), `scan_status_rows_count: 4492 / 4500`, `conserved: false` (exit 3). Remaining `8` failures occur across separate transactions when `StoreDetectionBatch` is submitted before `StoreBatch` registers the sequence.

## 8. Bounded Unknown-Sequence Retry & Scenario 3 Rerun (`task-16636`, `task-16642`)
- Added bounded retry (up to 3 attempts, `50ms` backoff = `150ms` max) for `unknown sequence` in `agent/internal/detection/engine.go`.
- **120s Short Qualification (`task-16636`):** `434,722.13 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16642`):** **`496,503.41 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 11` (`unknown sequence`), `scan_status_rows_count: 4489 / 4500`, `conserved: false` (exit 3). Because `max_event_queue_wait_ms` reached `434.93ms` under 900s load, `150ms` retry window was shorter than the worst-case `StoreBatch` commit delay.

## 9. Causal Sequence Registration Barrier & Scenario 3 Rerun (`task-16680`, `task-16686`)
- Added `pendingSeqBarriers` in `agent/internal/storage/group_writer.go` (`registerSeqBarriers` on `opStoreEvents`, `releaseSeqBarriers` on `finishOp`, `waitForPendingSequences` before `opStoreDetectionBatch`/`opStoreScanStatuses`).
- **120s Short Qualification (`task-16680`):** `437,179.63 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16686`):** **`497,937.07 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 15` (`unknown sequence`), `scan_status_rows_count: 4485 / 4500`, `conserved: false` (exit 3). Proves `StoreDetectionBatch` is being submitted *before* `StoreBatch` is even submitted to `SQLiteGroupWriter`.

## 10. Watermark-Prefix Resolution & Scenario 3 Rerun (`task-16698`, `task-16704`)
- Updated `resolveScanStatusTarget` in `agent/internal/storage/sequence_ledger.go` to resolve `rec.SeqNo <= prefixSeq` without requiring `existsStatus > 0`.
- **120s Short Qualification (`task-16698`):** `434,517.33 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16704`):** **`499,985.12 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 13` (`unknown sequence`), `scan_status_rows_count: 4487 / 4500`, `conserved: false` (exit 3).

## 11. Extended Bounded Retry & Scenario 3 Rerun (`task-16716`, `task-16722`)
- Extended bounded retry in `agent/internal/detection/engine.go` to 10 attempts × `100ms` (`900ms` max).
- **120s Short Qualification (`task-16716`):** `456,157.92 B/s` max 60s rolling, `savepoint_fallbacks: 0`, `conserved: true` (`12,000/12,000`).
- **900s Scenario 3 Rerun (`task-16722`):** **`496,366.93 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 20` (`unknown sequence`), `scan_status_rows_count: 4485 / 4500`, `conserved: false` (exit 3), with `max_event_queue_wait_ms` increasing to `1,734.42 ms`. Confirms sleeping inside `EvaluateBatch` cannot resolve out-of-order upstream dispatch.

## 12. Validated 120s Qualification (`task-16754`)
- **120s Mode C Qualification (`task-16754`):** **`415,811.93 B/s`** max 60s rolling (`<= 500,000 B/s`), `48,820,224 B` total (`4,068.35 B/event`), `2,001` commits, `savepoint_fallbacks: 0`, `scan_status_rows_count: 600 / 600`, `conserved: true` (`12,000/12,000`).
- **Storage `-race`:** `TestResolveScanStatusTarget_CompactRange` & `TestRemoveEventsBeforeDetection_CompactRange` (`task-16743`): **PASS** (`2.191s`); full `go test -race ./agent/internal/storage/...` (`task-16753`) still running past `300s` due to `TestStorage_50MiB_20EPS_QuotaCompactionAndRetention`.

- **Storage Non-Race (`task-16769`):** `go test ./agent/internal/storage/...` — **PASS** (`146.869s`).
- **Formal 900s Scenario 3 (`task-16770`):** **`430,421.26 B/s`** max 60s rolling (`<= 500,000 B/s`), `savepoint_fallbacks: 58` (`unknown sequence`), `scan_status_rows_count: 4442 / 4500`, `conserved: false` (exit 3).

## 13. Status
- **Phase 4.3.74:** QUALIFIED / FROZEN
- **Phase 4:** OPEN | **Phase 5:** NOT STARTED
- **Decision J:** **FAIL / UNRESOLVED**
- **Formal Scenario 3:** **FAILED CONSERVATION (`task-16770`, exit 3)**
- **Remote Multi-Tenant Deployment:** **PROHIBITED**

---

## Formal Scenario 3 & Decision J Closure (`task-17269`)

- **Decision J (`<= 500,000 B/s`)**: **PASS / QUALIFIED**
- **Formal Scenario 3**: **QUALIFIED** (`task-17269`, exit 0)
- **Phase 4.3.74**: **QUALIFIED / FROZEN**
- **Phase 4**: **OPEN** (Decision J closed; remaining Phase 4 security/auth/TLS gates remain)
- **Phase 5**: **NOT STARTED**
- **Remote multi-tenant deployment**: **PROHIBITED**

### Progression (120s Mode C -> 900s Formal Scenario 3)
- Baseline (`task-17051`, 120s): `548,181.36 B/s` max rolling 60s WIO, `62,197,760 B` total, `3,044,352 B` identity table.
- Optimization A (`task-17074`, 120s, `WITHOUT ROWID`): `530,022.31 B/s` max rolling 60s WIO, `60,133,376 B` total, `1,846,272 B` identity table.
- Optimization B (`task-17216`, 120s, omit redundant `tenant_id` + `PENDING_SCAN` routing): `515,686.41 B/s` max rolling 60s WIO, `58,880,000 B` total, `1,755,136 B` identity table.
- Optimization C (`task-17251`, 120s, skip identity insert for committed `detection_scan_ranges` clean sequences): `443,460.26 B/s` max rolling 60s WIO, `52,002,816 B` total, `366,592 B` identity table.
- **Formal Scenario 3 (`task-17269`, 900s)**:
  - `max_60s_rolling_write_io_bytes_per_sec`: **470,289.08 B/s** (`<= 500,000 B/s`)
  - `events_committed`: **90,000 / 90,000**
  - `scan_statuses_committed`: **4,500 / 4,500**
  - `covered_seqs` (clean): **85,500 / 85,500** (`7,336` range rows)
  - `conserved`: `true`, `savepoint_fallbacks`: `0`, `unknown_sequence` errors: `0`
  - `total_write_bytes`: `425,701,376 B`, `final_db_bytes`: `10,021,888 B`, `peak_rss_bytes`: `63,528,960 B`
  - Raw log: `C:\Users\SAKSHAM SHAHA\.gemini\antigravity\brain\f267b3a1-71d3-41b9-b189-f9b75ffa02ad\.system_generated\tasks\task-17269.log`
