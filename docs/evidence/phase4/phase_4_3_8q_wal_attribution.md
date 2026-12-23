# Phase 4.3.8Q — Transaction-Level WAL Attribution & Scenario 3 Write-I/O Remediation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. E vs F Scan-Status Transaction Difference
- **Experiment E (`-finding-every=20`):** 5% of events produce a positive finding, so the detection engine calls `StoreDetectionBatch` (`opStoreDetectionBatch`, classified as `DETECTION`: `90 + 10 = 100` txs) for those batches and `StoreScanStatuses` (`opStoreScanStatuses`, classified as `SCAN_STATUS`: `89 + 13 = 102` txs) for the remaining clean batches.
- **Experiment F (`-finding-every=0`):** 0% findings, so every batch uses `StoreScanStatuses` (`189 + 19 = 208` txs).

---

## 2. Transaction-Level WAL Attribution (`TxWALBytesByCombo`, `otsoc-linux-yarax:v1.20.0`, `100 EPS × 20s`)

Added `TxWALBytesByCombo map[string]uint64` (`tx_wal_bytes_by_combo`) to `WriteOpAttribution` in `agent/internal/storage/batch_types.go` and `recordWALAndDBDelta(combo)` in `agent/internal/storage/group_writer.go`. `Sum(TxWALBytesByCombo) == WALBytesGrownTotal` to the exact byte.

### Experiment E (`q_e`): `WALBytesGrownTotal = 12,413,560` (`Sum = 12,413,560`)
| Combo | TxCount | WAL Bytes | WAL MB | % |
|---|---:|---:|---:|---:|
| `DETECTION` | 90 | 3,851,400 | 3.85 | 31.0% |
| `STORE` | 181 | 3,535,952 | 3.54 | 28.5% |
| `SCAN_STATUS` | 89 | 2,617,904 | 2.62 | 21.1% |
| `SCAN_STATUS + FORWARDER` | 13 | 939,008 | 0.94 | 7.6% |
| `FORWARDER` | 24 | 647,664 | 0.65 | 5.2% |
| `STORE + FORWARDER` | 21 | 627,752 | 0.63 | 5.1% |
| `DETECTION + FORWARDER` | 10 | 193,880 | 0.19 | 1.6% |

### Experiment F (`q_f`): `WALBytesGrownTotal = 12,429,280` (`Sum = 12,429,280`)
| Combo | TxCount | WAL Bytes | WAL MB | % |
|---|---:|---:|---:|---:|
| `SCAN_STATUS` | 189 | 6,098,312 | 6.10 | 49.1% |
| `STORE` | 190 | 3,546,432 | 3.55 | 28.5% |
| `SCAN_STATUS + FORWARDER` | 19 | 1,111,928 | 1.11 | 8.9% |
| `STORE + FORWARDER` | 18 | 1,083,632 | 1.08 | 8.7% |
| `FORWARDER` | 22 | 588,976 | 0.59 | 4.7% |

---

## 3. Verification & Remaining Gaps
- Linux `-race -tags yarax` (`otsoc-linux-yarax:v1.20.0`): `ok redcyberfox/agent/internal/storage 1.746s` (`TestGroupWriter_WriteOpAttributionAndTableFootprint`, `TestGroupWriter_Basic`).
- `gofmt -l pkg agent server` and `git diff --check`: clean.
- **Scenario 3 Decision J:** Remains **UNRESOLVED / FAIL** (`<= 500,000 B/s` ceiling not met; full 15-minute Scenario 3 optimization/qualification remains open).
