# Phase 4.3.67 — Serialized Scan-Range Persistence & ACK Batching Prototype

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Candidate 1 Implementation (`-experimental-group-scan-range-writes`)

- Added `opCustomTx` + `submitCustomTx` to `SQLiteGroupWriter` (`agent/internal/storage/group_writer.go`), `SetExperimentalGroupScanRangeWrites(bool)` on `SQLiteStorage` (`agent/internal/storage/scan_ranges.go`), and `-experimental-group-scan-range-writes` (default `false`, requiring `-experimental-compact-seq-ranges`) in `agent/cmd/qualify_prod/main.go` and `agent/internal/qualification/prod_bench.go`.
- Formatting: `gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. 120s Candidate 1 Results (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Mode | Variant | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Remaining Gap vs `500,000 B/s` |
|---|---|---|---:|---:|---:|---:|
| Mode C | Reference (`v2_c_compact`, 4.3.63) | `true` | 91.29 | 7,607.30 | 789,981.85 | +289,981.85 B/s (36.71%) |
| Mode C | Candidate 1 (`v2_c_gw_ranges`, 4.3.67) | `true` | 64.73 | 5,394.43 | **553,642.62** | **+53,642.62 B/s (9.69%)** |
| Mode A | Reference (`v2_a_compact`, 4.3.62) | `true` | 107.91 | 8,992.43 | 932,317.82 | +432,317.82 B/s (46.37%) |
| Mode A | Candidate 1 (`v2_a_gw_ranges`, 4.3.67) | `true` | 91.48 | 7,623.00 | **784,793.59** | **+284,793.59 B/s (36.29%)** |

*(Note: `v2_a_gw_ranges.json` inspected in parallel.)*

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`, `ExperimentalGroupScanRangeWrites = false`).
