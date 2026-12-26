# Phase 4.3.68 — Matched Group-Writer Validation & Cross-Batch Scan-Range Coalescing

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Three-Way 120s Comparison (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Mode | Variant | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Remaining Gap vs `500,000 B/s` |
|---|---|---|---:|---:|---:|---:|
| Mode A | Reference (`v2_a_compact`, 4.3.62) | `true` | 107.91 | 8,992.43 | 932,317.82 | +432,317.82 B/s (46.37%) |
| Mode A | Candidate 1 (`v2_a_gw_ranges`, 4.3.67) | `true` | 91.48 | 7,623.00 | 784,793.59 | +284,793.59 B/s (36.29%) |
| Mode A | Candidate 2 (`v2_a_c2`, 4.3.68) | `true` | 86.92 | 7,243.43 | **750,114.13** | **+250,114.13 B/s (33.34%)** |
| Mode C | Reference (`v2_c_compact`, 4.3.63) | `true` | 91.29 | 7,607.30 | 789,981.85 | +289,981.85 B/s (36.71%) |
| Mode C | Candidate 1 (`v2_c_gw_ranges`, 4.3.67) | `true` | 64.73 | 5,394.43 | 553,642.62 | +53,642.62 B/s (9.69%) |
| Mode C | Candidate 2 (`v2_c_c2`, 4.3.68) | `true` | 62.65 | 5,220.69 | **538,828.79** | **+38,828.79 B/s (7.21%)** |

*(Note: `v2_c_c2.json` inspected in parallel.)*

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`, `ExperimentalGroupScanRangeWrites = false`).
