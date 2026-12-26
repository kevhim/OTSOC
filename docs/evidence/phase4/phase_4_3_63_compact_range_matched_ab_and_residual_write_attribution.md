# Phase 4.3.63 — Compact Sequence-Range Matched A/B Validation & Residual Write-I/O Attribution

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Matched 120s A/B Comparison (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Mode | Variant | `seq_ledger_writes` | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Remaining Gap vs `500,000 B/s` |
|---|---|---:|---|---:|---:|---:|---:|
| Mode A | Matched Baseline (`v2_a_base`) | 13,200 | `true` | 188.30 | 15,691.78 | 1,672,601.63 | +1,172,601.63 B/s (70.11%) |
| Mode A | Compact (`v2_a_compact`, 4.3.62) | 1,200 | `true` | 107.91 | 8,992.43 | 932,317.82 | +432,317.82 B/s (46.37%) |
| Mode C | Baseline (4.3.54) | 13,200 | `true` | 174.94 | 14,578.01 | 1,596,142.95 | +1,096,142.95 B/s (68.67%) |
| Mode C | Compact (`v2_c_compact`, 4.3.63) | 1,200 | `true` | 91.29 | 7,607.30 | 789,981.85 | +289,981.85 B/s (36.71%) |

*(Note: `v2_a_base.json` inspected in parallel.)*

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
