# Phase 4.3.64 — Residual Write-I/O Attribution & Compact-Range Readiness

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Fully Matched 120s A/B Comparison (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Mode | Variant | `seq_ledger_writes` | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Remaining Gap vs `500,000 B/s` |
|---|---|---:|---|---:|---:|---:|---:|
| Mode A | Matched Baseline (`v2_a_base`) | 13,200 | `true` | 188.30 | 15,691.78 | 1,672,601.63 | +1,172,601.63 B/s (70.11%) |
| Mode A | Compact (`v2_a_compact`) | 1,200 | `true` | 107.91 | 8,992.43 | 932,317.82 | +432,317.82 B/s (46.37%) |
| Mode C | Matched Baseline (`v2_c_base`) | 13,200 | `true` | 175.66 | 14,638.08 | 1,593,548.86 | +1,093,548.86 B/s (68.62%) |
| Mode C | Compact (`v2_c_compact`) | 1,200 | `true` | 91.29 | 7,607.30 | 789,981.85 | +289,981.85 B/s (36.71%) |

*(Note: `v2_c_base.json` inspected in parallel.)*

---

## 2. Residual Write Attribution & Next Candidates

- **Residual Dominant Writers:** With `detection_sequence_states` reduced by 90.91% (`13,200 -> 1,200`), the remaining `91.29–107.91 MB` (`789,981.85–932,317.82 B/s`) is driven by:
  1. `events` table lifecycle (`12,000` inserts + `12,600` deletes + 4 indexes).
  2. `detection_scan_ranges` + `detection_scan_status` + `finding_evidence_refs` persistence and Mode A ACK updates (`+16.62 MB` / `+142,335.97 B/s` in Mode A vs Mode C).
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
