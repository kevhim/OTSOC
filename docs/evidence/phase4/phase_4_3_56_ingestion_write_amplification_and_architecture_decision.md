# Phase 4.3.56 — Ingestion Write-Amplification Decomposition & Architecture Decision

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED** (Formal Scenario 3 **NOT RUN**)

---

## 1. Quantitative Baseline & Candidate 3 Reconciliation (`100 EPS × 120s`, `--cpus=2 --memory=2g`)

| Configuration | Mode | Commits | `conserved` | Total Write (MB) | Max 60s Rolling WIO (B/s) | Gap vs `500,000 B/s` |
|---|---|---:|---|---:|---:|---:|
| `A_store_only` (4.3.39) | Store-only | 1,777 | `true` | 136.17 | 1,280,887.52 | +780,887.52 B/s (+60.97%) |
| Baseline (`15ms/50ms`, 4.3.54) | Mode C | — | `true` | 174.94 | 1,596,142.95 | +1,096,142.95 B/s (+68.67%) |
| Candidate 3 (`40ms/100ms`, 4.3.55) | Mode C | 1,374 | `true` | 158.67 | 1,482,752.02 | +982,752.02 B/s (+66.28%) |
| Baseline (`15ms/50ms`, 4.3.54) | Mode A | — | `true` | 187.83 | 1,689,873.08 | +1,189,873.08 B/s (+70.41%) |
| Candidate 3 (`40ms/100ms`, 4.3.55) | Mode A | 1,356 | `true` | 170.04 | 1,567,880.49 | +1,067,880.49 B/s (+68.11%) |

---

## 2. Architecture Decision Matrix

1. **Why Candidate 3 achieved only ~7.1–7.2%:** Increasing `SQLiteGroupWriter` linger (`40ms/100ms`) reduced commits by ~24%, but every event still incurs per-row `events` + 4-index maintenance, `detection_sequence_states` + 2-index maintenance, and `events` deletion. Transaction coalescing alone has exhausted its plausible headroom.
2. **Decision:** No speculative schema or durability-weakening change is implemented. Closing the remaining **66.28%–68.11%** gap requires an owner-authorized durable ingestion/sequence-state schema redesign (e.g., compacting `events` / `detection_sequence_states` B-tree churn).
3. **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
