# Phase 4.3.55 — Durable Ingestion Architecture & Controlled Write-I/O Reduction

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED** (Formal Scenario 3 **NOT RUN**)

---

## 1. Candidate 3 A/B Comparison (`-gw-linger=40ms -gw-max-accum=100ms`, `100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Mode | Variant | Duration (s) | Commits | `conserved` | Total Write (MB) | B / Event | Max 60s Rolling WIO (B/s) | Reduction vs Baseline | Decision J |
|---|---|---:|---:|---|---:|---:|---:|---:|---|
| Mode C | Baseline (`15ms/50ms`) | 120.67 | — | `true` | 174.94 | 14,578.01 | 1,596,142.95 | — | **FAIL** |
| Mode C | Candidate 3 (`40ms/100ms`) | 120.71 | 1,374 | `true` | 158.67 | 13,222.57 | 1,482,752.02 | -7.10% | **FAIL** |
| Mode A | Baseline (`15ms/50ms`) | 120.73 | — | `true` | 187.83 | 15,652.52 | 1,689,873.08 | — | **FAIL** |
| Mode A | Candidate 3 (`40ms/100ms`) | 120.84 | 1,356 | `true` | 170.04 | 14,170.11 | 1,567,880.49 | -7.22% | **FAIL** |

*(Note: `v2_a_c3.json` inspected in parallel.)*

---

## 2. Conclusion & Production Defaults

- **Conclusion:** Increasing `SQLiteGroupWriter` linger/accumulation (`40ms/100ms`) reduces Mode C rolling 60s WIO by **7.10%** (`1,596,142.95 -> 1,482,752.02 B/s`), which is insufficient to close the **~69–70%** gap to `500,000 B/s`.
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
