# Phase 4.3.62 — Compact Sequence-Range Integration Fidelity Audit & Matched A/B Benchmark

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Integration-Fidelity Audit & Fix

- **Defect Found in Phase 4.3.61:** `db.SetExperimentalCompactSeqRanges(true)` was never called in `agent/internal/qualification/prod_bench.go`, so `v2_a_compact` in `scratch/p61_ab/` still executed `13,200` `sequence_ledger_writes`.
- **Fix Applied:** Wired `if cfg.ExperimentalCompactSeqRanges { db.SetExperimentalCompactSeqRanges(true) }` in `prod_bench.go:372-375`.
- **Formatting:** `gofmt -l pkg agent server; git diff --check` exited with code 0.

---

## 2. 120s Mode A Benchmark (`v2_a_compact`, `100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

| Metric | Phase 4.3.54 Baseline | Phase 4.3.62 Compact | Change |
|---|---:|---:|---:|
| `sequence_ledger_writes` | 13,200 | 1,200 | -90.91% |
| `total_write_bytes` | 187.83 MB | 107.91 MB | -42.55% |
| `write_bytes_per_event` | 15,652.52 B | 8,992.43 B | -42.55% |
| `max_60s_rolling_write_io_bytes_per_sec` | 1,689,873.08 B/s | 932,317.82 B/s | **-44.83%** |
| `conserved` | `true` | `true` | — |
| Remaining Gap vs `500,000 B/s` | +1,189,873.08 B/s | +432,317.82 B/s | 46.37% needed |

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
