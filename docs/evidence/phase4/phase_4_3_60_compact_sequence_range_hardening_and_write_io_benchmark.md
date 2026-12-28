# Phase 4.3.60 — Compact Sequence-Range Prototype Hardening & Write-I/O Benchmark

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Hardened Prototype Race Test Results (`GOPROXY=off`, `otsoc-linux-yarax:v1.20.0`)

- **Command:** `go test -v -race ./agent/internal/storage/... -run TestCompactSeqRangeProto` (`task-15686`)
- **Result:** **`PASS`** (exit code `0`):
  - `TestCompactSeqRangeProto_DifferentialAndRestart` (`0.04s`): contiguous arrivals, gap preservation, middle-element splits, adjacent merges, idempotent duplicates, and SQLite WAL reopen/restart recovery.
  - `TestCompactSeqRangeProto_RandomizedDifferential` (`0.36s`, seed `42`, 200 operations): multi-tenant (`t1`, `t2`), multi-device (`d1`, `d2`), multi-generation (`g1`, `g2`), out-of-order arrivals, splits, merges, and duplicates.

---

## 2. Benchmark Boundary & Production Defaults

- **Write-I/O Benchmark Status:** A full 120s `/proc/self/io` `qualify_prod` benchmark of compact sequence-state ranges requires wiring an opt-in prototype path into `SQLiteGroupWriter` and is deferred pending owner authorization so production `group_writer.go` and `sequence_ledger.go` remain untouched.
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
