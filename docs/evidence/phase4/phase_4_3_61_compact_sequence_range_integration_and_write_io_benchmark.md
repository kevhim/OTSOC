# Phase 4.3.61 — Opt-in Compact Sequence-Range Integration & Process Write-I/O Benchmark

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Opt-In Experimental Integration

- Added fail-closed `experimentalCompactSeqRanges atomic.Bool` to `SQLiteGroupWriter` (`agent/internal/storage/group_writer.go`), `SetExperimentalCompactSeqRanges(bool)` on `SQLiteStorage` (`agent/internal/storage/scan_ranges.go`), and `-experimental-compact-seq-ranges` (default `false`) in `agent/cmd/qualify_prod/main.go` and `agent/internal/qualification/prod_bench.go`.
- When enabled, `execStoreEventInTx` skips per-event `detection_sequence_states` row inserts for `PENDING_SCAN` events.

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`, `ExperimentalCompactSeqRanges = false`).
