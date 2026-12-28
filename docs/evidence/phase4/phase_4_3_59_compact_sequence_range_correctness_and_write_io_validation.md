# Phase 4.3.59 — Compact Sequence-Range Prototype: Correctness Proof & Write-I/O Validation

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN**  
**Phase 5 Status:** **NOT STARTED**  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**  
**Formal Scenario 3:** **NOT RUN**

---

## 1. Reconciliation of `12,600+` Estimate

- In a `12,000`-event 120s run with 5% findings (`600` findings), `SequenceLedgerWrites = 13,200`: `12,600` `insertSeqState` inserts (`12,000` ingested + `600` finding events) + `600` `markSeqScanned` updates (`600` finding-bearing `ScanStatusInserts`).
- Each `detection_sequence_states` row maintains 2 indexes (`PRIMARY KEY (device_id, stream_generation_id, seq_no)` and `idx_detection_sequence_states_event(source_event_id)`). These are logical SQL operations, not physical disk writes.

---

## 2. Isolated Prototype Differential & Restart Test (`agent/internal/storage/sequence_range_proto_test.go`)

- **Command:** `go test -v -race ./agent/internal/storage/... -run TestCompactSeqRangeProto` (`GOPROXY=off`, `otsoc-linux-yarax:v1.20.0`)
- **Result:** **`PASS`** (`TestCompactSeqRangeProto_DifferentialAndRestart`, `0.03s`, exit code `0`).
- **Verified invariants:** Contiguous arrivals, gap preservation (`seq 4`), middle-element split (`[1..3] -> [1] PENDING_SCAN, [2] SCANNED, [3] PENDING_SCAN`), adjacent same-disposition merges (`[1..3] SCANNED`), idempotent duplicate updates, and SQLite WAL reopen/restart durability.

---

## 3. Production Defaults

All production defaults and production schemas remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
