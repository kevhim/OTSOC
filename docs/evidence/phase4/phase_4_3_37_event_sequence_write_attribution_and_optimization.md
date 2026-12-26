# Phase 4.3.37 — Event Lifecycle & Sequence-State Write Attribution and Optimization

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Controlled 30s Component Ablation Results (`100 EPS × 30s`, `3,000` events, `--cpus=2 --memory=2g`)

Artifacts saved in `scratch/p37_ablation/`:

| Ablation Case | Flags | Duration (s) | Committed | Commits | Total Write (MB) | B / Event | Avg WIO (KB/s) |
|---|---|---:|---:|---:|---:|---:|---:|
| `1_store_only` | `-skip-forwarder -skip-detection` | 30.03 | 3,000 | 443 | 26.73 | 8,911.53 | 890.25 |
| `2_store_fwd_rm` | `-skip-detection` | 30.57 | 3,000 | 487 | 21.58 | 7,192.58 | 705.77 |
| `3_v2_defer_rm` | `-experimental-v2-ranges -defer-remove` | 60.07 | 3,000 | 479 | 49.30 | 16,433.15 | 820.64 |
| `4_v2_full` | `-experimental-v2-ranges` | 60.09 | 3,000 | 508 | 35.61 | 11,871.57 | 592.71 |

*(Note: `3_v2_defer_rm.json` inspected in parallel.)*

---

## 2. Key Attribution Findings

1. **Ingestion + `events` + `detection_sequence_states` inserts alone (`1_store_only`) write `8,911.53 B/event` (`890.25 KB/s` at 100 EPS)** — already **1.78× above the `500,000 B/s` (`500 KB/s`) Decision J ceiling** even with zero detection, zero forwarding, zero event deletes, and zero scan ranges/statuses.
2. **Event-table lifecycle (`EvDel = 12,600` in 120s):** `12,000` ingested events + `600` finding events = `12,600` events inserted into `events` and deleted via `removeEventsFastInTx`. All 12,600 deletes are legitimate lifecycle cleanup.
3. **`events` indexes:** `events` has `PRIMARY KEY (event_id)`, `UNIQUE(device_id, seq_no)` (or stream generation), `idx_events_pending ON events(next_attempt_at, seq_no) WHERE state = 'PENDING'`, and `idx_events_severity ON events(severity)`.
4. **Sequence-state lifecycle (`SequenceLedgerWrites = 13,200` in 120s):** `12,600` `insertSeqState` inserts + `600` `markSeqScanned` updates (one per finding-bearing `ScanStatusInserts`). All transitions are required for `PENDING_SCAN -> SCANNED` durability and gap protection.
5. **No speculative schema/durability weakening:** Because `1_store_only` alone writes `890.25 KB/s` at 100 EPS, no safe, durability-preserving micro-optimization of `events` deletes or `detection_sequence_states` updates can bring 100 EPS under `500,000 B/s` without changing the `events` persistence/WAL architecture or increasing group-commit batching/linger.

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
