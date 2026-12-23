# Phase 4.3.8N — Transaction Diagnostics Repair & Matched-State Measurement Integrity

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Root Cause of Zero Transaction Counters

`SQLiteGroupWriter` has two commit paths:
1. `tryFastGroupCommit` (`agent/internal/storage/group_writer.go:2786`) called `recordCommittedBatchAttribution(batch, results)`, which incremented `StoreBatchTxCount`, `StoreDetectionTxCount`, `RemoveEventsTxCount`, and `CommitForwarderTxCount`.
2. `executeBatch` (`agent/internal/storage/group_writer.go:2023-2325`) accumulated `w.pendingTxAttr` and called `addWriteAttribution(&w.attr, w.pendingTxAttr)` at `line 2325`, **without** setting any of the four `*_tx_count` fields or `WriteOpsCommitted`.

Because `qualify_prod` executed through `executeBatch`, all four `*_tx_count` counters remained `0` despite nonzero `CommitCount` and `EventInserts`.

**Fix:** Both `executeBatch` (`line 2323+`) and `recordCommittedBatchAttribution` (`line 1399+`) now track `hasStoreBatch`, `hasDetection`, `hasRemove`, `hasForwarder` booleans per committed transaction (incrementing each applicable category **at most once per physical commit**) and `WriteOpsCommitted` per succeeded op. Added `WriteOpsSubmitted`, `WriteOpsCommitted`, `RolledBackOps`, `SavepointIsolatedOps`, and `UncertainCommits` to `WriteOpAttribution` in `agent/internal/storage/batch_types.go`.

---

## 2. Repaired Experiment B & Experiment C Boundaries (`agent/internal/qualification/prod_bench.go`)

- **Experiment B (`deferRemovalStorage`):** Previously, `RemoveEventsBatch` returned `nil` without hiding removed IDs from `GetPendingEvents`, causing `Forwarder` to re-poll and re-forward the same events in a tight loop (`1,197` commits). `deferRemovalStorage` now tracks `deferredIDs` in memory and filters them in `GetPendingEvents`, reducing Experiment B to **286 commits** (matching Store-only's **284**).
- **Experiment C (`PrepopulateRemoveOnly`):** Subtracted `preDiag.Attribution` from `postDiag.Attribution` via `subWriteAttribution`, excluding prepopulation `EventInserts` (`0`) and `SequenceLedgerWrites` (`0`) from the measured removal-only interval (`40` commits, `40` `RemoveEventsTxCount`, `2000` `EventDeletes`).

---

## 3. Repaired A–F Matrix (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 20s`)

| Exp | Description | Commits | StoreTx | DetTx | RemTx | FwdTx | OpsComm | EvIns | EvDel | SeqWr |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **A** (`n_a`) | Store-only | 284 | 284 | 0 | 0 | 0 | 284 | 2000 | 0 | 2000 |
| **B** (`n_b`) | Store + Forward, removal deferred | 286 | 286 | 0 | 0 | 0 | 286 | 2000 | 0 | 2000 |
| **C** (`n_c`) | Prepopulated Remove-only | 40 | 0 | 0 | 40 | 0 | 40 | 0 | 2000 | 0 |
| **D** (`n_d`) | Store + Forward + Remove | 332 | 289 | 0 | 0 | 57 | 346 | 2000 | 2000 | 2000 |
| **E** (`n_e`) | Full detection w/ 5% findings | 437 | 204 | 100 | 0 | 70 | 478 | 2000 | 2100 | 4100 |
| **F** (`n_f`) | Full detection w/o findings | 439 | 210 | 0 | 0 | 57 | 477 | 2000 | 2000 | 4000 |

- In **D**, `StoreTx (289) + FwdTx (57) = 346` ops in `332` physical commits (`14` shared transactions), confirming shared transactions are not double-counted as physical commits.
- **Scenario 3 Decision J:** Remains **UNRESOLVED / FAIL** (`<= 500,000 B/s` ceiling not met).
