# Phase 4.3.8O — Complete Transaction Classification & Detection Write Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Complete Physical Transaction Classification

Added `ScanStatusTxCount` (`opStoreScanStatuses`) and `OtherTxCount` (`default`) to `WriteOpAttribution` in `agent/internal/storage/batch_types.go`, `agent/internal/storage/group_writer.go` (`addWriteAttribution`, `recordCommittedBatchAttribution`, `executeBatch`), and `agent/internal/qualification/prod_bench.go` (`subWriteAttribution`).

Every committed physical transaction now belongs to at least one of `{StoreBatchTxCount, StoreDetectionTxCount, RemoveEventsTxCount, CommitForwarderTxCount, ScanStatusTxCount, OtherTxCount}`, with each category incremented at most once per physical commit.

---

## 2. Full-Detection Attribution (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 20s`)

| Exp | Description | Commits | StoreTx | DetTx | RemTx | FwdTx | SSTx | OtherTx | OpsComm | EvIns |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **E** (`o_e`) | Full detection w/ 5% findings | 430 | 204 | 100 | 0 | 69 | 104 | 0 | 477 | 2000 |
| **F** (`o_f`) | Full detection w/o findings | 449 | 214 | 0 | 0 | 58 | 214 | 0 | 486 | 2000 |

- In **E**, `204 + 100 + 69 + 104 = 477 == OpsComm` across `430` physical commits (`47` shared transactions).
- In **F**, `214 + 58 + 214 = 486 == OpsComm` across `449` physical commits (`37` shared transactions).
- **Scenario 3 Decision J:** Remains **UNRESOLVED / FAIL** (`<= 500,000 B/s` ceiling not met; full 15-minute Scenario 3 optimization/qualification remains open).

---

## 3. Verification
- Linux `-race -tags yarax` (`otsoc-linux-yarax:v1.20.0`): `ok redcyberfox/agent/internal/storage 1.706s` (`TestGroupWriter_WriteOpAttributionAndTableFootprint`, `TestGroupWriter_Basic`).
- `gofmt -l pkg agent server` and `git diff --check`: clean.
