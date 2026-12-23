# Phase 4.3.8P — Physical Transaction Identity, Category Reconciliation & WAL Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Exact Category-Combination Histogram (`TxCombinationCounts`)

Added `TxCombinationCounts map[string]uint64` (`tx_combination_counts`) to `WriteOpAttribution` in `agent/internal/storage/batch_types.go` and `txCombinationLabel` in `agent/internal/storage/group_writer.go`. Every committed physical transaction increments **exactly one** combination bucket, guaranteeing `sum(TxCombinationCounts) == CommitCount`.

### Experiment E (`p_e`, Full detection w/ 5% findings, `100 EPS × 20s`, `otsoc-linux-yarax:v1.20.0`)
- **`CommitCount` = `438`**, **`Sum(TxCombinationCounts)` = `438`**
  - `STORE`: `180`
  - `SCAN_STATUS`: `98`
  - `DETECTION`: `91`
  - `FORWARDER`: `28`
  - `STORE + FORWARDER`: `25`
  - `DETECTION + FORWARDER`: `9`
  - `SCAN_STATUS + FORWARDER`: `7`

### Experiment F (`p_f`, Full detection w/o findings, `100 EPS × 20s`, `otsoc-linux-yarax:v1.20.0`)
- **`CommitCount` = `437`**, **`Sum(TxCombinationCounts)` = `437`**
  - `SCAN_STATUS`: `195`
  - `STORE`: `184`
  - `STORE + FORWARDER`: `26`
  - `FORWARDER`: `17`
  - `SCAN_STATUS + FORWARDER`: `15`

---

## 2. Verification & Remaining Gaps
- Linux `-race -tags yarax` (`otsoc-linux-yarax:v1.20.0`): `ok redcyberfox/agent/internal/storage 1.820s` (`TestGroupWriter_WriteOpAttributionAndTableFootprint`, `TestGroupWriter_Basic`).
- `gofmt -l pkg agent server` and `git diff --check`: clean.
- **Scenario 3 Decision J:** Remains **UNRESOLVED / FAIL** (`<= 500,000 B/s` ceiling not met; full 15-minute Scenario 3 optimization/qualification remains open).
