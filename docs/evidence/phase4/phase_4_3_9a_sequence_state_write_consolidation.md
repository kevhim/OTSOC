# Phase 4.3.9A — Sequence-State Write Consolidation Feasibility

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Transaction & Durability-Boundary Analysis

- **`opStoreEvents` (`STORE`):** Commits the ingested event and inserts `detection_sequence_states` (`pending_scan`) **before** detection runs (`3,231` txs in Mode A).
- **`opStoreScanStatuses` (`SCAN_STATUS`):** Commits the scan result and updates `detection_sequence_states` (`scanned`) **after** detection completes (`3,174` txs in Mode A).
- **Feasibility Verdict (Possibility C):** The two writes occur in **separate physical transactions** at **different durability boundaries**. Consolidating them into a single write would lose the intermediate `pending_scan` durable state if a crash occurred between ingestion and detection, breaking crash recovery and gap detection. Therefore, consolidation is **NOT safe** and was **not** implemented.

---

## 2. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
