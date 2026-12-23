# Phase 4.3.14 — Initial Scan-Status Write Amplification and Database Architecture Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Phase 4.3.13 Closeout
- `task-14740` (`go test -race -tags yarax -count=1 -run "TestCompactAckedCleanScanStatuses|TestProtectedStatusRetention" ./internal/storage`) completed with exit code 0 (`ok redcyberfox/agent/internal/storage 1.021s`).

---

## 2. Disposable Schema Prototype Benchmark (`10,000` rows, `page_size=1024`, `WAL`, `synchronous=NORMAL`)

| Prototype | Insert Time | ACK Time | Notes |
|---|---:|---:|---|
| `A_Baseline` (4 indexes, ROWID) | 144.8 ms | 57.6 ms | Reference |
| `B_PartialIdx` (`WHERE status_acked = 0`) | 138.4 ms | 56.9 ms | Slightly faster; shrinks `idx_transport` in Mode A |
| `C_WithoutRowid` | 166.3 ms | 83.1 ms | **Rejected** (+14.8% insert, +44.3% ACK) |

- **Conclusion:** `WITHOUT ROWID` is rejected. Partial indexing (`WHERE status_acked = 0`) is safe and slightly faster, but neither schema change alone closes the > 2× Decision J gap (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED**.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
