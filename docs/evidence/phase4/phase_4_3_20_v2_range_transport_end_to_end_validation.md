# Phase 4.3.20 — End-to-End v2 Range Transport, Durable Acknowledgement and Compact Storage Validation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. End-to-End v2 Range Transport & Durable Receiver Validation

- Implemented isolated Go end-to-end test `TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery` (`agent/internal/storage/v2_e2e_lifecycle_test.go`) with:
  - Durable SQLite sender (`detection_scan_ranges`)
  - Durable SQLite HTTP receiver (`received_scan_ranges` on `/v2/scan-status-ranges`)
  - Partial ACK (`[1..100]` -> `accepted=[1..60]`, `pending=[61..100]`), sender range split, sender DB close/reopen restart, resume of `[61..100]`, and idempotent duplicate retry (`2` durable range rows at receiver, zero duplicates).
- **Result (`otsoc-linux-yarax:v1.20.0`, `-race -tags yarax`):** **`ok redcyberfox/agent/internal/storage 1.091s`**.

---

## 2. Architecture Decision & Remaining Work

- **Decision:** **v2 + Candidate B** is validated in isolated end-to-end Go tests (partial ACK, restart recovery, idempotency) and **-83.2%** scan-status WAL reduction in prototype benchmarks; **awaiting explicit owner authorization** to integrate `/v2/scan-status-ranges` into the production server/client behind an opt-in flag and run full 15-minute Scenario 3 qualification.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- `gofmt -l pkg agent server` & `git diff --check`: clean.
