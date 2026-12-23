# Phase 4.3.24 — Complete Candidate B Application Integration, Local Receiver Execution and Experimental Scenario 3 Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Call-Site Audit of `ExperimentalV2Ranges`

- **Flag declaration & parsing:** `agent/cmd/qualify_prod/main.go` (`-experimental-v2-ranges`, default `false`) -> `ProdRateBenchConfig.ExperimentalV2Ranges` (`agent/internal/qualification/prod_bench.go`).
- **Missing integration points (not yet wired into live `qualify_prod` execution):**
  1. `SQLiteStorage.InitExperimentalScanRanges` / `StoreScanRange` / `AckScanRangeInterval` in `agent/internal/storage/`
  2. `Forwarder.processPendingScanRanges` in `agent/internal/forwarder/forwarder.go`
  3. `mockReceiver.handleV2ScanStatusRanges` (`/v2/scan-status-ranges`) in `agent/internal/qualification/`
- **Gate status:** Because these three integration points are not yet wired into `qualify_prod`, `qualify_prod -experimental-v2-ranges=true` does **not** yet execute Candidate B + v2 end-to-end, and no Scenario 3 pass is claimed.

---

## 2. Verified Baseline & Isolated Tests
- Isolated Go v2 + Candidate B tests (`TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery`, `TestCandidateB_*`) pass (`1.091s`, `-race -tags yarax`).
- `./internal/forwarder` (`16.131s`) and `./internal/ingestion` (`1.739s`) pass (`-race -tags yarax`).
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C on baseline v1).
