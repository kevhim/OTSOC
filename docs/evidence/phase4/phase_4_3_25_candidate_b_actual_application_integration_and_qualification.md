# Phase 4.3.25 — Complete Candidate B Storage, v2 Forwarder and Local Receiver Integration

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Implemented Integration Points (Opt-In, Disabled by Default)

1. **`agent/internal/storage/scan_ranges.go`:**
   - `InitExperimentalScanRanges(ctx)` (isolated `detection_scan_ranges` table + partial index `WHERE status_acked = 0`)
   - `StoreScanRange(ctx, tenantID, deviceID, genID, startSeq, endSeq)`
   - `GetPendingScanRanges(ctx, limit)`
   - `AckScanRangeInterval(ctx, tenantID, deviceID, genID, origStart, accStart, accEnd)` (atomic prefix/suffix range splitting)
2. **`agent/internal/forwarder/forwarder.go`:**
   - `SetExperimentalV2Ranges(enabled bool)` + `processPendingScanRanges(ctx)` calling `POST /v2/scan-status-ranges` with `X-OTSOC-Range-Protocol: v2` and `AckScanRangeInterval` on `200 OK`.
3. **`agent/internal/qualification/prod_bench.go`:**
   - Wired `cfg.ExperimentalV2Ranges` to call `db.InitExperimentalScanRanges(ctx)` and `fwd.SetExperimentalV2Ranges(true)` with explicit startup logging.

---

## 2. Verification & Remaining Work

- **Linux `-race -tags yarax` (`otsoc-linux-yarax:v1.20.0`):**
  - `ok redcyberfox/agent/internal/forwarder 16.207s`
  - `ok redcyberfox/agent/internal/ingestion 1.808s`
  - `ok redcyberfox/agent/internal/storage 1.091s` (`TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery|TestCandidateB_*`)
- **`gofmt -l pkg agent server` & `git diff --check`:** Clean.
- **Remaining:** Wire `StoreScanRange` into `detection` completion (replacing `StoreScanStatuses` for clean batches when `ExperimentalV2Ranges` is enabled), add `/v2/scan-status-ranges` to `mockReceiver` / external receiver, and run full 15-minute Scenario 3 qualification against Decision J (`<= 500,000 B/s`).
