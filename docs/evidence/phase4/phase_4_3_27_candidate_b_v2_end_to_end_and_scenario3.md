# Phase 4.3.27 — Complete Candidate B Production Call Chain, Prove V2 Transport, and Run Scenario 3

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. End-to-End Call Chain Completed (Opt-In, Disabled by Default)

1. **Detection completion (`agent/internal/detection/engine.go`):** `SetExperimentalV2Ranges` + `EvaluateBatch` calls `StoreScanRange` for clean batches when `ExperimentalV2Ranges` is `true`.
2. **Storage (`agent/internal/storage/scan_ranges.go`):** `InitExperimentalScanRanges`, `StoreScanRange`, `GetPendingScanRanges`, `AckScanRangeInterval`.
3. **Forwarder (`agent/internal/forwarder/forwarder.go`):** `SetExperimentalV2Ranges` + `processPendingScanRanges` sends `POST /v2/scan-status-ranges` and persists ACKs via `AckScanRangeInterval`.
4. **Local Receiver (`agent/internal/qualification/receiver_modes.go`):** `handleV2ScanStatusRanges` handles `/v2/scan-status-ranges` (`200 OK` in Mode A, `404 Not Found` in Mode C).
5. **Smoke-test execution (`otsoc-linux-yarax:v1.20.0`, `100 EPS × 5s`):** Both Mode A (`mode_a_http200`) and Mode C (`mode_c_http404`) exited with code 0.

---

## 2. Verification & Remaining Work

- `gofmt -l pkg agent server` & `git diff --check`: clean.
- **Decision J (`<= 500,000 B/s`):** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C on baseline v1; full 15-minute Scenario 3 of v2 without dual-writing `detection_scan_status` + external receiver deployment remains open).
- **Physical Hardware:** Docker Desktop/WSL2 does not qualify physical eMMC 5.1 / SATA DOM hardware.
