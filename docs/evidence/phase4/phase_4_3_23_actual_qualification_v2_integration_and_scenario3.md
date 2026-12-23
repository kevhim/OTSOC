# Phase 4.3.23 — Actual Go Qualification Integration with Candidate B, Local v2 Receiver and Full Scenario 3 A/B Validation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Application Integration & Verification

- Added opt-in `-experimental-v2-ranges` (`ExperimentalV2Ranges bool`, default `false`) to `agent/cmd/qualify_prod/main.go` and `agent/internal/qualification/prod_bench.go`.
- Verified isolated Go v2 + Candidate B lifecycle (`TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery`, `TestCandidateB_ScanRangePartialACKAndGapProtection`, `TestCandidateB_V2RangeTransportAndPartialACK`) and regression suites (`./internal/forwarder`, `./internal/ingestion`, `./internal/storage`) pass with `-race -tags yarax` in `otsoc-linux-yarax:v1.20.0`.
- `gofmt -l pkg agent server` & `git diff --check`: clean.

---

## 2. Decision J & Remaining Blockers

- **Decision J (`<= 500,000 B/s`):** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C on baseline v1).
- **External Receiver Blocker:** Production `/v2/scan-status-ranges` endpoint is not yet deployed on the external receiver; handoff spec is at `docs/decisions/V2_SCAN_STATUS_RANGE_PROTOCOL_SPEC.md`.
- **Physical Hardware:** eMMC 5.1 / SATA DOM qualification remains outstanding.
