# Phase 4.3.22 — Actual Qualification Application Integration, Local v2 Receiver and Full Scenario 3 Experiment

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Actual Application Integration Matrix

| Component | Status | Notes |
|---|---|---|
| Isolated Candidate B (`detection_scan_ranges`) | **Verified** | `TestCandidateB_ScanRangePartialACKAndGapProtection` PASS (`1.038s`) |
| Isolated v2 HTTP Sender/Receiver Simulator | **Verified** | `TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery` PASS (`1.091s`) |
| Production `qualify` / `Forwarder` v2 wiring | **Pending Owner Authorization** | Requires `/v2/scan-status-ranges` on receiver + opt-in `Forwarder` range path |
| External Receiver Support | **Unavailable** | Handoff spec created at `docs/decisions/V2_SCAN_STATUS_RANGE_PROTOCOL_SPEC.md` |

---

## 2. Decision J & Remaining Phase 4 Requirements

- **Decision J (`<= 500,000 B/s`):** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C on baseline v1).
- **External Receiver Handoff:** Created [V2_SCAN_STATUS_RANGE_PROTOCOL_SPEC.md](file:///C:/Users/SAKSHAM%20SHAHA/Desktop/Projects/P2%20cyber%20ot%20soc/docs/decisions/V2_SCAN_STATUS_RANGE_PROTOCOL_SPEC.md).
- **Physical hardware qualification:** eMMC 5.1 / SATA DOM qualification remains outstanding.
