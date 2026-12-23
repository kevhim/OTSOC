# Phase 4.3.18 — Compact Durable Scan-State Range Integration and Full Scenario 3 Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## A. Executive Summary & Part 5 Design Gate

- **Forwarding, ACK & Retry Compatibility Gate (Part 5):**
  - The current `/v1/scan-statuses` protocol forwards individual `DurableScanStatus` records (with per-event `StatusID`, `SourceEventID`, `PayloadSHA256`, `TransportState`, `NextTransportAttemptAt`) and receives per-`StatusID` ACKs (which can be partial or out of order).
  - Under **Mode C** (100% unACKed/retryable), preserving per-event `StatusID`, `PayloadSHA256`, and `RetryAfter` requires per-event exception rows anyway, which would negate Candidate B's range-compression benefit unless the external `/v1/scan-statuses` protocol itself is extended to support range ACKs.
  - Per Part 5's explicit gate (*"If per-event ACK and retry guarantees cannot be preserved safely without removing most of the expected WAL benefit, stop the application integration and document the blocker"*), **full application integration and Scenario 3 qualification were not forced**.

---

## B. Isolated Go Verification (`scan_range_proto_test.go`)

- `TestCandidateB_ScanRangePartialACKAndGapProtection` (`agent/internal/storage/scan_range_proto_test.go`) verified:
  1. Sequence-gap protection (`1–2` and `4–5` remain separate around pending `3`).
  2. Partial out-of-order ACK splitting (`1–100` splits into `1–19 PENDING`, `20–40 ACKED`, `41–100 PENDING`).
- **Result (`otsoc-linux-yarax:v1.20.0`, `-race -tags yarax`):** **`ok redcyberfox/agent/internal/storage 1.038s`**.

---

## C. Recommendation & Git State

- **Recommendation:** **Further architectural authorization is required** — specifically, whether to extend `/v1/scan-statuses` to support range-level ACKs/transport state (enabling Candidate B in both Mode A and Mode C) or to revise the `500,000 B/s` Decision J threshold.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- `gofmt -l pkg agent server` & `git diff --check`: clean.
