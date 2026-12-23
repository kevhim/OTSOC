# Phase 4.3.19 — Scan-Status Transport Protocol Redesign, Backward Compatibility and Compact Persistence Feasibility

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Architecture Comparison & Feasibility

| Dimension | Existing v1 (`/v1/scan-statuses`) | Compact v1-Compatible | Compact v2 Range (`/v2/scan-status-ranges`) |
|---|---|---|---|
| Per-event identity | Full `StatusID` + `PayloadSHA256` | Reconstructed if source event retained; fails in Mode C | Range-level `(tenant, device, gen, start..end)` + sparse findings |
| Partial / out-of-order ACK | Per-`StatusID` | Requires range splitting + per-event exception rows | `accepted_ranges` + `pending_ranges` |
| WAL reduction | Baseline | Negated in Mode C by per-event retry/hash state | **-83.2% scan-status WAL** (prototype) |
| Receiver compatibility | Existing | Backward-compatible | Requires v2 endpoint + capability negotiation |

---

## 2. Isolated Go Verification & Owner Decision

- `TestCandidateB_V2RangeTransportAndPartialACK` & `TestCandidateB_ScanRangePartialACKAndGapProtection` (`agent/internal/storage/scan_range_protocol_test.go`, `scan_range_proto_test.go`) **PASS** in `otsoc-linux-yarax:v1.20.0` with `-race -tags yarax` (`ok redcyberfox/agent/internal/storage 1.061s`).
- **Recommendation:** **Versioned v2 range protocol + Candidate B (`detection_scan_ranges` + `detection_scan_findings`)** is the only architecture that preserves durability, partial-ACK correctness, and Mode C write reduction; requires explicit owner authorization to add `/v2/scan-status-ranges` to the server and client behind an opt-in flag.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
