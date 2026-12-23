# Phase 4.3.8Z — SQLite Index Maintenance & Query Dependency Audit

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. `detection_scan_status` Schema & Index Mapping

1. **`sqlite_autoindex_detection_scan_status_1`** (`1,493` pages): `status_id TEXT PRIMARY KEY` — constraint-enforcing; used by `loadTransportDev` and `ackScanStatus` (`WHERE status_id = ?`).
2. **`sqlite_autoindex_detection_scan_status_2`** (`2,316` pages): `UNIQUE(tenant_id, source_event_id)` — constraint-enforcing; used for idempotency and conflict detection.
3. **`idx_detection_scan_status_stream_ack`** (`3,037` pages, `agent/internal/storage/scan_status_retention.go:190`): `(device_id, stream_generation_id, source_seq_no, status_acked)` — performance index for stream-generation, watermark, and retention-readiness queries.
4. **`idx_detection_scan_status_transport_state`** (`580` pages, `agent/internal/storage/scan_status_retention.go:197`): `(transport_state, next_transport_attempt_at, source_seq_no)` — performance index for forwarder polling (`transport_state` + `next_transport_attempt_at` + `ORDER BY source_seq_no`).

---

## 2. Verdict & Remaining Phase 4 Requirements

- **Index verdict:** All 4 indexes are non-redundant and required for either uniqueness/PK constraints (`_1`, `_2`) or hot-path forwarder/watermark queries (`idx_detection_scan_status_transport_state`, `idx_detection_scan_status_stream_ack`). No index was removed or altered.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- **Remaining Phase 4 requirements:** Scenario 3 Decision J remediation + full 15-minute re-qualification, Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification.
