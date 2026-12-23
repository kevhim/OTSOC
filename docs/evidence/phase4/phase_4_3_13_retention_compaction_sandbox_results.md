# Phase 4.3.13 — End-to-End Scan-Status Retention and Compaction Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## A. Executive Summary & Sandbox Results

- **Implementation audit:** `ProtectedStatusRetentionConfig.IsCompactionEnabled()` (`agent/internal/storage/scan_status_retention.go:71`) is **disabled by default**. `CompactAckedCleanScanStatuses(ctx, keepRecent, maxDelete)` (`line 1468`) only targets acknowledged, clean (`findings_count = 0`) scan-status rows while protecting unacknowledged, pending, retry, and finding-bearing rows.
- **Disposable sandbox cleanup (`snap_a` & `snap_c`, `otsoc-linux-yarax:v1.20.0`):**
  - **Mode A (`snap_a`, `1,000` rows):** `950` clean ACKed rows eligible and deleted in `5.64 ms`; `50` finding rows preserved; immediate cleanup WAL cost = `609,968 B` (`~642 B/row` deleted).
  - **Mode C (`snap_c`, `1,000` rows):** `0` rows eligible (`1,000` `PENDING`), `0` deleted, `0 B` cleanup WAL.
- **Key finding:** Retention/compaction (Option B/C) **reclaims storage footprint** for ACKed clean rows in Mode A, but **adds** `~642 B/row` of immediate cleanup WAL writes and **cannot** reduce Mode C (`0` eligible rows) or initial `INSERT` WAL writes (`1,011.16 KB/s` in Mode C).

---

## B. Next Authorization Required
- Passing **Decision J (`<= 500,000 B/s`)** in both Mode A and Mode C requires an owner-approved **storage/schema or ingestion-path architecture change** (e.g., reducing `detection_scan_status` index/row write amplification on initial `INSERT`), rather than retention/compaction alone.
