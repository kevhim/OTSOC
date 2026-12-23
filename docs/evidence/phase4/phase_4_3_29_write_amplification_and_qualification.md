# Phase 4.3.29 — Benchmark Reconciliation, Remaining Write-Amplification Analysis, and Candidate B Optimization

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Exit Code 1 & Duration Reconciliation (`base_a` vs `v2_a`)

- **Why `v2_a` took `150.2s` vs `120.6s` and exited with code 1:** `prod_bench.go` waits up to `DrainTimeout` (`30s`) for `counters.ScanStatusRowsCount == int64(ingAcc.CommittedTotal)` (all 12,000 rows in v1 `detection_scan_status`). Because `v2_a` routed clean statuses to `detection_scan_ranges`, `ScanStatusRowsCount` was `< 12,000`, causing `v2_a` to wait the full `30s` drain (`120.2s + 30.0s = 150.2s`), set `Conserved = False`, and exit 1 after writing `v2_a.json`.
- **Per-event normalized comparison (`12,000` events):**
  - `base_a` (v1): `170.92 MB` / `12,000` = **`14,243 B/event`**, `1,417.47 KB/s` avg, `2,995` commits, `12,000` `SSIns`, `12,000` `SSAck`.
  - `v2_a` (Candidate B + v2): `142.08 MB` / `12,000` = **`11,840 B/event`** (**`-16.9%`**), `946.14 KB/s` avg (`-33.3%`), `2,176` commits (`-27.3%`), `5,136` `SSIns` (`-57.2%`), `5,136` `SSAck`.

---

## 2. Decision J Gate & Remaining Blockers

- **Decision J Gate (Section 10):** Even with `-16.9%` per-event write reduction, `v2_a` remains at `946.14 KB/s` (`> 500,000 B/s`), so a formal 15-minute Scenario 3 run is **not** justified.
- **Decision J:** Remains **FAIL / UNRESOLVED**.
- **Remaining blockers:** Reducing `events` + `detection_sequence_states` + `finding` write amplification below `500,000 B/s` (or owner revision of Decision J), external receiver `/v2/scan-status-ranges` support, and physical eMMC 5.1 / SATA DOM hardware qualification.
