# Phase 4.3.8U — Scenario 3 Full Performance Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Environment & Command

- **Container:** `otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `OTSOC_QUALIFY_OPT_IN=1`
- **Mode A:** `/tmp/qualify -scenario=standard_burst_15m -sqlite-group-writer=true -opt-in -repo-root=/src -evidence-dir=/out -receiver-mode=mode_a_http200`
- **Mode C:** `/tmp/qualify -scenario=standard_burst_15m -sqlite-group-writer=true -opt-in -repo-root=/src -evidence-dir=/out -receiver-mode=mode_c_http404`

---

## 2. Measured Scenario 3 Results

| Run | Mode | Duration (s) | Total Write (MB) | Full-Run Avg WIO (KB/s) | Decision J (`<= 500 KB/s`) |
|---|---|---:|---:|---:|---|
| `s3_mode_a_1` | `mode_a_http200` | 900.3 | 537.60 | 597.13 | **FAIL** |
| `s3_mode_c_1` | `mode_c_http404` | 900.3 | 513.68 | 570.58 | **FAIL** |

- **Verdict:** **Decision J FAILS** in both **Mode A** (`597.13 KB/s` full-run average) and **Mode C** (`570.58 KB/s` full-run average), both exceeding the `500,000 B/s` (`500 KB/s`) ceiling even on the 15-minute full-run average.
- **Bottleneck:** As established in Phase 4.3.8Q, `SCAN_STATUS` (`49.1%` of WAL growth in no-finding runs), `DETECTION` (`31.0%`), and `STORE` (`28.5%`) dominate SQLite write volume.

---

## 3. Remaining Phase 4 Exit Requirements
- Scenario 3 Decision J remediation (`<= 500,000 B/s`) and re-qualification.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification.
