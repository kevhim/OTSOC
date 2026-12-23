# Phase 4.3.10 — End-to-End Storage Write Reduction, Optimization and Requalification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## A. Executive Summary
- **Dominant write source:** `detection_scan_status` + its 4 indexes account for **67.18%** (Mode A: `6,760 / 10,063` frames) and **65.06%** (Mode C: `6,208 / 9,542` frames) of all SQLite WAL frames, with `strace -f -yy` confirming SQLite files account for **99.93%** (`89.53%` `-wal`, `10.40%` `.db`) of all successful write syscall bytes.
- **Optimization decision:** No production storage optimization was enabled. Index removal (`detection_scan_status` 4 indexes), sequence-state consolidation (`pending_scan -> scanned` across separate transactions), and ACK-path removal were each evaluated and rejected because they violate uniqueness/query constraints, crash-recovery boundaries, or fail to close the Mode C gap (`1,011.16 KB/s` even with 0 ACKs).
- **Decision J Result:** **FAIL / UNRESOLVED** in both Mode A (`1,105,625.56 B/s` max 60s rolling WIO; `537.60 MB` total) and Mode C (`1,011,160.82 B/s` max 60s rolling WIO; `513.68 MB` total) vs `<= 500,000 B/s`.

---

## B. Evidence Reconciliation (Phase 4.3.9O Gap Closed)

The 568 Mode A frames and 571 Mode C frames not shown in the Phase 4.3.9O summary table are the remaining mapped tables/indexes from `cross_mode_ownership.py`:
- **Mode A (`10,063` total):** `6,760` (`detection_scan_status` + 4 indexes) + `895` (`events` + 4 indexes) + `820` (`unmapped_or_freelist`) + `716` (`detection_sequence_states` + 2 indexes) + `304` (`sqlite_schema`) + `568` (`finding_evidence_refs` 229, `agent_state` 172, `detection_status_watermarks` 126, `telemetry_loss_*` 19, `dead_letter_queue` 6, `detection_sequence_gaps` 6, `sqlite_sequence` 4, `telemetry_rejected_events` 4, `external_loss_sidecar_state` 2) = **`10,063` (100% reconciled)**.
- **Mode C (`9,542` total):** `6,208` + `899` + `844` + `716` + `304` + `571` (`232 + 172 + 126 + 19 + 6 + 6 + 4 + 4 + 2`) = **`9,542` (100% reconciled)**.

---

## C–E. Root-Cause, Testing & Performance Summary
- **Scenario 3 Baseline (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `standard_burst_15m`, `-sqlite-group-writer=true`):**
  - **Mode A (`s3_mode_a_1`):** `max_60s_rolling = 1,105,625.56 B/s`, `avg = 597.13 KB/s`, `total = 537.60 MB`, `CommitCount = 7,531`, `Ckpts = 21`, `peak_cpu = 7.00%`, `peak_rss = 45.75 MiB` -> **FAIL**.
  - **Mode C (`s3_mode_c_1`):** `max_60s_rolling = 1,011,160.82 B/s`, `avg = 570.58 KB/s`, `total = 513.68 MB`, `CommitCount = 7,525`, `Ckpts = 26`, `peak_cpu = 5.50%`, `peak_rss = 44.05 MiB` -> **FAIL**.
- **Tests verified:**
  - `go test -race -tags yarax -count=1 -run "TestGroupWriter_WALReuseAfterCheckpoint|TestGroupWriter_WriteOpAttributionAndTableFootprint|TestGroupWriter_Basic" ./internal/storage` -> **`ok redcyberfox/agent/internal/storage 1.713s`**.
  - `gofmt -l pkg agent server` & `git diff --check` -> **clean**.

---

## F–H. Remaining Work & Git State
- **Remaining blockers:** Owner-approved policy/architecture change to reduce `detection_scan_status` write amplification (e.g., retention/compaction or schema/batching revision) + Scenario 3 re-qualification (`<= 500,000 B/s`), Scenarios 1, 2, 4, 5, 6, and physical eMMC 5.1 / SATA DOM hardware qualification.
- **Git state:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved; nothing committed or pushed.
