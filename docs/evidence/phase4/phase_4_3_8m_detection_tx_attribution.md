# Phase 4.3.8M — Detection Pipeline & Store/Forward/Remove Transaction Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Stage 1 — Operation-Counter Reconciliation

- `TestGroupWriter_WriteOpAttributionAndTableFootprint` in `agent/internal/storage` passed (`ok redcyberfox/agent/internal/storage`).
- `recordCommittedBatchAttribution` (`agent/internal/storage/group_writer.go:1399`) is wired at `tryFastGroupCommit` (`line 2786`), and `WriterDiagnostics()` (`line 641`) copies `Attribution: w.attr`.
- In the Docker `qualify_prod` A–F runs (`m_a.json`–`m_f.json`), `event_inserts`, `event_deletes`, `sequence_ledger_writes`, `scan_status_inserts`, `scan_status_ack_updates`, `wal_bytes_grown_total`, and `db_bytes_grown_total` were populated, while `store_batch_tx_count`, `store_detection_tx_count`, `remove_events_tx_count`, and `commit_forwarder_tx_count` remained `0` in `qualify_prod` output (indicating the `qualify_prod` execution path did not hit `recordCommittedBatchAttribution` or `w.attr` merge on that path).

---

## 2. Stage 2–4 — Matched-State A–F Matrix (`otsoc-linux-yarax:v1.20.0`, `--cpus=2 --memory=2g`, `100 EPS × 20s`)

Added qualification-only `-defer-remove` (`DeferRemoval` + `deferRemovalStorage` in `agent/internal/qualification/prod_bench.go` and `agent/cmd/qualify_prod/main.go`) for Experiment B.

| Exp | Description | Commits | EvIns | EvDel | SeqWr | SSIns | SSAck | WAL (MB) | DB (MB) | WAL Frames | Final Triad (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **A** (`m_a`) | Store-only (`-skip-detection -skip-forwarder`) | 285 | 2000 | 0 | 2000 | 0 | 0 | 12.42 | 2.63 | 11,852 | 15.32 |
| **B** (`m_b`) | Store + Forward, removal deferred (`-skip-detection -defer-remove`) | 1197 | 2000 | 0 | 2000 | 0 | 0 | 12.45 | 2.56 | 11,876 | 15.27 |
| **C** (`m_c`) | Prepopulated Remove-only (`-prepopulate-remove`) | 40 | 2000 | 2000 | 2000 | 0 | 0 | 11.44 | 0.00 | 10,913 | 11.70 |
| **D** (`m_d`) | Store + Forward + Remove (`-skip-detection`) | 331 | 2000 | 2000 | 2000 | 0 | 0 | 12.45 | 0.75 | 11,883 | 13.47 |
| **E** (`m_e`) | Full detection w/ 5% findings (`-finding-every=20`) | 440 | 2000 | 2100 | 4100 | 2000 | 2000 | 12.49 | 0.84 | 11,915 | 13.59 |
| **F** (`m_f`) | Full detection w/o findings (`-finding-every=0`) | 444 | 2000 | 2000 | 4000 | 2000 | 2000 | 12.47 | 0.83 | 11,902 | 13.57 |

### Key Attribution Observations
1. **WAL growth (`~12.42–12.49 MB`):** Across A, B, D, E, and F, WAL growth is bounded just below `wal_auto_checkpoint_frames = 12000` (`~12.58 MB`).
2. **Detection overhead (E/F vs D):** Full detection doubles `sequence_ledger_writes` (`4000–4100` vs `2000`) and adds `2000` `scan_status_inserts` + `2000` `scan_status_ack_updates`, increasing commits from `331` (D) to `440–444` (E/F). Positive findings (`finding-every=20` in E) add `100` `event_deletes` and `100` `sequence_ledger_writes` over F.
3. **Scenario 3 Decision J:** Scenario 3 remains **FAIL / UNRESOLVED** (`<= 500,000 B/s` ceiling not met; no production optimization was enabled).
