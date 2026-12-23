# Phase 4.3.8X — Forwarder ACK-Path Write Amplification Investigation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. ACK Write-Path Trace (`opForwarderBatch`)

1. `executeBatch` (`agent/internal/storage/group_writer.go:2173-2205`) processes `opForwarderBatch`:
   - Flushes `seqCache.flushSeq(ctx, stmts)`.
   - Removes acknowledged source events via `removeEventsFastInTx(ctx, tx, op.fwdBatch.RemoveEventIDs)`.
   - Applies scan-status ACKs via `ackScanStatusBatchFastOn(ctx, tx, ack.TenantID, ack.DeviceID, ack.Targets, stmts.loadTransportDev, stmts.ackScanStatus)`.
2. **Durability:** Event deletions and scan-status ACKs in `opForwarderBatch` share the same atomic SQLite transaction; no event is deleted or status ACKed before `COMMIT` succeeds.
3. **Why Mode A (`537.60 MB`) exceeds Mode C (`513.68 MB`) by `23.92 MB`:** Mode A executes `30,000` `ackScanStatusBatchFastOn` updates (`SELECT` + `UPDATE detection_scan_status` + transport-index maintenance), whereas Mode C executes `0` ACK updates.

---

## 2. Decision J Assessment

- Even with **zero** ACK updates (Mode C), Scenario 3 still records `1,011.16 KB/s` max 60s rolling WIO (`570.58 KB/s` full-run average), exceeding the `500,000 B/s` (`500 KB/s`) ceiling by > 2×.
- Therefore, eliminating or optimizing ACK-path writes alone **cannot** satisfy Decision J; the dominant write volume (`SCAN_STATUS` + `STORE`) remains the primary bottleneck.

---

## 3. Remaining Phase 4 Requirements
- Scenario 3 Decision J remediation (`<= 500,000 B/s`) and full 15-minute re-qualification.
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification.
