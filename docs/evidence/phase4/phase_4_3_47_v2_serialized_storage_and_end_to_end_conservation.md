# Phase 4.3.47 — V2 Serialized Storage & End-to-End Conservation

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Audit of `processPendingScanRanges` (`agent/internal/forwarder/forwarder.go:1245-1284`)

- `processPendingScanRanges` calls `rs.AckScanRangeInterval(...)` at line 1279 with `_ = rs.AckScanRangeInterval(...)`, silently ignoring errors.
- `AckScanRangeInterval` in `agent/internal/storage/scan_ranges.go` is not yet wrapped in `retryScanRangeOnBusy`.
- `task-15464` (15s V2 Mode A smoke test) was blocked by a Docker DNS timeout (`read udp 172.17.0.2->8.8.8.8:53: i/o timeout`).

---

## 2. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
