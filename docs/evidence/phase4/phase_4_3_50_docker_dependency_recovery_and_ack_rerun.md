# Phase 4.3.50 — Docker Go Dependency Recovery & Blocked ACK Qualification Rerun

**Date:** December 23, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb46`)  
**Main:** `492eb46`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED**

---

## 1. Dependency Recovery

- **Host DNS & Cache:** Host `GOMODCACHE` (`C:\Users\SAKSHAM SHAHA\go\pkg\mod`) is populated and `proxy.golang.org` resolves on the host.
- **Docker Offline Mount:** Mounting `-v "C:\Users\SAKSHAM SHAHA\go\pkg\mod:/go/pkg/mod:ro" -e GOPROXY=off` into `otsoc-linux-yarax:v1.20.0` eliminated the Docker DNS blocker without modifying `go.mod`, `go.sum`, or checksum verification.

---

## 2. Rerun Results

| Check | Result | Details |
|---|---|---|
| `go test -race ./agent/internal/storage/... -run TestScanRange` (`task-15508`) | **PASSED** | Exit code 0 (`GOPROXY=off`) |
| 15s V2 Mode A smoke test (`task-15509`) | **EXECUTED (exit 3)** | `range_rows=225`, `covered_seqs=1425 == batchClean=1425`, `batchFinding=75`, `rangeFallback=0`, `scan_status_acked_rows_count=75/75`, `16.39 MB` (`10,925.40 B/ev`), `conserved=false` (`statuses_committed_and_acked=false`) |

---

## 3. Production Defaults

All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
