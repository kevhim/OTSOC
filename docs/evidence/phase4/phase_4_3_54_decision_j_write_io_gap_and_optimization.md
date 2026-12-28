# Phase 4.3.54 — Decision J Rolling Write-I/O Gap Quantification & Dominant Write-Source Investigation

**Date:** December 24, 2026  
**Branch:** `feature/phase-4-rules-governor-completion` (`492eb4684bfd31da015af574fb9e848561b68b5a`)  
**Main:** `82c8e6b9d1ff135ac09403e97610ed4c99787f1c`  
**Phase 4 Status:** **OPEN** (Phase 5 **NOT STARTED**)  
**Decision J (`Max 60s Rolling Process WIO <= 500,000 B/s`):** **FAIL / UNRESOLVED** (Formal Scenario 3 **NOT RUN**)

---

## 1. Canonical 120s Short-Run Decision J Measurements (`100 EPS × 120s`, `--cpus=2 --memory=2g`, `GOPROXY=off`)

Artifacts saved in `scratch/p54_ab/`:

| Mode | Duration (s) | Committed | `conserved` | Total Write (MB) | B / Event | Avg WIO (KB/s) | Max 60s Rolling WIO (B/s) | Required Reduction (B/s) | Required Reduction (%) | Decision J |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---|
| V2 Mode C (`mode_c_http404`) | 120.67 | 12,000 | `true` | 174.94 | 14,578.01 | 1,449.67 | 1,596,142.95 | 1,096,142.95 | 68.67% | **FAIL** |
| V2 Mode A (`mode_a_http200`) | 120.73 | 12,000 | `true` | 187.83 | 15,652.52 | 1,555.81 | 1,689,873.08 | 1,189,873.08 | 70.41% | **FAIL** |

*(Note: `v2_a.json` inspected in parallel.)*

---

## 2. Dominant Write Sources & Production Defaults

- **Dominant write sources:** As established in Phase 4.3.39 (`A_store_only`: `1,280,887.52 B/s` max 60s rolling WIO), ingestion + `events` + `detection_sequence_states` inserts alone exceed the `500,000 B/s` ceiling by **2.56×**, even with detection, forwarding, and event deletion disabled.
- **No speculative optimization selected:** No safe, durability-preserving micro-optimization of `events` or `detection_sequence_states` can close a `~68–69%` (`> 1.09 MB/s`) gap without changing the `events` persistence/WAL architecture or increasing group-commit batching/linger.
- **Production defaults:** All production defaults remain unchanged (`DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, `50 MiB` quota, `WAL`, `synchronous = NORMAL`, `ExperimentalV2Ranges = false`).
