# Phase 4.3.16 — Workload-Level Write I/O Attribution, SQLite Write Reconciliation and Final Optimization Decision

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## A. Executive Summary

- **True dominant write source:** SQLite `.db` + `-wal` + `-shm` + `-journal` accounts for **99.93%** of all successful write syscall bytes (`strace -f -yy`: `16,210,494 B` total, `14,512,480 B` `-wal` [89.53%], `1,686,528 B` `.db` [10.40%]). Within the WAL, `detection_scan_status` + its 4 indexes account for **67.18%** (Mode A) and **65.06%** (Mode C) of all WAL frames.
- **Decision J Status:** **FAIL / UNRESOLVED** in both Mode A (`1,105,625.56 B/s` max 60s rolling WIO; `537.60 MB` total) and Mode C (`1,011,160.82 B/s` max 60s rolling WIO; `513.68 MB` total) vs `<= 500,000 B/s`.
- **Optimization Decision:** **Scenario C — Architectural/Policy Change Required (Owner Decision Needed).** No safe, semantics-preserving tweak to existing settings, batching (`40ms/100ms`), or schema indexes (`B_PartialIdx`, `C_WithoutRowid`, `D_SplitTrans`) can close the **54.8% (Mode A) / 50.6% (Mode C)** reduction required to reach `<= 500,000 B/s`.

---

## B. Prototype & Workload Reconciliation

- **Phase 4.3.15 microbenchmark (`1,000` rows, `proto_bench_v2.py`):** `A_Baseline` (`3,093,728 B`, `2,952` frames) outperformed `B_PartialIdx` (`3,210,056 B`, `+3.8%` worse) and `D_SplitTrans` (`4,114,480 B`, `+33.0%` worse); `C_WithoutRowid` regressed insert (`+14.8%`) and ACK (`+44.3%`) latency.
- **Why `proto_bench_v2.py` (`2,952` frames) differs from Go qualification (`10,063` / `9,542` frames):** `proto_bench_v2.py` is a simplified schema microbenchmark of `detection_scan_status` only, whereas the Go qualification workload also executes `events` inserts/deletes (`895–899` frames), `detection_sequence_states` inserts/updates (`716` frames), `finding_evidence_refs` (`229–232` frames), `agent_state` (`172` frames), `detection_status_watermarks` (`126` frames), and `sqlite_schema` (`304` frames).

---

## C. Decision J Feasibility & Required Reduction

| Mode | Current Max 60s Rolling WIO | Decision J Ceiling | Required Reduction |
|---|---:|---:|---:|
| Mode A (`mode_a_http200`) | `1,105,625.56 B/s` | `500,000 B/s` | **`-605,625.56 B/s` (`-54.8%`)** |
| Mode C (`mode_c_http404`) | `1,011,160.82 B/s` | `500,000 B/s` | **`-511,160.82 B/s` (`-50.6%`)** |

- **Scenario A (Conservative — batching `40ms/100ms`):** Measured `-9.8%` to `-10.8%` (`1,276.29 KB/s` Mode A, `1,178.75 KB/s` Mode C in 120s runs) — insufficient.
- **Scenario B (Aggressive semantics-preserving — index/schema tweaks):** `B_PartialIdx` (`+3.8%` worse), `C_WithoutRowid` (slower), `D_SplitTrans` (`+33.0%` worse) — rejected.
- **Scenario C (Architectural/policy change required):** Achieving `<= 500,000 B/s` requires an owner-level decision on durable scan-status persistence (e.g., whether clean, non-finding scan statuses require full per-event SQLite row + 4-index durability) or revising the `500,000 B/s` Decision J threshold.

---

## D. Git & Verification State
- `gofmt -l pkg agent server` & `git diff --check`: clean.
- `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved; nothing committed or pushed.
