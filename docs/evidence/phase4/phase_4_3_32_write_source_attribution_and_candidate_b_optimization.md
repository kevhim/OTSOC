# Phase 4.3.32 — Remaining Write-Amplification Attribution, Candidate B Validation, and Targeted Optimization

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`, `ExperimentalV2Ranges = false`.

---

## 1. Remaining Write-Amplification Attribution (`p31_ab`, `100 EPS × 120s`, `12,000` events)

| Run | Total Write (MB) | B/event | Commits | `EvIns` | `EvDel` | `SeqWr` | `SSIns` | `SSAck` | `Ckpts` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `base_a` | 170.94 | 14,245 | 2,997 | 12,000 | 12,600 | 24,600 | 12,000 | 12,000 | 9 |
| `v2_a` | 136.33 | 11,361 | 2,126 | 12,000 | 12,600 | 17,561 | 4,961 | 4,961 | 5 |
| `base_c` | 159.11 | 13,259 | 3,005 | 12,000 | 12,600 | 24,600 | 12,000 | 0 | 6 |
| `v2_c` | 137.85 | 11,487 | 2,189 | 12,000 | 12,600 | 17,725 | 5,125 | 0 | 10 |

- **Root cause of remaining `11,361–11,487 B/event`:**
  1. `events` (`12,000` inserts + `12,600` deletes + 4 indexes) and `detection_sequence_states` (`17,561–17,725` writes) + `5–10` checkpoints.
  2. Single-event `Evaluate` calls (`4,961` in Mode A, `5,125` in Mode C) still wrote to `detection_scan_status` because only `EvaluateBatch` was gated by `experimentalV2Ranges`.
- **Decision J (`<= 500,000 B/s`):** Remains **FAIL / UNRESOLVED** (`1,088.68 KB/s` Mode A, `1,142.80 KB/s` Mode C).
