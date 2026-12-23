# Phase 4.3.9O — Cross-Mode Page Ownership and Transaction Attribution

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Cross-Mode WAL Frame Distribution by Owning Table/Index (`cross_mode_ownership.py`)

| Structure | Mode A Frames (`10,063` total) | Mode A % | Mode C Frames (`9,542` total) | Mode C % |
|---|---:|---:|---:|---:|
| `detection_scan_status` + 4 indexes | **6,760** | **67.18%** | **6,208** | **65.06%** |
| `events` + 4 indexes | 895 | 8.89% | 899 | 9.42% |
| `unmapped_or_freelist` | 820 | 8.15% | 844 | 8.85% |
| `detection_sequence_states` + 2 indexes | 716 | 7.12% | 716 | 7.50% |
| `sqlite_schema` | 304 | 3.02% | 304 | 3.19% |
| `finding_evidence_refs` + 2 indexes | 229 | 2.28% | 232 | 2.43% |
| `agent_state` | 172 | 1.71% | 172 | 1.80% |
| `detection_status_watermarks` + index | 126 | 1.25% | 126 | 1.32% |
| Other tables/indexes | 41 | 0.41% | 41 | 0.43% |

- **Key finding:** `detection_scan_status` and its 4 indexes (`sqlite_autoindex_detection_scan_status_2`, `detection_scan_status`, `sqlite_autoindex_detection_scan_status_1`, `idx_detection_scan_status_stream_ack`, `idx_detection_scan_status_transport_state`) account for **67.18%** (Mode A) and **65.06%** (Mode C) of all WAL frames.

---

## 2. Remaining Phase 4 Requirements
- Scenario 3 Decision J (`<= 500,000 B/s`) remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C).
- Scenarios 1, 2, 4, 5, 6, owner policy approvals, and physical eMMC 5.1 / SATA DOM hardware qualification remain open.
