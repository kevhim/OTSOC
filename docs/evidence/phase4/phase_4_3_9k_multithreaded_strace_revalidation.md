# Phase 4.3.9K — Multithreaded strace Reconstruction and WAL Pairing Revalidation

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Stateful Parser Design & Synthetic Validation (`wal_pairing_reconstruct.py`)

- Tracks pending `<unfinished ...>` syscalls per `(pid, syscall_name)` and reconstructs `<... syscall resumed>` records before extracting `pwrite64` offsets and return values.
- **Synthetic tests:** `PASS` (`reconstructed=2, unmatched_unfin=1, unmatched_resum=1`).

---

## 2. Reprocessed Mode A & Mode C Results

| Trace | Raw Lines | Reconstructed Pairs | Unmatched Unfin/Resum | `total_hdr` | `total_pay` | `paired` | `hdr_only` | `pay_only` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `strace_a_.log` (Mode A) | 41,837 | 3,298 | 0 / 0 | 13,627 | 13,648 | 13,108 | 519 | 540 |
| `strace_c_.log` (Mode C) | 38,476 | 2,858 | 0 / 0 | 12,564 | 12,545 | 12,038 | 526 | 507 |

- **Page identity status:** Database page identities (`pgno`) remain unknown from syscall traces alone; safe WAL snapshot parsing is required to establish unique dirty pages.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
