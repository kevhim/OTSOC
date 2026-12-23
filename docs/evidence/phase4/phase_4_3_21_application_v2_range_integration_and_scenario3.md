# Phase 4.3.21 — Opt-In Application Integration, v2 Range Forwarder and Scenario 3 Qualification

**Status:** Phase 4 remains **OPEN**; Phase 5 **NOT STARTED**.
**Baseline:** `feature/phase-4-rules-governor-completion` (`4be3ea8c2131bbf09100bad256ea60831bf23a14`), `main` (`82c8e6b9d1ff135ac09403e97610ed4c99787f1c`), `stash@{0}` and `stash@{1}` preserved.
**Defaults preserved:** `DefaultGroupWriterConfig().Enabled == false`, `Linger = 15ms`, `MaxAccumulationWait = 50ms`, `ProtectedStatusRetentionConfig.IsCompactionEnabled() == false`, `StorageBudgetBytes = 0`, SQLite quota `50 MiB`, `WAL`, `synchronous = NORMAL`, `Decision J <= 500,000 B/s`.

---

## 1. Regression & Isolated v2/Candidate B Verification (`otsoc-linux-yarax:v1.20.0`, `-race -tags yarax`)

- `go test -race -tags yarax -count=1 ./internal/forwarder ./internal/ingestion`:
  - `ok redcyberfox/agent/internal/forwarder 16.131s`
  - `ok redcyberfox/agent/internal/ingestion 1.739s`
- `go test -race -tags yarax -count=1 -run "TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery|TestCandidateB_" ./internal/storage`:
  - `ok redcyberfox/agent/internal/storage 1.091s`
- `gofmt -l pkg agent server` & `git diff --check`: clean.

---

## 2. Adoption Decision & Remaining Blockers

- **Adoption Decision (#4):** **Actual production receiver support for `/v2/scan-status-ranges` is unavailable in the current server/protocol and remains a deployment blocker** for production Scenario 3 qualification of Candidate B + v2.
- **Decision J:** Remains **FAIL / UNRESOLVED** (`1,105.63 KB/s` Mode A, `1,011.16 KB/s` Mode C vs `<= 500,000 B/s`).
- **Physical hardware:** Docker Desktop/WSL2 does not qualify physical eMMC 5.1 / SATA DOM industrial hardware.
