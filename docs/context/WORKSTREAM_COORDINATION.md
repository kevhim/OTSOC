# Workstream Coordination & Decision Log

> **Mandatory:** Future agents must read this file before modifying project files.

## Branch & Commit References
- **Active Phase 12 Workstream Branch:** `phase12/pilot-activation-readiness` (branched from `45bc73c043ae848dd90bc19e929735d1c67fc947`; `P12.1-D` at `71456ae20285775e155e7cc4fa64b9c8f7c6ce59`)
- **Governor/CI Feature Branch:** `feature/phase-4-rules-governor-completion` (`45bc73c043ae848dd90bc19e929735d1c67fc947`, PR #11 open -> `main`)
- **Synchronized Milestone Branch:** `till-phase-12` (`45bc73c043ae848dd90bc19e929735d1c67fc947`)
- **Target Integration Branch:** `main` (PRs #7 and #9 merged; draft PR #10 superseded)

## Workstream Ownership & Decisions
- **Governor & Phase 4–12 CI Qualification:** `feature/phase-4-rules-governor-completion` is the authoritative development branch; `till-phase-12` mirrors it via fast-forward pushes only.
- **Step 16 Race-Test Timeout:** `.github/workflows/ci.yml` uses `-timeout 1200s` for `Go Test Race (Governor, EventQueue, Storage, Forwarder & API)` because `agent/internal/storage` legitimately runs ~427–607s under `-race`.
- **Governor Recovery Test Design:** `TestAudit_SupervisorProcessResourceOverhead` (event-triggered via `TryTrigger("pressure_cleared", true)`) and `TestAudit_SupervisorAutonomousRecoveryWithoutTrigger` (autonomous `SupervisoryCeiling` = `120ms`, `RecoveryDuration` = `30ms`, no `TryTrigger` after clearing pressure) are separated so neither relies on incidental pending urgent retries.

## Latest Verified CI Evidence
- **Commit `45bc73c` (PR #11):** Main CI `#111` (`52349546052`) **PASS**, Supply-Chain `#19` (`52349546107`) **PASS**, PR Main CI `#112` (`52357688050`) **PASS**, PR Supply-Chain `#20` (`52357688020`) **PASS**.
- **Commit `053f3d8`:** Main CI `#108` (`52284857238`) **PASS** (`Step 16` in `7m 55s`); Supply-Chain `#16` (`52284857136`) **PASS** (`GATE-04 = PASS`).
- **Commit `99f9cd6` (Draft PR #10):** Main CI `#110` (`52305183303`) **PASS**; Supply-Chain `#18` (`52305183260`) **PASS**.

## Blockers & Next Action
- **Phase 12 Pilot Activation:** `READY WITH CONDITIONS` — `P12.1` (`FI-01`–`FI-10`, `P12.1-D` schema/agent-table backup & restore) and `P12.2` (`p12_2_observability_evidence.md`) are **PASS**; `GATE-01`–`03`, `GATE-05`, `GATE-06` (`P9-F04`), `GATE-07` (`P9-F03`), and `GATE-09` remain **EXTERNAL BLOCKED** pending owner approvals and pilot infrastructure provisioning.
- **Next Action:** Obtain `GATE-01`–`GATE-03` written approvals and provision `GATE-05`/`GATE-06`/`GATE-07`/`GATE-09` prerequisites before any restricted non-production pilot activation.
