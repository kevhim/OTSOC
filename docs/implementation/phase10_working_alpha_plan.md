# Phase 10 — Working Alpha Implementation Plan

## Objective
Deliver a cohesive, end-to-end **Working Alpha** of RedCyberFox (P2 Cyber OT SOC) integrating the qualified Phase 5–9 components in a controlled, private environment.

## Milestones
1. **P10.1 — End-to-End Pipeline & API Smoke Verification:** Verify `OT Lab -> Zeek/Suricata -> otsensor -> sensor.db -> mTLS /v1/ingest -> worker -> PostgreSQL -> OT Context + Correlation/Risk -> Operator APIs`.
2. **P10.2 — Dashboard Live-Backend Integration:** Verify `dashboard/` builds, lints, tests, and consumes real backend `/v1/ot/*` endpoints without mocks.
3. **P10.3 — Working Alpha Packaging & Closure:** Update `CURRENT_STATE.md`, `roadmap.md`, and issue Phase 10 GO/NO-GO.

## Security Conditions (Carried from Phase 9)
- `P9-F03`: Production least-privilege DB role separation required before production deployment.
- `P9-F04`: Manual mTLS cert rotation; DB-backed revocation at handshake/auth time.
- Supply-chain: `govulncheck` (Linux CGO CI), `pip-audit`, and `trivy` remain unverified locally.
