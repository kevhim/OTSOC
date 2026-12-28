# Phase 12 — Pilot Activation Gate Matrix

## 1. Activation Gate Matrix
| Gate ID | Category | Requirement | Current Status | Responsible Role | Blocking | Approval |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `GATE-01` | Authorization | Pilot Owner sign-off | **PENDING** | Pilot Owner | Yes | **PENDING** |
| `GATE-02` | Authorization | OT/Site Owner written authorization (isolated lab or non-prod SPAN) | **PENDING** | OT / Site Owner | Yes | **PENDING** |
| `GATE-03` | Authorization | Security Contact risk-acceptance & review | **PENDING** | Security Contact | Yes | **PENDING** |
| `GATE-04` | Supply Chain | Linux CI `govulncheck` (`v1.1.4` + YARA-X `v1.20.0`), `pip-audit` (`2.9.0` PLC+Sim), `trivy` (`v0.77.0`) | **PASS (Run #6 `52263326123`, `go1.26.12`: `govulncheck` default + `yara_x` `18036833271` "No vulnerabilities found.", `pip-audit` PLC+Sim `18037625378` empty, `trivy` `18036282198` `0` HIGH/CRITICAL; `DS-0026` LOW N/A one-shot capture)** | CI / Platform Admin | Yes (for pilot) | **PASS** |
| `GATE-05` | Identity | Dedicated pilot OIDC IdP (separate from `otsoc-dev`) & `otsoc-api` audience | **PENDING** | Platform Admin | Yes | **PENDING** |
| `GATE-06` | Identity / mTLS | `P9-F04`: Dedicated pilot CA/certs, manual rotation & `agent_certificates` revocation | **OPEN (Compensating controls documented)** | Security / Platform Admin | Prod Blocker (Conditional Pilot) | **PENDING** |
| `GATE-07` | Database | `P9-F03`: Least-privilege API/worker DB roles & migration role separation | **OPEN (Prod Prerequisite)** | DBA / Platform Admin | Prod Blocker (Conditional Pilot) | **PENDING** |
| `GATE-08` | Operational | `P12.1` (`FI-01`–`FI-10`) & `P12.2` (`/health`, `/readyz`, runbooks) | **PASS** | Engineering | Satisfied | **PASS** |
| `GATE-09` | Data Governance | Retention, backup, deletion & evidence preservation schedule | **PROPOSED / PENDING** | Pilot / OT Owner | Yes | **PENDING** |

## 2. Activation Rule
Pilot activation is permitted **only** when `GATE-01` through `GATE-09` are satisfied or explicitly accepted with documented compensating controls for a **restricted non-production / isolated SPAN pilot**. `P9-F03` and `P9-F04` remain explicit production blockers.

## 3. Approval Sign-Off Template
- **Pilot Owner:** Name: `PENDING` | Decision: `PENDING` | Date: `PENDING`
- **OT / Site Owner:** Name: `PENDING` | Authorized Environment: `PENDING` | Decision: `PENDING` | Date: `PENDING`
- **Security Contact:** Name: `PENDING` | Security Review: `PENDING` | Decision: `PENDING` | Date: `PENDING`
