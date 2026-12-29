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
| `GATE-08` | Operational | `P12.1` (`FI-01`–`FI-10`, `P12.1-D` PG backup/restore) & `P12.2` (`/health`, `/readyz`, `p12_2_observability_evidence.md`, runbooks) | **PASS** | Engineering | Satisfied | **PASS** |
| `GATE-09` | Data Governance | Retention, backup, deletion & evidence preservation schedule | **PROPOSED / PENDING** | Pilot / OT Owner | Yes | **PENDING** |

## 2. Activation Rule
Pilot activation is permitted **only** when `GATE-01` through `GATE-09` are satisfied or explicitly accepted with documented compensating controls for a **restricted non-production / isolated SPAN pilot**. `P9-F03` and `P9-F04` remain explicit production blockers.

## 3. Approval Sign-Off Template
- **Pilot Owner:** Name: `PENDING` | Decision: `PENDING` | Date: `PENDING`
- **OT / Site Owner:** Name: `PENDING` | Authorized Environment: `PENDING` | Decision: `PENDING` | Date: `PENDING`
- **Security Contact:** Name: `PENDING` | Security Review: `PENDING` | Decision: `PENDING` | Date: `PENDING`

## 4. Technical Gate-Closure Preparation Templates

### GATE-05 — Dedicated Pilot OIDC (Template)
- **Issuer / Realm:** `PENDING (must NOT reuse otsoc-dev)`
- **Audience:** `otsoc-api` | **Public SPA Client:** `PENDING` (PKCE `S256` required)
- **JWKS & TLS:** HTTPS JWKS endpoint; `oidc_verifier.go` enforces `iss`, `aud` (string/array), `exp`/`nbf`, and JWKS key rotation.
- **Operator Mapping:** Map OIDC `sub` -> `operator_identities` (`tenant_id`, `role`, `ACTIVE`).

### GATE-06 — Pilot CA & Certificate Lifecycle (Template)
- **Dedicated Pilot CA:** `PENDING` (separate from dev certs; private keys never committed).
- **Issuance & Registry:** Issue client cert with `CN` + SPIFFE SAN; register SHA-256 fingerprint in `agent_certificates` (`006_agent_certificate_registry.sql`).
- **Rotation & Revocation:** Issue new cert -> register -> deploy to sensor -> revoke old cert in `agent_certificates` (`REVOKED`) -> verify old cert rejected at mTLS middleware (`auth_middleware.go`).

### GATE-07 — PostgreSQL Least-Privilege Roles (Template)
- **Migration Role:** `DDL` (`CREATE`/`ALTER` tables, indexes, `schema_migrations`) — CI/maintenance only.
- **API Runtime Role:** `SELECT` on `events`, `ot_*`, `agent_certificates`, `operator_identities`; `INSERT` on `ingestion_inbox`, `ot_operator_audit`; `UPDATE` on `ot_assets`/`ot_incidents` (no `DDL`).
- **Worker Runtime Role:** `SELECT`/`UPDATE` on `ingestion_inbox`; `INSERT`/`UPDATE` on `events`, `ot_*` (no `DDL`, no `operator_identities` write).
- **Note:** Role separation is **NOT YET DEPLOYED** in runtime environments (`P9-F03` remains a production blocker; conditional pilot requires explicit compensating-control approval).

### GATE-09 — Data Governance (Approval Template)
- **Raw OT Telemetry Retention:** `PENDING (Pilot/OT Owner)`
- **Derived OT Context & Intelligence Retention:** `PENDING (Pilot/OT Owner)`
- **Audit & Security Evidence Retention:** `PENDING (Security/Pilot Owner)`
- **Backup Frequency & Retention:** `PENDING (Pilot/OT Owner)`
- **Deletion, Export, Preservation & Disposal:** `PENDING (Legal/Pilot Owner)`
