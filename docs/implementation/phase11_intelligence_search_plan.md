# Phase 11 — Intelligence / Search Kickoff Plan (Planning Only)

## 1. Objective
Deliver tenant-scoped **Intelligence / Search** capabilities on top of the qualified Phase 5–10 telemetry, OT Context, and Correlation/Risk foundation, without altering raw event immutability or Phase 9 security boundaries.

## 2. Existing Capabilities to Reuse
- `events` (canonical Zeek, Suricata, Modbus, endpoint events)
- `ot_assets`, `ot_zones`, `ot_conduits`, `ot_modbus_transactions`
- `ot_incidents`, `ot_risk_assessments`, `ot_operator_audit`
- `OperatorAuthMiddleware`, `RequireOperatorPermission(db.PermEventsRead, ...)`, `SecurityHeadersMiddleware`

## 3. Milestones
- **P11.1 — Tenant-Scoped Event & OT Context Search API:** Add bounded, parameterized full-text/structured search across `events`, `ot_assets`, `ot_modbus_transactions`, and `ot_incidents` (`GET /v1/search`) with `LIMIT`/`OFFSET` pagination and `64 KiB` / `1 MiB` bounds.
- **P11.2 — Threat & OT Intelligence Enrichment:** Correlate IOC/signature metadata (e.g. Suricata `signature_id`, Modbus function-code anomalies) with `ot_incidents` and `ot_risk_assessments` without mutating raw events.
- **P11.3 — Dashboard Search & Intelligence View:** Add a Search & Intelligence tab to `dashboard/src/OTContextPanel.tsx` consuming `GET /v1/search`.

## 4. Security & Constraints
- Strict `tenant_id` scoping from authenticated `OperatorPrincipal`; no cross-tenant search leakage.
- Parameterized SQL only; no dynamic SQL concatenation.
- Preserve Phase 9 conditions (`P9-F03`, `P9-F04`).

## 5. Closure Status (COMPLETE)
- **Status:** **COMPLETE** (technical closure; production deployment remains gated on Phase 9 prerequisites `P9-F03`, `P9-F04`, supply-chain scans, and production IdP separation).
- **P11.1 — Search API:** COMPLETE (`GET /v1/search`, `TestSearchRoute_AuthPermissionsValidationAndTenantIsolation` PASS).
- **P11.2 — Intelligence Enrichment & Worker Integration:** COMPLETE (`012_ot_intelligence.sql`, `EnrichIntelligenceTx`, `GET /v1/ot/intelligence`, `TestEnrichIntelligenceTx_MatchExpiryIdempotencyAndIsolation`, `TestIntelligenceRoute_AuthAndTenantIsolation`, `TestProcessInboxItem_IntelligenceEnrichment_LivePostgres` PASS).
- **P11.3 — OIDC, TLS/mTLS, Search & Intelligence Dashboard:** COMPLETE (`docs/evidence/phase11/p11_3_dashboard_search_evidence.md`). Verified via Playwright (`dashboard/e2e_p113.mjs`, exit code `0`) against TLS 1.3 + mTLS API (`https://127.0.0.1:8443`) and Keycloak (`otsoc-dev`, PKCE `S256`), reconciling `ot-tenant` match `a7763a62-74e6-5771-bbd5-17e39b0b9fee` (`ind-p113-dev-198-51-100-99` -> `e1130000-0000-4000-8000-000000000001`), genuine event search (`q=modbus`), genuine asset search (`q=UNKNOWN` -> `3ae7a476-bf9c-5750-bb9d-02093a7224ec`), and `Logout`.
- **Evidence Note:** For P11.3 intelligence reconciliation, the synthetic matching event (`e1130000-0000-4000-8000-000000000001`) was admitted directly into `ingestion_inbox` prior to worker processing; upstream sensor-to-server pipeline evidence is separately established in Phase 10.
