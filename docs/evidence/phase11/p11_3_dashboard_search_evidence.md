# P11.3 — Dashboard Search & Intelligence Evidence

## 1. Implementation
- **API Client:** `dashboard/src/ot_context_api.ts` (`searchOTRecords` → `GET /v1/search`, `fetchOTIntelligence` → `GET /v1/ot/intelligence`, explicit `401` and `403` error handling).
- **UI:** `dashboard/src/OTContextPanel.tsx` (`search` tab with query input, Submit/Clear, Events/Assets/Incidents counts; `intelligence` tab displaying `matched_at`, `indicator_id`, `event_id`, `matched_value`, `explanation`).

## 2. Test Classification
- **Frontend Unit Tests (`dashboard/src/ot_context_api.test.mjs`):** `5/5` PASS (`otUrl` URL construction for `/v1/search` and `/v1/ot/intelligence`, `APPROVED_ASSET_TYPES`, OIDC PKCE S256 & logout, `fetchTenantData` isolation).
- **Live-PostgreSQL API Route Tests:** `TestSearchRoute_AuthPermissionsValidationAndTenantIsolation` (`401`/`403`/`400`/`200`) and `TestIntelligenceRoute_AuthAndTenantIsolation` (`401`/`403`/`200`).
- **Live-PostgreSQL Worker Integration:** `TestProcessInboxItem_IntelligenceEnrichment_LivePostgres` (`0.07s` PASS).
- **Frontend Build & Lint:** `npm.cmd run build` (`156ms`), `npm.cmd run lint` (`0` errors, `1` warning).
- **Playwright Authenticated Live-Data E2E (`dashboard/e2e_p113.mjs`):** `PASS` against `https://127.0.0.1:8443` (TLS 1.3 + mTLS client certificates) and Keycloak (`http://127.0.0.1:8080`, realm `otsoc-dev`, PKCE `S256`).
  - **Intelligence Reconciliation:** Provisioned synthetic RFC 5737 indicator `ind-p113-dev-198-51-100-99` (`198.51.100.99`, `ip`, `threat`, `local-dev-synthetic-feed`) for `ot-tenant`, processed matching event `e1130000-0000-4000-8000-000000000001` through the worker to generate match `a7763a62-74e6-5771-bbd5-17e39b0b9fee`. Verified `GET /v1/ot/intelligence?tenant_id=ot-tenant` HTTP `200` and DOM rendering of `ind-p113-dev-198-51-100-99`, `e1130000-0000-4000-8000-000000000001`, and `198.51.100.99` (screenshot: `docs/evidence/phase11/p11_3_intelligence_view.png`).
  - **Search Reconciliation:** Verified `GET /v1/search?tenant_id=ot-tenant&q=modbus` HTTP `200` with genuine event ID rendered in DOM, and `GET /v1/search?tenant_id=ot-tenant&q=UNKNOWN` HTTP `200` with genuine asset `3ae7a476-bf9c-5750-bb9d-02093a7224ec` rendered in DOM, followed by `Logout`.

