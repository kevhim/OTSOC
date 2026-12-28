# P10.2 — Live Dashboard Evidence

- **Frontend:** `dashboard/src/OTContextPanel.tsx`, `dashboard/src/ot_context_api.ts`, `dashboard/src/App.tsx`
- **8 Live Views:** `Overview`, `Assets` (`/v1/ot/assets`), `Zones` (`/v1/ot/zones`), `Conduits` (`/v1/ot/conduits`), `Modbus` (`/v1/ot/modbus-transactions`), `Incidents` (`/v1/ot/incidents`), `Risk` (`/v1/ot/risk-assessments`), `Audit` (`/v1/ot/audit`).
- **Operator Actions:** Asset approval (`POST /v1/ot/assets/approve`), Conduit review (`POST /v1/ot/conduits/review`), Zone assignment (`POST /v1/ot/zones/assign`), Incident transition (`POST /v1/ot/incidents/transition`).
- **Verification:** `npm.cmd run build` (`104ms`), `npm.cmd run lint` (`0` errors, `1` warning), `npm.cmd test` (`3/3` PASS), plus backend route-level tests `TestOTContextRoutes_AuthPermissionsAndTenantIsolation`, `TestOTContextWriteRoutes_ApprovalAuditAndIsolation`, `TestCorrelationRiskRoutes_AuthAndTenantIsolation`.
