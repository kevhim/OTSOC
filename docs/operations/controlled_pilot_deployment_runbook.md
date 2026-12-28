# Controlled Pilot Deployment Runbook

## 1. Pre-Deployment & Installation
1. Verify isolated non-production OT mirror/SPAN or lab network (`internal: true`, passive-only).
2. Provision dedicated PostgreSQL, Valkey (optional for worker inbox), and OIDC IdP (separate from `otsoc-dev`).
3. Apply `server/migrations/001_*.sql`..`012_*.sql`.
4. Provision pilot agent in `agents` and `agent_certificates` (`sha256_fingerprint`, `ACTIVE`).

## 2. Startup & Verification
1. Start API (`API_ADDR`, `API_TLS_*`, `API_OIDC_*`, `API_OIDC_AUDIENCE=otsoc-api`, `DATABASE_URL`).
2. Verify `GET /health` (`200 OK`) and `GET /readyz` (`200 {"status":"ready","db":"ok"}`).
3. Start Worker (`DATABASE_URL`).
4. Start OTSensor (`OTSENSOR_ID`, `OTSENSOR_DATA_DIR`, `OTSENSOR_INGEST_URL` base URL without `/v1/ingest`, `OTSENSOR_TLS_*`).

## 3. Phased Pilot Execution Plan
- **Phase A–B:** Pre-deployment verification & isolated deployment.
- **Phase C–D:** Sensor connectivity, telemetry ingestion, and Dashboard OIDC verification.
- **Phase E–F:** Controlled observation & incident/recovery dry-run.
- **Phase G–H:** Pilot evaluation & closure.
