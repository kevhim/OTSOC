# RedCyberFox / P2 Cyber OT SOC — Operational Health Runbook

## A. Service Inventory
| Service | Purpose | Dependencies | Health / Readiness |
| :--- | :--- | :--- | :--- |
| **API (`server/cmd/api`)** | mTLS ingestion (`/v1/ingest`), OIDC operator APIs (`/v1/ot/*`, `/v1/search`) | PostgreSQL, OIDC JWKS (cached) | `GET /health` (liveness `200 OK`), `GET /readyz` (DB ping `200`/`503`) |
| **Worker (`server/cmd/worker`)** | Claims `ingestion_inbox`, persists `events`, runs OT Context, Correlation/Risk, Intelligence | PostgreSQL (Valkey-independent inbox) | Process liveness + `ingestion_inbox` pending/failed counts |
| **OTSensor (`agent/cmd/otsensor`)** | Tails Zeek/Suricata logs, buffers in SQLite (`sensor.db`), forwards via mTLS | API (`/v1/ingest`), local SQLite | `SensorMetrics` snapshot on shutdown, `sensor.db` `events` `PENDING` count, `*.cp.json` offsets |
| **PostgreSQL** | Canonical `events`, `ingestion_inbox`, `ot_*` tables | Docker volume | `pg_isready`, `SELECT 1` |
| **Valkey** | Optional pub/sub notification | Docker volume | `valkey-cli ping` (`PONG`) |
| **Keycloak** | OIDC IdP & JWKS | Docker | `GET /realms/<realm>/.well-known/openid-configuration` |
| **Dashboard (`dashboard/`)** | Operator UI | API, Keycloak | Vite/static HTTP `200`, API `401`/`403` error banners |

## B. Startup Procedure (Dependency Order)
1. Start PostgreSQL, Valkey, Keycloak (`docker compose ... up -d --wait`).
2. Apply migrations (`server/migrations/001_*.sql`..`012_*.sql`).
3. Start API (`API_ADDR`, `API_TLS_*`, `API_OIDC_*`, `DATABASE_URL`).
4. Verify `GET /health` (`200 OK`) and `GET /readyz` (`200 {"status":"ready","db":"ok"}`).
5. Start Worker (`DATABASE_URL`).
6. Start OTSensor (`OTSENSOR_ID`, `OTSENSOR_DATA_DIR`, `OTSENSOR_INGEST_URL` base URL without `/v1/ingest`, `OTSENSOR_TLS_*`).

## C. Normal Health Check (PowerShell)
```powershell
# PostgreSQL & Valkey
docker exec <pg_container> pg_isready -U <user> -d <db>
docker exec <valkey_container> valkey-cli ping

# Pending inbox & sensor SQLite backlog
docker exec <pg_container> psql -U <user> -d <db> -c "SELECT state, count(*) FROM ingestion_inbox GROUP BY state;"
```

## D–H. Troubleshooting Quick Reference
- **API `503` on `/readyz`:** PostgreSQL unreachable; check `pg_isready` and `DATABASE_URL`.
- **API `401` on `/v1/ot/*`:** Verify `API_OIDC_ISSUER`, `API_OIDC_AUDIENCE=otsoc-api`, `API_OIDC_JWKS_URL`, and `operator_identities` mapping.
- **Worker backlog growing:** Check worker process liveness and `ingestion_inbox` `failure_reason`.
- **OTSensor `PENDING` rows in `sensor.db`:** Verify API listener is up and `OTSENSOR_INGEST_URL` is the **base URL** (without `/v1/ingest`); `forwarder.go` retries automatically every `5s`.
- **Keycloak outage:** Already-issued valid JWTs continue validating via cached JWKS until expiry; new logins fail until Keycloak is restored.

## I–J. Incident Recovery & Safe Shutdown
1. Capture logs, `sensor.db`, and `ingestion_inbox` state before restarting services.
2. Stop OTSensor -> API -> Worker -> Compose containers (`docker compose stop`, **never** `down -v` when preserving evidence).
