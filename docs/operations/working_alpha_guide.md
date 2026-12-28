# RedCyberFox Working Alpha — Operator Guide

## 1. Security & Scope Restrictions
- **Private Lab Only:** Run only in an approved, isolated environment using synthetic OT telemetry (`lab/`).
- **Do NOT** connect to production OT networks or expose the Alpha publicly.
- **Inherited Phase 9 Conditions:** `P9-F03` (production least-privilege DB role separation), `P9-F04` (manual mTLS cert rotation; DB-backed revocation at handshake/auth time), and local `govulncheck`/`pip-audit`/`trivy` unavailability.

## 2. Startup Sequence
1. **PostgreSQL & Valkey:** Start PostgreSQL (`127.0.0.1:5433`) and Valkey (`127.0.0.1:6379`). Apply migrations `server/migrations/001`–`011` with `psql -v ON_ERROR_STOP=1`.
2. **OT Lab & Passive Engines:**
   - `docker compose -f lab/docker-compose.yml up -d plc-sim hmi-sim scada-sim ews-sim`
   - `docker compose -f sensor/docker-compose.live.yml up -d zeek-live suricata-live`
3. **API & Worker:** Build and start `./server/cmd/api` and `./server/cmd/worker` with `.env.alpha` variables. Verify `GET /health` returns `200 OK`.
4. **OT Sensor:** Start `./agent/cmd/otsensor` with mTLS client certificate (`spiffe://redcyberfox/agent/otsensor-01`).
5. **Dashboard:** Run `cd dashboard && npm.cmd run build` (or `npm.cmd run dev` for local preview).

## 3. Synthetic Scenario Execution
- **Normal Read (`S5-N1`):** `docker exec otsoc_lab_hmi_sim python /app/scenarios_normal.py --scenario S5-N1`
- **Normal Maintenance Write (`S5-N3`):** `docker exec otsoc_lab_ews_sim python -c "import sys; sys.path.insert(0, '/app'); from scenarios_normal import run_s5_n3; print(run_s5_n3('172.28.10.10', 5020))"`

## 4. Shutdown
- Stop `otsensor`, `worker`, and `api` processes.
- Stop sensor and lab containers: `docker compose -f sensor/docker-compose.live.yml down` and `docker compose -f lab/docker-compose.yml down`.
