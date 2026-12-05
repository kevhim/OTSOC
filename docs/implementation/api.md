# RedCyberFox API Documentation

## Endpoints

### `POST /v1/ingest`
Ingests a single canonical event.

**Request Body:** JSON object representing `CanonicalEvent`.
**Response:** `202 Accepted` after Valkey accepts the event. `400 Bad Request` on invalid event, malformed JSON, or trailing JSON. `413 Request Entity Too Large` when the request body exceeds 1 MiB.

The API currently trusts the tenant ID in the query string and event body; it is **not authenticated**. Deploy only on trusted local networks for development until authenticated tenant authorization is added.

### `POST /v1/scan-statuses`
Persists a device-scoped batch (`1..100` items, `<= 1 MiB` total request body) of durable detection scan statuses (`DurableScanStatus`).
- **Approved Per-Status Payload Bounds (No Silent Truncation):** Max `128` errors (`<= 8 KiB` UTF-8 item, `<= 64 KiB` aggregate error text), max `16` partial reasons (`<= 256` bytes/item, `<= 4 KiB` aggregate partial-reason text), and max `128 KiB` (`131,072` bytes) canonical serialized JSON per status. Exceeding any bound is rejected with explicit validation error detail rather than truncated.
- **Synchronous mode (default server API):** Returns `200 OK` (or `409 Conflict` / `400 Bad Request` for all-conflicted/rejected batches) with `db_committed: true` and `committed_status_ids` strictly **after** PostgreSQL `tx.Commit()`.
- **Async queue mode (when Valkey producer is wired):** Returns `202 Accepted` with `db_committed: false, queued: true`; clients MUST **not** acknowledge local status rows on HTTP `202` and must confirm commitment via `POST /v1/scan-statuses/receipts`.

### `POST /v1/scan-statuses/receipts`
Queries PostgreSQL (`detection_scan_statuses`) for exact committed `(tenant_id, device_id, status_id, payload_sha256)` matches without leaking existence or payload hashes across tenants or devices.

> [!WARNING]
> **Trusted-Network-Only Until Phase 9 PKI (`mTLS`):**
> `POST /v1/scan-statuses` and `POST /v1/scan-statuses/receipts` have **no cryptographic client or device authentication** in Phase 4 (`prompts/10_SECURITY_HARDENING.md` schedules `step-ca` / per-device `mTLS` certificates for Phase 9). Matching URL `?tenant_id=`, body `device_id`, and PostgreSQL `WHERE tenant_id = $1 AND device_id = $2` provides **storage/query scoping only — NOT authentication**. Any caller reachable on the network can supply arbitrary `tenant_id` / `device_id` values.
>
> **Required Pre-Phase-9 Deployment Controls:**
> - Bind API (`:8081`), PostgreSQL (`:5433`), and Valkey (`:6379`) to loopback or an isolated management/OT-SOC VLAN, protected by host firewall / ACLs restricting `:8081` strictly to authorized endpoint hosts (or a TLS/`mTLS`-terminating reverse proxy/WireGuard tunnel).
> - Never expose `:8081` directly to untrusted networks or share unauthenticated access across mutually untrusted tenants.

### `GET /v1/events`
Returns recent events.

**Query Parameters:**
- `tenant_id` (required): The tenant ID to scope the read to (**DEVELOPMENT ONLY**, not for production authorization).

**Response:** `200 OK` with JSON array of events.

### `GET /v1/alerts`
Returns recent alerts.

**Query Parameters:**
- `tenant_id` (required): The tenant ID to scope the read to (**DEVELOPMENT ONLY**, not for production authorization).

**Response:** `200 OK` with JSON array of alerts.

### Dashboard reverse proxy
The dashboard uses same-origin `/v1/*` calls. Vite proxies them locally to `127.0.0.1:8081`. Production hosting must route `/v1/*` to the API on the dashboard's origin and enforce authentication/authorization before accepting external traffic.
