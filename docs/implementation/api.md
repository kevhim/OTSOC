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
> - **Default Listener:** `API_ADDR` defaults to `127.0.0.1:8081` (loopback only). Binding a LAN/management interface requires explicit operator configuration (e.g., `API_ADDR=<trusted-vlan-ip>:8081`).
> - Bind PostgreSQL (`:5433`), Valkey (`:6379`), and any operator-exposed API listener strictly to loopback or an isolated management/OT-SOC VLAN, protected by host firewall / ACLs restricting access to authorized endpoint hosts (or a TLS/`mTLS`-terminating reverse proxy/WireGuard tunnel).
> - Never expose `:8081` directly to untrusted networks or share unauthenticated access across mutually untrusted tenants. Loopback binding does **not** provide cryptographic authentication or `mTLS`.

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

### `GET /v1/retention/readiness`
Returns read-only Stage 1 PostgreSQL retention-readiness telemetry for one validated tenant (`db.CentralRetentionReadinessReport` via `Repository.InspectRetentionReadiness`). Strictly read-only: never configures, triggers, or executes retention, archival, conflict TTL, compaction, deletions, or schema migrations (no HTTP dry-run preview or POST configuration routes exist).

**Query Parameters:**
- `tenant_id` (required): Exact single tenant identifier (`1..128` characters matching `^[a-zA-Z0-9-]+$`), parsed strictly via `url.ParseQuery(r.URL.RawQuery)` within a `512`-byte raw query bound. Missing, empty, duplicated, malformed percent-escapes/semicolons, oversized query strings, or invalid tenant values are rejected with `400 Bad Request` and never fall back to a global/all-tenant query.

**Timeouts, Methods & Responses:**
- Allowed method: `GET` only (`405 Method Not Allowed` with `Allow: GET` for any other HTTP method).
- Query deadline: Derives an `8s` bounded `context.WithTimeout` from `r.Context()` (strictly below the server's `15s` `WriteTimeout`), honoring earlier incoming deadlines and client cancellation without falling back to `context.Background()`.
- Caching: Sets `Cache-Control: no-store` on all responses.
- `200 OK`: Sets `Content-Type: application/json` and returns deterministic `CentralRetentionReadinessReport` JSON bounded to `1 MiB` and scoped strictly to the requested `tenant_id`.
- `400 Bad Request`: Missing, malformed, duplicated, or invalid `tenant_id` / query syntax.
- `503 Service Unavailable`: Repository unavailable/typed-nil, query timeout, inspection failure, response exceeding `1 MiB`, or tenant-scope mismatch; returns a generic error message without leaking raw SQL errors, database connection strings, or stack traces.

> [!WARNING]
> **Trusted-Network-Only Until Phase 9 PKI (`mTLS`):**
> `API_ADDR` defaults to `127.0.0.1:8081` (loopback). An explicit trusted management/OT-SOC VLAN interface requires operator `API_ADDR` configuration.
> `GET /v1/retention/readiness` has **no cryptographic authentication or authorization** prior to Phase 9 (`step-ca` / `mTLS`). Neither loopback binding nor the `tenant_id` query parameter provides cryptographic client/tenant authentication — `tenant_id` enforces PostgreSQL data scoping only. Deploy only on isolated loopback or ACL/proxy-protected management VLANs, and never expose to untrusted networks.

### Dashboard reverse proxy
The dashboard uses same-origin `/v1/*` calls. Vite proxies them locally to `127.0.0.1:8081`. Production hosting must route `/v1/*` to the API on the dashboard's origin and enforce authentication/authorization before accepting external traffic.
