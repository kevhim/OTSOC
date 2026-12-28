# Phase 7 — OT Context Engine Architecture & Readiness (P7.0)

- **Status:** **P7.0 COMPLETE / READY FOR P7.1**
- **Baseline:** Phase 6 (`P6.1`–`P6.2.4`) COMPLETE / QUALIFIED (`zeek/zeek:6.0` + `jasonish/suricata:7.0` + `agent/cmd/otsensor/` → `sensor.db` → mTLS `/v1/ingest` → `worker` → PostgreSQL `events`).

---

## 1. Architecture Decision: Server-Side Worker Enrichment
- **Enrichment point:** `server/cmd/worker/` (`ProcessInboxItem` / post-persist context stage) rather than `agent/cmd/otsensor/`, because cross-asset, zone/conduit, and administrative inventory state is centralized and tenant-scoped in PostgreSQL.
- **Immutability:** Raw `events` rows are never overwritten; derived context is stored in dedicated tenant-scoped tables with `context_version` and `evidence_event_id` provenance.

## 2. OT Asset Inventory Model
- **Types:** `PLC`, `RTU`, `HMI`, `SCADA_SERVER`, `EWS`, `INDUSTRIAL_GATEWAY`, `HISTORIAN`, `NETWORK_INFRA`, `UNKNOWN`.
- **Identity & Evidence:** Stable `asset_id` (UUID) per `(tenant_id, asset_id)`, separate from `agents(agent_id)`. Tracks `ip_addresses`, `mac_addresses`, `interfaces`, `observed_protocols`, `modbus_unit_ids`, `first_seen`, `last_seen`, `classification_source` (`PASSIVE_INFERRED` vs `ADMIN_VERIFIED`), `confidence` (`LOW`/`MEDIUM`/`HIGH`), and `evidence_refs`.
- **Safety rule:** Never merge assets solely by IP; never classify a device as `PLC` solely from TCP port 502/5020.

## 3. Zone & Conduit Context Model (IEC 62443-aligned)
- **Zones (`ot_zones`):** `zone_id`, `tenant_id`, `name`, `purpose`, `security_level`, `owner`, `config_source` (`ADMIN` vs `SUGGESTED`), `version`, `effective_from`.
- **Conduits (`ot_conduits`):** `conduit_id`, `tenant_id`, `src_zone_id`, `dst_zone_id`, `allowed_protocols`, `allowed_ports`, `directionality`, `approval_status` (`APPROVED` vs `OBSERVED_UNAPPROVED`), `version`.
- **Safety rule:** Observed communication never auto-approves a conduit; trust boundaries are never inferred from IP subnet alone.

## 4. Modbus Transaction Enrichment Contract
- **Fields:** `tx_id`, `protocol_id`, `unit_id`, `function_code`, `operation_class` (`READ`/`WRITE`/`DIAGNOSTIC`), `start_address`, `quantity`, `exception_code`, `match_status` (`REQUEST_ONLY`, `RESPONSE_ONLY`, `MATCHED`, `EXCEPTION`, `INCOMPLETE`, `MALFORMED`), `latency_ms`, `src_asset_id`, `dst_asset_id`, `evidence_event_id`.
- **Constraint:** No raw register/coil payload values retained unless explicitly required; incomplete/malformed MBAP frames are recorded as `INCOMPLETE`/`MALFORMED`, never silently dropped.

## 5. Proposed PostgreSQL Migration (`008_ot_context_engine.sql`)
- `ot_assets`, `ot_asset_observations`, `ot_zones`, `ot_zone_assignments`, `ot_conduits`, `ot_modbus_transactions`, `ot_context_versions` — all tenant-scoped with `(tenant_id, ...)` composite keys/indexes and FK references to `events(tenant_id, event_id)`.

## 6. Security & Passive-Only Boundaries
- Zero active scanning, PLC polling, packet injection, or inline IPS.
- Strict tenant isolation on all context tables and operator API routes (`/v1/ot/assets`, `/v1/ot/zones`, `/v1/ot/conduits`, `/v1/ot/modbus-transactions`).

## 7. Next Milestone: **P7.1 — OT Asset & Zone/Conduit Schema, Store & Passive Resolution**
- Implement migration `008_ot_context_engine.sql`, `server/internal/db/ot_context.go`, passive asset/zone/conduit resolution in `server/cmd/worker/`, and live PostgreSQL integration tests.
