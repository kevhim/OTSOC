# Phase 12 — GATE-07 Least-Privilege Database Role Qualification

**Branch:** `phase12/gate-05-07-implementation`  
**PostgreSQL:** `PostgreSQL 16-alpine` (disposable qualification)

## 1. Role Architecture & Provisioning
- `otsoc_migrator_role` (`NOLOGIN`): `USAGE, CREATE` on schema `public`; owns/applies migrations `001`–`012`.
- `otsoc_api_role` (`NOLOGIN`): `USAGE` on `public` (no `CREATE`), `SELECT` on operational/OT/intelligence/audit/registry tables, `INSERT` on `ingestion_inbox`, `detection_scan_statuses`, `scan_status_conflicts`, `ot_operator_audit`, `UPDATE` on `ot_assets`, `ot_conduits`, `ot_zone_assignments`, `ot_incidents`, `detection_scan_statuses`, `USAGE, SELECT` on `ingestion_inbox_id_seq`.
- `otsoc_worker_role` (`NOLOGIN`): `USAGE` on `public` (no `CREATE`, no `operators`/`operator_identities` write), `SELECT, UPDATE` on `ingestion_inbox`, `SELECT, INSERT` on `events`, `alerts`, `server_event_dlq`, `detection_scan_statuses`, `stream_generation_conflicts`, `quarantined_conflict_events`, `INSERT` on `scan_status_conflicts`, `SELECT, INSERT, UPDATE` on OT context/intelligence/risk tables, `USAGE, SELECT` on `server_event_dlq_id_seq`.

## 2. Runtime Identity Verification
- `config.VerifyDatabaseIdentity` (`server/internal/config/config.go`) enforces `session_user == current_user`, rejects `rolsuper`, `rolcreatedb`, `rolcreaterole`, `rolreplication`, `rolbypassrls`, rejects dangerous predefined PostgreSQL roles (`pg_read_all_data`, `pg_write_all_data`, `pg_read_server_files`, `pg_write_server_files`, `pg_execute_server_program`, `pg_monitor`, `pg_signal_backend`), and enforces exclusive `otsoc_api_role` / `otsoc_worker_role` membership when `DATABASE_ROLE_SEPARATION_REQUIRED=true`.
- Wired into `server/cmd/api/main.go` and `server/cmd/worker/main.go`.

## 3. Qualification Results
- Disposable PostgreSQL positive/negative privilege tests (`otsoc_api_login`, `otsoc_worker_login`): **PASS** (API `SELECT ingestion_inbox` allowed, `CREATE TABLE` & `SELECT server_event_dlq` denied; Worker `SELECT detection_scan_statuses` allowed, `CREATE TABLE` & `SELECT operator_identities` denied).
- `TestVerifyDatabaseIdentity_DisabledAndNilPool`: **PASS**.

## 4. Remaining External Deployment Prerequisites
- Provisioning `otsoc_api_login`, `otsoc_worker_login`, and `otsoc_migrator_login` with secret-managed credentials in the target pilot PostgreSQL instance (`GATE-07` remains **EXTERNAL BLOCKED** until deployed).
