# Phase 12 — GATE-07 Least-Privilege Database Role Qualification

**Branch:** `phase12/gate-05-07-implementation`  
**PostgreSQL:** `PostgreSQL 16-alpine` (disposable qualification)

## 1. Role Architecture & Provisioning
- `otsoc_migrator_role` (`NOLOGIN`): receives `USAGE, CREATE` on schema `public` from `001_least_privilege_roles.sql`. **Note:** CI currently applies `server/migrations/*.sql` as `root`; migrator-owned object lifecycle and default privileges remain **NOT YET QUALIFIED**.
- `otsoc_api_role` (`NOLOGIN`): `USAGE` on `public` (no `CREATE`), `SELECT` on operational/OT/intelligence/audit/registry tables, `INSERT` on `ingestion_inbox`, `detection_scan_statuses`, `scan_status_conflicts`, `ot_operator_audit`, `UPDATE` on `ot_assets`, `ot_conduits`, `ot_zone_assignments`, `ot_incidents`, `detection_scan_statuses`, `USAGE, SELECT` on `ingestion_inbox_id_seq`.
- `otsoc_worker_role` (`NOLOGIN`): `USAGE` on `public` (no `CREATE`, no `operators`/`operator_identities` write), `SELECT, UPDATE` on `ingestion_inbox`, `SELECT, INSERT` on `events`, `alerts`, `server_event_dlq`, `detection_scan_statuses`, `stream_generation_conflicts`, `quarantined_conflict_events`, `INSERT` on `scan_status_conflicts`, `SELECT, INSERT, UPDATE` on OT context/intelligence/risk tables, `USAGE, SELECT` on `server_event_dlq_id_seq`.

## 2. Runtime Identity Verification & Allowlist Policy
- `config.VerifyDatabaseIdentity` (`server/internal/config/config.go`) enforces `session_user == current_user`, rejects `rolsuper`, `rolcreatedb`, `rolcreaterole`, `rolreplication`, `rolbypassrls`, enforces `USAGE` on the expected runtime role and `MEMBER = false` on the opposite/migrator roles, enforces a complete `pg_roles` allowlist (rejecting any unexpected direct/transitive `MEMBER`, including custom roles, `pg_database_owner`, and predefined roles such as `pg_monitor`), and requires direct `pg_auth_members` options `INHERIT = true, SET = false, ADMIN = false`.
- Wired into `server/cmd/api/main.go` and `server/cmd/worker/main.go`.
- **Migration Ownership Note:** Current CI still applies `server/migrations/*.sql` as `root` before `GATE-07 Least-Privilege Identity Qualification`; `otsoc_migrator_role` object-ownership lifecycle is **NOT YET QUALIFIED**.

## 3. Qualification Results
- **CI Run #120 (`52376216495`, commit `dee64bfde03c32cedcc6090cc3da961f1f73e0be`, `PostgreSQL 16-alpine`):** **PASS** (`GATE-07 Least-Privilege Identity Qualification` step 12 `success` with `GATE07_CI=true` and all 10 live PostgreSQL DSNs; full workflow `completed / success` — https://github.com/kevhim/OTSOC/actions/runs/52376216495).
- Disposable PostgreSQL positive/negative privilege tests (`otsoc_api_login`, `otsoc_worker_login`): **PASS** (API `SELECT ingestion_inbox` allowed, `CREATE TABLE` & `SELECT server_event_dlq` denied; Worker `SELECT detection_scan_statuses` allowed, `CREATE TABLE` & `SELECT operator_identities` denied).
- `TestVerifyDatabaseIdentity_DisabledAndNilPool`: **PASS**.

## 4. Remaining External Deployment Prerequisites
- Provisioning `otsoc_api_login`, `otsoc_worker_login`, and `otsoc_migrator_login` with secret-managed credentials in the target pilot PostgreSQL instance (`GATE-07` remains **EXTERNAL BLOCKED** until deployed).

## 5. Ten-Identity Live PostgreSQL 16 Coverage Matrix
| Login Identity | Expected Role | Direct Options (`INHERIT,SET,ADMIN`) | Additional Graph | Effective `USAGE,MEMBER,SET` | Verifier Outcome |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `otsoc_api_login` | `otsoc_api_role` | `true, false, false` | None | `true, true, false` | **PASS** |
| `otsoc_worker_login` | `otsoc_worker_role` | `true, false, false` | None | `true, true, false` | **PASS** |
| `otsoc_api_noninherit_worker` | `otsoc_api_role` | `true, false, false` | `otsoc_worker_role` (`false,false,false`) | Worker: `false, true, false` | **REJECT** (`otsoc_worker_role`) |
| `otsoc_worker_noninherit_api` | `otsoc_worker_role` | `true, false, false` | `otsoc_api_role` (`false,false,false`) | API: `false, true, false` | **REJECT** (`otsoc_api_role`) |
| `otsoc_api_custom_probe` | `otsoc_api_role` | `true, false, false` | `otsoc_custom_direct` (`false,false,true`), `otsoc_custom_mid` -> `otsoc_custom_leaf` (`false,false,false`) | Custom: `false, true, false` | **REJECT** (`otsoc_custom_*`) |
| `otsoc_worker_predef_probe` | `otsoc_worker_role` | `true, false, false` | `pg_monitor` (`false,false,false`) -> `pg_read_all_stats` (`true,true,false`) | `pg_monitor`/`pg_read_all_stats`: `false, true, false` | **REJECT** (`pg_monitor`) |
| `otsoc_api_owner_probe` | `otsoc_api_role` | `true, false, false` | Implicit `pg_database_owner` on `otsoc_gate07_owner_probe` | `pg_database_owner`: `true, true, ...` | **REJECT** (`pg_database_owner`) |
| `otsoc_api_set_true` | `otsoc_api_role` | `true, true, false` | None | `true, true, true` | **REJECT** (`INHERIT=true SET=false ADMIN=false`) |
| `otsoc_api_admin_true` | `otsoc_api_role` | `true, false, true` | None | `true, true, false` | **REJECT** (`INHERIT=true SET=false ADMIN=false`) |
| `otsoc_api_noinherit` | `otsoc_api_role` | `false, false, false` | None | `false, true, false` | **REJECT** (`INHERIT=true SET=false ADMIN=false`) |
