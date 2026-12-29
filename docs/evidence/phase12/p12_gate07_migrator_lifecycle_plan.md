# Phase 12 — GATE-07 Stage 3.0: Migrator Ownership Lifecycle Plan

**Baseline Branch:** `phase12/gate-05-07-implementation`  
**Baseline Commit:** `cadcd550e4d20cc86959a4081dd2ab103eafac61` (CI Run `#125` `52470659572` — **SUCCESS**)  
**Scope:** Stage 3.0 Audit & Design Only (no source/migration/CI modifications).

---

## 1. Current-State Audit
- **CI Migration Identity:** `.github/workflows/ci.yml` (`Apply DB Migrations`) currently executes `server/migrations/001_*.sql`–`012_*.sql` as `root` (PostgreSQL superuser) **before** `deployments/postgres/001_least_privilege_roles.sql` is applied.
- **Role Creation Timing:** `otsoc_migrator_role`, `otsoc_api_role`, and `otsoc_worker_role` are created in `GATE-07 Least-Privilege Identity Qualification` after migrations have already run.
- **Current Object Ownership:** All `25` tables and associated sequences/indexes are currently owned by `root`, not `otsoc_migrator_role`.
- **Default Privileges:** None configured (`ALTER DEFAULT PRIVILEGES` is not yet used).
- **`server/migration_test.go`:** Runs against `DATABASE_URL` (administrative `root` in CI), not a separate `otsoc_migrator_login`.
- **Runtime Verifier:** `config.VerifyDatabaseIdentity` already rejects any `MEMBER` relationship with `otsoc_migrator_role` for both API and Worker logins.

---

## 2. Target Migrator Identity & Membership Model (PostgreSQL 16)
- **`otsoc_migrator_login`:** `LOGIN`, `NOSUPERUSER`, `NOCREATEDB`, `NOCREATEROLE`, `NOREPLICATION`, `NOBYPASSRLS`; no membership in `otsoc_api_role` or `otsoc_worker_role`.
- **`otsoc_migrator_role`:** `NOLOGIN`; `USAGE, CREATE` on schema `public`; intended owner of all migration-created tables, sequences, and indexes.
- **Membership Edge:**
  ```sql
  GRANT otsoc_migrator_role TO otsoc_migrator_login WITH INHERIT FALSE, SET TRUE, ADMIN FALSE;
  ```
- **Execution Semantics:** `session_user = otsoc_migrator_login`; controlled `SET ROLE otsoc_migrator_role;` sets `current_user = otsoc_migrator_role` so all DDL-created objects are owned by `otsoc_migrator_role` rather than `otsoc_migrator_login` or `root`.

---

## 3. Proposed CI & Deployment Execution Sequence (Stage 3.1)
1. **Bootstrap (Admin):** Create `otsoc_migrator_role`, `otsoc_api_role`, `otsoc_worker_role` (`NOLOGIN`), revoke `CREATE ON SCHEMA public FROM PUBLIC`, grant `USAGE, CREATE ON SCHEMA public TO otsoc_migrator_role`.
2. **Provision Logins (Admin):** Create `otsoc_migrator_login` (`INHERIT FALSE, SET TRUE, ADMIN FALSE` on `otsoc_migrator_role`), `otsoc_api_login`, and `otsoc_worker_login`.
3. **Execute Migrations (`otsoc_migrator_login`):** Connect as `otsoc_migrator_login`, execute `SET ROLE otsoc_migrator_role;`, and apply `server/migrations/001_*.sql`–`012_*.sql`.
4. **Apply Runtime Grants (Admin or `otsoc_migrator_role`):** Apply explicit table/sequence grants from `001_least_privilege_roles.sql` (no blanket `GRANT ALL` or broad `ALTER DEFAULT PRIVILEGES` that overgrants).
5. **Verify Ownership & ACLs:** Query `pg_tables` (`tableowner = 'otsoc_migrator_role'`), `pg_class` sequences (`relowner`), and negative runtime DDL/`SET ROLE otsoc_migrator_role` checks.

---

## 4. Qualification Evidence Matrix (For Stage 3.1)
| Test | Required Proof |
| :--- | :--- |
| Migrator login attributes | `rolsuper=false, rolcreatedb=false, rolcreaterole=false, rolreplication=false, rolbypassrls=false` |
| Role membership | `pg_auth_members`: `inherit_option=false, set_option=true, admin_option=false` |
| `SET ROLE` | `session_user='otsoc_migrator_login'`, `current_user='otsoc_migrator_role'` |
| Actual migrations | All 12 migrations (`001`–`012`) apply cleanly |
| Object ownership | `tableowner = 'otsoc_migrator_role'` across all `25` tables & sequences |
| Runtime isolation | API & Worker logins cannot `SET ROLE otsoc_migrator_role` or execute `DDL` |

---

## 5. Stage 3.0 Recommendation
- **Stage 3.1 GO:** Ready to implement bootstrap/grant split, `otsoc_migrator_login` migration execution, and ownership verification in CI.
- **Pilot Activation:** Remains **NO-GO** until `GATE-01`–`03`, `GATE-05`, `GATE-06`, `GATE-07`, and `GATE-09` are formally closed.
