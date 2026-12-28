# Phase 12 — P12.1 Failure-Injection & Recovery Matrix

## 1. Environment Isolation
- **Temporary Compose Project:** `otsoc_p12_test` (`scratch/p12_test/docker-compose.p12.yml`)
  - `otsoc_p12_postgres` (`127.0.0.1:5434`, `p12test`), `otsoc_p12_valkey` (`127.0.0.1:6380`), `otsoc_p12_keycloak` (`127.0.0.1:8081`).
  - All 12 migrations (`001`–`012`) applied (`25` tables).
- **Persistent Development Resources Untouched:** `redcyberfox_postgres` (`5433`), `redcyberfox_valkey` (`6379`), `otsoc_keycloak_dev` (`8080`), `otsoc_lab_*`.

## 2. Failure-Injection Matrix

| Test ID | Component | Failure Injected | Status | Evidence |
| :--- | :--- | :--- | :--- | :--- |
| `FI-01` | OTSensor + API | API outage & recovery (in-process) | **PASS** | `TestDurability_APIOutageAndRecovery_NoDuplicates` (`0.03s`) |
| `FI-02` | OTSensor | Crash after SQLite write before checkpoint | **PASS** | `TestDurability_CrashAfterSQLiteBeforeCheckpoint_SafeReplay` (`0.10s`) |
| `FI-03` | OTSensor | Queue-full backpressure & missing mTLS cert | **PASS** | `TestEndToEnd_MTLSForwarderAndBackpressure` (`0.21s`) |
| `FI-04` | OTSensor | Log rotation & partial-line reads | **PASS** | `TestStreamLogOnce_CheckpointsPartialRotationAndSQLite` (`0.11s`) |
| `FI-05` | Worker | Worker crash/lease recovery & contention | **PASS** (live PG) | `server/cmd/worker` `10/10` PASS (`1.890s`) on `otsoc_p12_postgres` (`TestGateA`, `TestGateB`, `TestGateC` `20/20` conserved, `TestProcessInboxItem_StaleLeaseRollsBackEventAndAlert_LivePostgres`) |
| `FI-06` | PostgreSQL | `otsoc_p12_postgres` stop/restore (`~3.8s`) | **PASS** | `errExit=1` while stopped; `/run/postgresql:5432 - accepting connections` restored |
| `FI-07` | Valkey | `otsoc_p12_valkey` stop/restore (`~2.7s`) | **PASS / N/A** | `errExit=1` while stopped; `PONG` restored; `TestRunWorkers_Orchestration_ValkeyIndependent_LivePostgres` PASS confirms worker inbox is Valkey-independent |
| `FI-08` | Intelligence | Lookup/enrichment & replay on `otsoc_p12_postgres` | **PASS** | `EnrichIntelligenceTx` & `ResolveOrCreateOTAssetTx` fixed; `TestEnrichIntelligenceTx_MatchExpiryIdempotencyAndIsolation` PASS (`0.06s`); `TestCorrelateAndAssessRiskTx_*` `4/4` PASS (`0.466s`); `server/internal/db` PASS (`1.909s`) |
| `FI-09` | Keycloak | `otsoc_p12_keycloak` stop/restore & protected-route auth | **PASS** | `oidc_verifier.go` fixed for array `aud`; `GET /v1/ot/assets` + `POST /v1/ot/assets/approve`: `200, 401, 401, 403` before, during (cached JWKS), and after outage |
| `FI-10` | Live OTSensor + API | Live `otsensor_p12.exe` SQLite buffering & replay (`run_04`) | **PASS** | `flow_id=1001` (`5e172603-8929-5110-bde0-f5597b487bdd`) baseline + `flow_id=1002` (`9c11d750-1fdc-51d1-b070-35845b84f851`) buffered in `sensor.db` (`PENDING`, `attempt_count=1`) during API outage and replayed to `ingestion_inbox` (`completed`) & `events` after API restart; `0` pending, `0` duplicates |
| `P12.1-D` | PostgreSQL | Isolated `pg_dump -Fc` / `pg_restore --exit-on-error` drill | **PASS** | `PostgreSQL 16.16` (`otsoc_p12d_restore_pg`, `127.0.0.1:5435`): migrations `001`–`012` (`25` tables), `2` synthetic tenant `agents` rows (`p12-restore-qualification`, `p12-restore-tenant-b`), `pg_dump -Fc --no-owner --no-acl` (`66,991` bytes, SHA-256 `310b6a1409748d8be1cc1ee0756e37a8674f58f7bde5d8ea79c827b0885195e9`, `150` TOC entries), `pg_restore --exit-on-error` to `otsoc_restored` (`25` tables, `2/2` rows reconciled), `TestOTContextEngine_LivePostgres` PASS (`0.07s`) |
| `P12.1-D2` | PostgreSQL | Supplementary populated multi-tenant `pg_dump -Fc` / `pg_restore --exit-on-error` drill | **PASS** | `PostgreSQL 16.16` (`otsoc_p12d2_restore_pg`, `127.0.0.1:5436`): migrations `001`–`012`; populated `agents=2`, `agent_certificates=2`, `ingestion_inbox=2` (`completed` + `pending`), `events=2` (`p12d2-tenant-a`, `p12d2-tenant-b`), `ot_intelligence_indicators=1`; `pg_dump -Fc --no-owner --no-acl` (`67,178` bytes, SHA-256 `0ad3a8da2d760a6a53a144e5d2adb137628cbc97635603a0c5d129d49b281324`), `pg_restore --exit-on-error` to `otsoc_d2_restored`, all 5 table counts reconciled identically, `TestEnrichIntelligenceTx_MatchExpiryIdempotencyAndIsolation` PASS (`0.04s`) |

### P12.1-D Scope & Evidence Limitations
- **Populated vs. Empty Tables:** Only `agents` (`2` synthetic rows) was populated before `pg_dump`; earlier fixture inserts for `agent_certificates`, `operator_identities`, `ingestion_inbox`, `events`, and `ot_intelligence_indicators` exited with code 1 due to column-name mismatches (`site_id`/`hostname`, `fingerprint_sha256`, `tenant_id`, `payload`/`raw_payload`). Thus `23` of `25` restored tables were empty.
- **Application Test Scope:** `TestOTContextEngine_LivePostgres` verified schema/application compatibility against `otsoc_restored` rather than exercising restored fixture rows. Full populated-database disaster-recovery qualification remains a separate supplementary test if required.
