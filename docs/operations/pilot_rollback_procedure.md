# Controlled Pilot Rollback Procedure

## 1. Stop / Suspension Criteria
- Any unexpected impact on OT mirror/SPAN or host resources.
- Suspected credential/certificate compromise or cross-tenant data exposure.
- Unbounded SQLite disk growth or unrecoverable database corruption.

## 2. Safe Rollback Steps
1. Stop `otsensor` process (preserves `sensor.db` and `*.cp.json` checkpoints).
2. Stop `api` and `worker` processes.
3. Stop pilot Compose containers using `docker compose stop` (**never** `down -v` before evidence is archived).
4. Revoke compromised certificates in `agent_certificates` (`status = 'REVOKED'`) if applicable.
5. **Never** modify PLC configuration, OT network controls, or delete incident evidence.
