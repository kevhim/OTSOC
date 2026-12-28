# Controlled Pilot Incident Response Procedure

## 1. Roles & Responsibilities (Assignments: PENDING)
- **Pilot Owner:** `PENDING`
- **OT / Site Owner:** `PENDING`
- **SOC Operator:** `PENDING`
- **Platform / DB Administrator:** `PENDING`
- **Security / Escalation Contact:** `PENDING`

*Note: RedCyberFox is a passive monitoring system, not an automatic safety or control authority.*

## 2. Incident Procedures
- **API / PostgreSQL / Worker Outage:** Check `/health` and `/readyz`, inspect `ingestion_inbox` (`state`, `failure_reason`), preserve logs before restart.
- **OTSensor SQLite Backlog / Storage Pressure:** Inspect `sensor.db` `events` (`PENDING`, `attempt_count`) and disk usage; verify `OTSENSOR_INGEST_URL` base URL.
- **mTLS / Credential Compromise:** Revoke certificate in `agent_certificates` (`status = 'REVOKED'`), rotate cert, and escalate to Security Contact.
- **Keycloak / IdP Outage:** Existing valid JWTs continue validating via cached JWKS until expiry; restore IdP for new logins.
- **Unexpected OT Impact:** Immediately stop OTSensor, preserve `sensor.db` and logs, and notify OT/Site Owner.
