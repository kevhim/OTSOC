-- RedCyberFox / P2 Cyber OT SOC — GATE-07 Least-Privilege PostgreSQL Roles
-- Idempotent NOLOGIN privilege roles; login principals and passwords are provisioned externally.

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'otsoc_migrator_role') THEN
    CREATE ROLE otsoc_migrator_role NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'otsoc_api_role') THEN
    CREATE ROLE otsoc_api_role NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'otsoc_worker_role') THEN
    CREATE ROLE otsoc_worker_role NOLOGIN;
  END IF;
END $$;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO otsoc_api_role, otsoc_worker_role;
GRANT USAGE, CREATE ON SCHEMA public TO otsoc_migrator_role;

-- API runtime least-privilege grants (no DDL)
GRANT SELECT ON TABLE agents, agent_certificates, operators, operator_identities, operator_tenants, events, alerts, ot_assets, ot_observations, ot_zones, ot_zone_assignments, ot_conduits, ot_modbus_transactions, ot_incidents, ot_risk_assessments, ot_intelligence_indicators, ot_intelligence_matches TO otsoc_api_role;
GRANT INSERT ON TABLE ingestion_inbox, ot_operator_audit TO otsoc_api_role;
GRANT UPDATE ON TABLE ot_assets, ot_incidents TO otsoc_api_role;
GRANT USAGE, SELECT ON SEQUENCE ingestion_inbox_id_seq TO otsoc_api_role;

-- Worker runtime least-privilege grants (no DDL, no operator_identities/operators write)
GRANT SELECT, UPDATE ON TABLE ingestion_inbox TO otsoc_worker_role;
GRANT SELECT, INSERT ON TABLE events, alerts, server_event_dlq TO otsoc_worker_role;
GRANT SELECT, INSERT, UPDATE ON TABLE ot_assets, ot_observations, ot_zones, ot_zone_assignments, ot_conduits, ot_modbus_transactions, ot_incidents, ot_risk_assessments, ot_intelligence_indicators, ot_intelligence_matches TO otsoc_worker_role;
