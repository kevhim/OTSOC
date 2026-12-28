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
GRANT SELECT ON TABLE agents, agent_certificates, operators, operator_identities, operator_tenants, ingestion_inbox, events, alerts, ot_context_versions, ot_assets, ot_asset_observations, ot_zones, ot_zone_assignments, ot_conduits, ot_modbus_transactions, ot_incidents, ot_risk_assessments, ot_intelligence_indicators, ot_intelligence_matches, ot_operator_audit, detection_scan_statuses, scan_status_conflicts, stream_generation_conflicts, quarantined_conflict_events TO otsoc_api_role;
GRANT INSERT ON TABLE ingestion_inbox, detection_scan_statuses, scan_status_conflicts, ot_operator_audit TO otsoc_api_role;
GRANT UPDATE ON TABLE ot_assets, ot_conduits, ot_zone_assignments, ot_incidents, detection_scan_statuses TO otsoc_api_role;
GRANT USAGE, SELECT ON SEQUENCE ingestion_inbox_id_seq TO otsoc_api_role;

-- Worker runtime least-privilege grants (no DDL, no operator_identities/operators write)
GRANT SELECT, UPDATE ON TABLE ingestion_inbox TO otsoc_worker_role;
GRANT SELECT, INSERT ON TABLE events, alerts, server_event_dlq, detection_scan_statuses, stream_generation_conflicts, quarantined_conflict_events TO otsoc_worker_role;
GRANT INSERT ON TABLE scan_status_conflicts TO otsoc_worker_role;
GRANT SELECT, INSERT, UPDATE ON TABLE ot_context_versions, ot_assets, ot_asset_observations, ot_zones, ot_zone_assignments, ot_conduits, ot_modbus_transactions, ot_incidents, ot_risk_assessments, ot_intelligence_indicators, ot_intelligence_matches TO otsoc_worker_role;
GRANT USAGE, SELECT ON SEQUENCE server_event_dlq_id_seq TO otsoc_worker_role;
