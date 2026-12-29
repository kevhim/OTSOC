-- RedCyberFox / P2 Cyber OT SOC — GATE-07 Stage 3.1 Ownership Reconciliation
-- Explicitly allowlisted adoption of existing migration-created tables (001-012)
-- to otsoc_migrator_role. No blanket REASSIGN OWNED BY root.

DO $$
DECLARE
  tbl text;
  app_tables text[] := ARRAY[
    'events',
    'alerts',
    'agent_ingest_watermarks',
    'agent_stream_generations',
    'detection_scan_statuses',
    'scan_status_conflicts',
    'ingestion_inbox',
    'server_event_dlq',
    'stream_generation_conflicts',
    'quarantined_conflict_events',
    'agents',
    'agent_certificates',
    'operators',
    'operator_identities',
    'operator_tenants',
    'ot_context_versions',
    'ot_assets',
    'ot_asset_observations',
    'ot_zones',
    'ot_zone_assignments',
    'ot_conduits',
    'ot_modbus_transactions',
    'ot_operator_audit',
    'ot_incidents',
    'ot_risk_assessments',
    'ot_intelligence_indicators',
    'ot_intelligence_matches'
  ];
BEGIN
  FOREACH tbl IN ARRAY app_tables LOOP
    IF to_regclass('public.' || tbl) IS NOT NULL THEN
      EXECUTE format('ALTER TABLE public.%I OWNER TO otsoc_migrator_role', tbl);
    END IF;
  END LOOP;
END $$;
