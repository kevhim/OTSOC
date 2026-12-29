-- RedCyberFox / P2 Cyber OT SOC — GATE-07 Stage 3.1 Pre-Migration Bootstrap
-- Idempotent NOLOGIN privilege roles and schema/default-ACL hardening.
-- No passwords or login principals are created here.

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
GRANT USAGE, CREATE ON SCHEMA public TO otsoc_migrator_role;
GRANT USAGE ON SCHEMA public TO otsoc_api_role, otsoc_worker_role;

-- Fail-closed default privileges for future objects created by otsoc_migrator_role
ALTER DEFAULT PRIVILEGES FOR ROLE otsoc_migrator_role IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE otsoc_migrator_role IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC;
