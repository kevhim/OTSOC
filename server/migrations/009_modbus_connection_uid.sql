-- Phase 6 P6-B: Add connection_uid (Zeek uid) to ot_modbus_transactions for
-- connection-safe request/response correlation between the same two assets.
ALTER TABLE ot_modbus_transactions
    ADD COLUMN IF NOT EXISTS connection_uid TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_ot_modbus_tx_conn_corr
    ON ot_modbus_transactions (tenant_id, tx_id, unit_id, connection_uid, match_status);
