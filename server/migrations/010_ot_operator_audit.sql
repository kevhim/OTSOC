-- Phase 7.4: Operator audit history for OT Context Engine write/approval workflows.
CREATE TABLE IF NOT EXISTS ot_operator_audit (
    audit_id       TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    operator_id    TEXT NOT NULL,
    action_type    TEXT NOT NULL,
    resource_type  TEXT NOT NULL,
    resource_id    TEXT NOT NULL,
    previous_state TEXT NOT NULL DEFAULT '',
    new_state      TEXT NOT NULL DEFAULT '',
    reason         TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, audit_id)
);

CREATE INDEX IF NOT EXISTS idx_ot_operator_audit_tenant_created
    ON ot_operator_audit (tenant_id, created_at DESC);
