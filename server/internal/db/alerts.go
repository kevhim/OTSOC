package db

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"redcyberfox/pkg/events"
)

// InsertPhase1AlertTx inserts a Phase-1 alert for CRITICAL or FATAL events within tx.
// It returns true if a new alert row was inserted, or false if the severity does not
// trigger an alert or an alert for (tenant_id, event_id) already exists.
func InsertPhase1AlertTx(ctx context.Context, tx pgx.Tx, ev *events.CanonicalEvent) (bool, error) {
	if ev == nil {
		return false, fmt.Errorf("insert phase-1 alert: nil event")
	}
	if ev.Severity != "CRITICAL" && ev.Severity != "FATAL" {
		return false, nil
	}

	alertID := uuid.New().String()
	tag, err := tx.Exec(ctx, `
		INSERT INTO alerts (alert_id, event_id, tenant_id, severity, description, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (tenant_id, event_id) DO NOTHING
	`,
		alertID, ev.EventID, ev.TenantID, ev.Severity,
		fmt.Sprintf("Phase-1 Alert triggered by %s event from %s", ev.Severity, ev.Source),
		time.Now().UTC(),
	)
	if err != nil {
		return false, fmt.Errorf("failed to insert phase-1 alert for tenant %s event %s: %w", ev.TenantID, ev.EventID, err)
	}
	return tag.RowsAffected() > 0, nil
}
