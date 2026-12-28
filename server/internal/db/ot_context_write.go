package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrOTResourceNotFound  = errors.New("ot resource not found")
	ErrOTInvalidTransition = errors.New("invalid ot state transition")
)

type OTOperatorAuditRecord struct {
	AuditID       string    `json:"audit_id"`
	TenantID      string    `json:"tenant_id"`
	OperatorID    string    `json:"operator_id"`
	ActionType    string    `json:"action_type"`
	ResourceType  string    `json:"resource_type"`
	ResourceID    string    `json:"resource_id"`
	PreviousState string    `json:"previous_state"`
	NewState      string    `json:"new_state"`
	Reason        string    `json:"reason"`
	CreatedAt     time.Time `json:"created_at"`
}

func validOTAssetType(t string) bool {
	switch strings.ToUpper(strings.TrimSpace(t)) {
	case "PLC", "HMI", "SCADA", "EWS", "RTU", "SENSOR", "GATEWAY", "UNKNOWN":
		return true
	default:
		return false
	}
}

func ApproveOTAssetClassification(ctx context.Context, pool *pgxpool.Pool, tenantID, operatorID, assetID, newType, reason string) error {
	newType = strings.ToUpper(strings.TrimSpace(newType))
	if !validOTAssetType(newType) || assetID == "" {
		return ErrOTInvalidTransition
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var prevType string
	err = tx.QueryRow(ctx, `SELECT asset_type FROM ot_assets WHERE tenant_id = $1 AND asset_id = $2 FOR UPDATE`, tenantID, assetID).Scan(&prevType)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOTResourceNotFound
	}
	if err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE ot_assets SET asset_type = $3, updated_at = NOW()
		WHERE tenant_id = $1 AND asset_id = $2
	`, tenantID, assetID, newType); err != nil {
		return err
	}

	if err := insertOTAuditTx(ctx, tx, tenantID, operatorID, "ASSET_CLASSIFICATION_APPROVE", "ot_asset", assetID, prevType, newType, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func ReviewOTConduit(ctx context.Context, pool *pgxpool.Pool, tenantID, operatorID, conduitID, decision, reason string) error {
	decision = strings.ToUpper(strings.TrimSpace(decision))
	if (decision != "APPROVED" && decision != "REJECTED") || conduitID == "" {
		return ErrOTInvalidTransition
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var prevStatus string
	err = tx.QueryRow(ctx, `SELECT authorization_status FROM ot_conduits WHERE tenant_id = $1 AND conduit_id = $2 FOR UPDATE`, tenantID, conduitID).Scan(&prevStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOTResourceNotFound
	}
	if err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE ot_conduits SET authorization_status = $3, updated_at = NOW()
		WHERE tenant_id = $1 AND conduit_id = $2
	`, tenantID, conduitID, decision); err != nil {
		return err
	}

	if err := insertOTAuditTx(ctx, tx, tenantID, operatorID, "CONDUIT_"+decision, "ot_conduit", conduitID, prevStatus, decision, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func AssignOTZone(ctx context.Context, pool *pgxpool.Pool, tenantID, operatorID, assetID, zoneID, reason string) error {
	if assetID == "" || zoneID == "" {
		return ErrOTInvalidTransition
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var exists int
	if err := tx.QueryRow(ctx, `SELECT 1 FROM ot_assets WHERE tenant_id = $1 AND asset_id = $2`, tenantID, assetID).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrOTResourceNotFound
		}
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT 1 FROM ot_zones WHERE tenant_id = $1 AND zone_id = $2`, tenantID, zoneID).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrOTResourceNotFound
		}
		return err
	}

	var prevZone string
	_ = tx.QueryRow(ctx, `SELECT zone_id FROM ot_zone_assignments WHERE tenant_id = $1 AND asset_id = $2`, tenantID, assetID).Scan(&prevZone)

	if _, err := tx.Exec(ctx, `
		INSERT INTO ot_zone_assignments (tenant_id, asset_id, zone_id, assignment_source, assignment_status, context_version)
		SELECT $1, $2, $3, 'ADMIN', 'ACTIVE', context_version FROM ot_context_versions LIMIT 1
		ON CONFLICT (tenant_id, asset_id, zone_id) DO UPDATE SET assignment_source = 'ADMIN', assignment_status = 'ACTIVE', updated_at = NOW()
	`, tenantID, assetID, zoneID); err != nil {
		return fmt.Errorf("assign ot zone: %w", err)
	}

	if err := insertOTAuditTx(ctx, tx, tenantID, operatorID, "ZONE_ASSIGN", "ot_zone_assignment", assetID, prevZone, zoneID, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func insertOTAuditTx(ctx context.Context, tx pgx.Tx, tenantID, operatorID, actionType, resourceType, resourceID, prevState, newState, reason string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO ot_operator_audit (audit_id, tenant_id, operator_id, action_type, resource_type, resource_id, previous_state, new_state, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, uuid.NewString(), tenantID, operatorID, actionType, resourceType, resourceID, prevState, newState, reason)
	return err
}

func ListOTOperatorAudit(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTOperatorAuditRecord, error) {
	rows, err := pool.Query(ctx, `
		SELECT audit_id, tenant_id, operator_id, action_type, resource_type, resource_id, previous_state, new_state, reason, created_at
		FROM ot_operator_audit
		WHERE tenant_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OTOperatorAuditRecord
	for rows.Next() {
		var r OTOperatorAuditRecord
		if err := rows.Scan(&r.AuditID, &r.TenantID, &r.OperatorID, &r.ActionType, &r.ResourceType, &r.ResourceID, &r.PreviousState, &r.NewState, &r.Reason, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
