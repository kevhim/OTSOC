package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

var (
	ErrOperatorUnknown  = errors.New("operator not registered")
	ErrOperatorDisabled = errors.New("operator disabled")
)

const (
	PermEventsRead    = "events:read"
	PermAlertsRead    = "alerts:read"
	PermRetentionRead = "retention:read"
	PermAdminManage   = "admin:manage"
)

// OperatorPrincipal represents an authenticated human/service operator.
type OperatorPrincipal struct {
	OperatorID     string
	Issuer         string
	Subject        string
	Role           string
	Permissions    map[string]bool
	AllowedTenants map[string]bool
	IsGlobalAdmin  bool
}

func PermissionsForRole(role string, isGlobalAdmin bool) map[string]bool {
	perms := make(map[string]bool, 4)
	switch role {
	case "VIEWER":
		perms[PermEventsRead] = true
		perms[PermAlertsRead] = true
	case "SECURITY_OPERATOR":
		perms[PermEventsRead] = true
		perms[PermAlertsRead] = true
		perms[PermRetentionRead] = true
	case "ADMIN":
		perms[PermEventsRead] = true
		perms[PermAlertsRead] = true
		perms[PermRetentionRead] = true
		if isGlobalAdmin {
			perms[PermAdminManage] = true
		}
	}
	return perms
}

type OperatorRegistryStore struct {
	db *sql.DB
}

func NewOperatorRegistryStore(db *sql.DB) *OperatorRegistryStore {
	return &OperatorRegistryStore{db: db}
}

func (s *OperatorRegistryStore) RegisterOperator(ctx context.Context, operatorID, role string, isGlobalAdmin bool) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO operators (operator_id, status, role, is_global_admin)
		VALUES ($1, 'ACTIVE', $2, $3)
		ON CONFLICT (operator_id) DO UPDATE
		SET role = EXCLUDED.role, is_global_admin = EXCLUDED.is_global_admin, updated_at = NOW()
	`, operatorID, role, isGlobalAdmin)
	return err
}

func (s *OperatorRegistryStore) BindOperatorIdentity(ctx context.Context, operatorID, issuer, subject string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO operator_identities (operator_id, issuer, subject)
		VALUES ($1, $2, $3)
	`, operatorID, issuer, subject)
	return err
}

func (s *OperatorRegistryStore) GrantOperatorTenant(ctx context.Context, operatorID, tenantID string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO operator_tenants (operator_id, tenant_id)
		VALUES ($1, $2)
		ON CONFLICT (operator_id, tenant_id) DO NOTHING
	`, operatorID, tenantID)
	return err
}

func (s *OperatorRegistryStore) SetOperatorStatus(ctx context.Context, operatorID, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE operators SET status = $2, updated_at = NOW() WHERE operator_id = $1`, operatorID, status)
	return err
}

func (s *OperatorRegistryStore) ResolveOperator(ctx context.Context, issuer, subject string) (*OperatorPrincipal, error) {
	var opID, status, role string
	var isGlobal bool
	err := s.db.QueryRowContext(ctx, `
		SELECT o.operator_id, o.status, o.role, o.is_global_admin
		FROM operator_identities i
		JOIN operators o ON o.operator_id = i.operator_id
		WHERE i.issuer = $1 AND i.subject = $2
	`, issuer, subject).Scan(&opID, &status, &role, &isGlobal)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrOperatorUnknown
	}
	if err != nil {
		return nil, fmt.Errorf("resolve operator: %w", err)
	}
	if status != "ACTIVE" {
		return nil, ErrOperatorDisabled
	}

	rows, err := s.db.QueryContext(ctx, `SELECT tenant_id FROM operator_tenants WHERE operator_id = $1`, opID)
	if err != nil {
		return nil, fmt.Errorf("query operator_tenants: %w", err)
	}
	defer rows.Close()
	tenants := make(map[string]bool)
	for rows.Next() {
		var tid string
		if err := rows.Scan(&tid); err != nil {
			return nil, err
		}
		tenants[tid] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &OperatorPrincipal{
		OperatorID:     opID,
		Issuer:         issuer,
		Subject:        subject,
		Role:           role,
		Permissions:    PermissionsForRole(role, isGlobal),
		AllowedTenants: tenants,
		IsGlobalAdmin:  isGlobal,
	}, nil
}
