package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var (
	ErrCertUnregistered = errors.New("certificate not registered")
	ErrCertRevoked      = errors.New("certificate revoked")
	ErrCertExpired      = errors.New("certificate expired or not yet valid")
	ErrAgentDisabled    = errors.New("agent disabled")
)

// AgentPrincipal represents an authenticated agent bound to a server-derived tenant.
type AgentPrincipal struct {
	AgentID     string
	TenantID    string
	CertID      int64
	Fingerprint string
}

// AgentRegistryStore manages authoritative agent and certificate records in PostgreSQL.
type AgentRegistryStore struct {
	db *sql.DB
}

func NewAgentRegistryStore(db *sql.DB) *AgentRegistryStore {
	return &AgentRegistryStore{db: db}
}

func (s *AgentRegistryStore) RegisterAgent(ctx context.Context, agentID, tenantID string) error {
	if agentID == "" || tenantID == "" {
		return fmt.Errorf("agentID and tenantID must be non-empty")
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO agents (agent_id, tenant_id, status)
		VALUES ($1, $2, 'ACTIVE')
		ON CONFLICT (agent_id) DO UPDATE SET tenant_id = EXCLUDED.tenant_id, updated_at = NOW()
	`, agentID, tenantID)
	return err
}

func (s *AgentRegistryStore) SetAgentStatus(ctx context.Context, agentID, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET status = $2, updated_at = NOW() WHERE agent_id = $1`, agentID, status)
	return err
}

func (s *AgentRegistryStore) RegisterAgentCertificate(ctx context.Context, agentID, fingerprint, issuerDN, serial string, notBefore, notAfter time.Time) (int64, error) {
	var certID int64
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO agent_certificates (agent_id, sha256_fingerprint, issuer_dn, serial_number, not_before, not_after, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'ACTIVE')
		RETURNING cert_id
	`, agentID, fingerprint, issuerDN, serial, notBefore.UTC(), notAfter.UTC()).Scan(&certID)
	return certID, err
}

func (s *AgentRegistryStore) RevokeAgentCertificate(ctx context.Context, fingerprint, reason string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE agent_certificates
		SET status = 'REVOKED', revoked_at = NOW(), revocation_reason = $2
		WHERE sha256_fingerprint = $1 AND status != 'REVOKED'
	`, fingerprint, reason)
	return err
}

func (s *AgentRegistryStore) AuthenticateAgentCertificate(ctx context.Context, agentID, fingerprint string, now time.Time) (*AgentPrincipal, error) {
	var certID int64
	var tenantID, agentStatus, certStatus string
	var notBefore, notAfter time.Time
	err := s.db.QueryRowContext(ctx, `
		SELECT c.cert_id, a.tenant_id, a.status, c.status, c.not_before, c.not_after
		FROM agent_certificates c
		JOIN agents a ON a.agent_id = c.agent_id
		WHERE c.agent_id = $1 AND c.sha256_fingerprint = $2
	`, agentID, fingerprint).Scan(&certID, &tenantID, &agentStatus, &certStatus, &notBefore, &notAfter)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrCertUnregistered
	}
	if err != nil {
		return nil, fmt.Errorf("query agent certificate: %w", err)
	}
	if certStatus != "ACTIVE" {
		return nil, ErrCertRevoked
	}
	if now.Before(notBefore) || now.After(notAfter) {
		return nil, ErrCertExpired
	}
	if agentStatus != "ACTIVE" {
		return nil, ErrAgentDisabled
	}
	return &AgentPrincipal{
		AgentID:     agentID,
		TenantID:    tenantID,
		CertID:      certID,
		Fingerprint: fingerprint,
	}, nil
}
