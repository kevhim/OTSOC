package db

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestAgentRegistryStore_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL P4-AUTH-1 integration test")
	}

	ctx := context.Background()
	sqlDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer sqlDB.Close()
	if err := sqlDB.PingContext(ctx); err != nil {
		t.Fatalf("PingContext failed: %v", err)
	}

	migSQL, err := os.ReadFile(filepath.Join("..", "..", "migrations", "006_agent_certificate_registry.sql"))
	if err != nil {
		t.Fatalf("read migration 006 failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, string(migSQL)); err != nil {
		t.Fatalf("apply migration 006 failed: %v", err)
	}

	store := NewAgentRegistryStore(sqlDB)
	agentID := "test-agent-pg-auth-1"
	_, _ = sqlDB.ExecContext(ctx, `DELETE FROM agents WHERE agent_id = $1`, agentID)
	defer func() {
		_, _ = sqlDB.ExecContext(ctx, `DELETE FROM agents WHERE agent_id = $1`, agentID)
	}()

	if err := store.RegisterAgent(ctx, agentID, "tenant-pg-1"); err != nil {
		t.Fatalf("RegisterAgent failed: %v", err)
	}

	now := time.Now().UTC()
	if _, err := store.RegisterAgentCertificate(ctx, "nonexistent-agent", "fp-bad", "ca", "1", now.Add(-time.Hour), now.Add(time.Hour)); err == nil {
		t.Fatalf("expected FK failure for nonexistent agent")
	}

	if _, err := store.RegisterAgentCertificate(ctx, agentID, "fp-1", "ca", "101", now.Add(-time.Hour), now.Add(24*time.Hour)); err != nil {
		t.Fatalf("RegisterAgentCertificate fp-1 failed: %v", err)
	}
	if _, err := store.RegisterAgentCertificate(ctx, agentID, "fp-1", "ca", "101", now.Add(-time.Hour), now.Add(24*time.Hour)); err == nil {
		t.Fatalf("expected duplicate fingerprint to be rejected")
	}
	if _, err := store.RegisterAgentCertificate(ctx, agentID, "fp-2", "ca", "102", now.Add(-time.Hour), now.Add(24*time.Hour)); err != nil {
		t.Fatalf("RegisterAgentCertificate fp-2 failed: %v", err)
	}

	p, err := store.AuthenticateAgentCertificate(ctx, agentID, "fp-1", now)
	if err != nil || p.TenantID != "tenant-pg-1" {
		t.Fatalf("expected fp-1 to authenticate with tenant-pg-1, got p=%+v err=%v", p, err)
	}
	if _, err := store.AuthenticateAgentCertificate(ctx, agentID, "fp-unknown", now); !errors.Is(err, ErrCertUnregistered) {
		t.Fatalf("expected ErrCertUnregistered, got %v", err)
	}

	// Revoke fp-1; fp-2 must remain active.
	if err := store.RevokeAgentCertificate(ctx, "fp-1", "key_compromise"); err != nil {
		t.Fatalf("RevokeAgentCertificate failed: %v", err)
	}
	if _, err := store.AuthenticateAgentCertificate(ctx, agentID, "fp-1", now); !errors.Is(err, ErrCertRevoked) {
		t.Fatalf("expected ErrCertRevoked for fp-1, got %v", err)
	}
	if _, err := store.AuthenticateAgentCertificate(ctx, agentID, "fp-2", now); err != nil {
		t.Fatalf("expected fp-2 to remain active after fp-1 revocation, got %v", err)
	}

	// Disable agent -> ErrAgentDisabled.
	if err := store.SetAgentStatus(ctx, agentID, "DISABLED"); err != nil {
		t.Fatalf("SetAgentStatus DISABLED failed: %v", err)
	}
	if _, err := store.AuthenticateAgentCertificate(ctx, agentID, "fp-2", now); !errors.Is(err, ErrAgentDisabled) {
		t.Fatalf("expected ErrAgentDisabled, got %v", err)
	}
}
