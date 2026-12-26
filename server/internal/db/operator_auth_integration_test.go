package db

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestOperatorRegistryStore_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL P4-OPERATOR-1 integration test")
	}
	ctx := context.Background()
	sqlDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer sqlDB.Close()

	mig007, err := os.ReadFile(filepath.Join("..", "..", "migrations", "007_operator_registry.sql"))
	if err != nil {
		t.Fatalf("read migration 007: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, string(mig007)); err != nil {
		t.Fatalf("apply migration 007: %v", err)
	}

	store := NewOperatorRegistryStore(sqlDB)
	opID := "op-pg-test-1"
	_, _ = sqlDB.ExecContext(ctx, `DELETE FROM operators WHERE operator_id = $1`, opID)
	defer func() { _, _ = sqlDB.ExecContext(ctx, `DELETE FROM operators WHERE operator_id = $1`, opID) }()

	if err := store.RegisterOperator(ctx, opID, "SECURITY_OPERATOR", false); err != nil {
		t.Fatalf("RegisterOperator failed: %v", err)
	}
	if err := store.BindOperatorIdentity(ctx, opID, "https://idp.example.com", "sub-123"); err != nil {
		t.Fatalf("BindOperatorIdentity failed: %v", err)
	}
	if err := store.GrantOperatorTenant(ctx, opID, "tenant-a"); err != nil {
		t.Fatalf("GrantOperatorTenant failed: %v", err)
	}

	p, err := store.ResolveOperator(ctx, "https://idp.example.com", "sub-123")
	if err != nil || !p.Permissions[PermRetentionRead] || !p.AllowedTenants["tenant-a"] || p.IsGlobalAdmin {
		t.Fatalf("unexpected resolved operator: p=%+v err=%v", p, err)
	}

	if err := store.SetOperatorStatus(ctx, opID, "DISABLED"); err != nil {
		t.Fatalf("SetOperatorStatus failed: %v", err)
	}
	if _, err := store.ResolveOperator(ctx, "https://idp.example.com", "sub-123"); !errors.Is(err, ErrOperatorDisabled) {
		t.Fatalf("expected ErrOperatorDisabled, got %v", err)
	}
}
