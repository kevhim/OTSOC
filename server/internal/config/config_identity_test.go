package config

import (
	"context"
	"os"
	"testing"
)

func TestVerifyDatabaseIdentity_DisabledAndNilPool(t *testing.T) {
	ctx := context.Background()
	if err := VerifyDatabaseIdentity(ctx, nil, "otsoc_api_role", false); err != nil {
		t.Fatalf("expected nil error when strict mode disabled, got %v", err)
	}
	if err := VerifyDatabaseIdentity(ctx, nil, "otsoc_api_role", true); err == nil {
		t.Fatal("expected error when pool is nil and strict mode is enabled")
	}
}

func TestVerifyDatabaseIdentity_LivePostgres(t *testing.T) {
	apiDSN := os.Getenv("TEST_API_DATABASE_URL")
	workerDSN := os.Getenv("TEST_WORKER_DATABASE_URL")
	apiNonInheritDSN := os.Getenv("TEST_API_NONINHERIT_WORKER_DATABASE_URL")
	workerNonInheritDSN := os.Getenv("TEST_WORKER_NONINHERIT_API_DATABASE_URL")
	if apiDSN == "" || workerDSN == "" || apiNonInheritDSN == "" || workerNonInheritDSN == "" {
		if os.Getenv("GATE07_CI") == "true" {
			t.Fatal("GATE07_CI=true requires TEST_API_DATABASE_URL, TEST_WORKER_DATABASE_URL, TEST_API_NONINHERIT_WORKER_DATABASE_URL, and TEST_WORKER_NONINHERIT_API_DATABASE_URL")
		}
		t.Skip("GATE-07 live PostgreSQL DSNs not set")
	}
	ctx := context.Background()
	apiPool, err := InitDatabase(ctx, apiDSN)
	if err != nil {
		t.Fatalf("InitDatabase api: %v", err)
	}
	defer apiPool.Close()

	workerPool, err := InitDatabase(ctx, workerDSN)
	if err != nil {
		t.Fatalf("InitDatabase worker: %v", err)
	}
	defer workerPool.Close()

	if err := VerifyDatabaseIdentity(ctx, apiPool, "otsoc_api_role", true); err != nil {
		t.Fatalf("valid api identity failed: %v", err)
	}
	if err := VerifyDatabaseIdentity(ctx, workerPool, "otsoc_worker_role", true); err != nil {
		t.Fatalf("valid worker identity failed: %v", err)
	}
	if err := VerifyDatabaseIdentity(ctx, apiPool, "otsoc_worker_role", true); err == nil {
		t.Fatal("expected api identity to be rejected for worker role")
	}
	if err := VerifyDatabaseIdentity(ctx, workerPool, "otsoc_api_role", true); err == nil {
		t.Fatal("expected worker identity to be rejected for api role")
	}

	apiNIPool, err := InitDatabase(ctx, apiNonInheritDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiNonInherit: %v", err)
	}
	defer apiNIPool.Close()
	if err := VerifyDatabaseIdentity(ctx, apiNIPool, "otsoc_api_role", true); err == nil {
		t.Fatal("expected api identity with INHERIT FALSE worker membership to be rejected")
	}

	workerNIPool, err := InitDatabase(ctx, workerNonInheritDSN)
	if err != nil {
		t.Fatalf("InitDatabase workerNonInherit: %v", err)
	}
	defer workerNIPool.Close()
	if err := VerifyDatabaseIdentity(ctx, workerNIPool, "otsoc_worker_role", true); err == nil {
		t.Fatal("expected worker identity with INHERIT FALSE api membership to be rejected")
	}
}
