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
	if apiDSN == "" || workerDSN == "" {
		if os.Getenv("GATE07_CI") == "true" {
			t.Fatal("GATE07_CI=true requires TEST_API_DATABASE_URL and TEST_WORKER_DATABASE_URL")
		}
		t.Skip("TEST_API_DATABASE_URL and TEST_WORKER_DATABASE_URL not set")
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
}
