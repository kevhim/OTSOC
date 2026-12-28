package config

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func assertRoleMembership(t *testing.T, pool *pgxpool.Pool, expectedUser, targetRole string, expectedUsage, expectedMember bool) {
	t.Helper()
	var sessionUser string
	var gotUsage, gotMember bool
	err := pool.QueryRow(context.Background(),
		`SELECT session_user::text, pg_has_role(session_user, $1, 'USAGE'), pg_has_role(session_user, $1, 'MEMBER')`,
		targetRole,
	).Scan(&sessionUser, &gotUsage, &gotMember)
	if err != nil {
		t.Fatalf("query role membership for %q on %q: %v", expectedUser, targetRole, err)
	}
	if sessionUser != expectedUser {
		t.Fatalf("expected session_user=%q, got %q", expectedUser, sessionUser)
	}
	if gotUsage != expectedUsage || gotMember != expectedMember {
		t.Fatalf("role %q for %q: got USAGE=%v MEMBER=%v, want USAGE=%v MEMBER=%v",
			targetRole, expectedUser, gotUsage, gotMember, expectedUsage, expectedMember)
	}
}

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
	apiCustomDSN := os.Getenv("TEST_API_CUSTOM_ROLE_DATABASE_URL")
	workerPredefDSN := os.Getenv("TEST_WORKER_PREDEFINED_ROLE_DATABASE_URL")
	apiOwnerDSN := os.Getenv("TEST_API_DB_OWNER_DATABASE_URL")
	if apiDSN == "" || workerDSN == "" || apiNonInheritDSN == "" || workerNonInheritDSN == "" || apiCustomDSN == "" || workerPredefDSN == "" || apiOwnerDSN == "" {
		if os.Getenv("GATE07_CI") == "true" {
			t.Fatal("GATE07_CI=true requires all 7 GATE-07 live PostgreSQL DSNs")
		}
		t.Skip("GATE-07 live PostgreSQL DSNs not set")
	}
	ctx := context.Background()
	apiPool, err := InitDatabase(ctx, apiDSN)
	if err != nil {
		t.Fatalf("InitDatabase api: %v", err)
	}
	defer apiPool.Close()
	assertRoleMembership(t, apiPool, "otsoc_api_login", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiPool, "otsoc_api_login", "otsoc_worker_role", false, false)

	workerPool, err := InitDatabase(ctx, workerDSN)
	if err != nil {
		t.Fatalf("InitDatabase worker: %v", err)
	}
	defer workerPool.Close()
	assertRoleMembership(t, workerPool, "otsoc_worker_login", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerPool, "otsoc_worker_login", "otsoc_api_role", false, false)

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
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_worker_role", false, true)
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_migrator_role", false, false)
	if err := VerifyDatabaseIdentity(ctx, apiNIPool, "otsoc_api_role", true); err == nil {
		t.Fatal("expected api identity with INHERIT FALSE worker membership to be rejected")
	}

	workerNIPool, err := InitDatabase(ctx, workerNonInheritDSN)
	if err != nil {
		t.Fatalf("InitDatabase workerNonInherit: %v", err)
	}
	defer workerNIPool.Close()
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_api_role", false, true)
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_migrator_role", false, false)
	if err := VerifyDatabaseIdentity(ctx, workerNIPool, "otsoc_worker_role", true); err == nil {
		t.Fatal("expected worker identity with INHERIT FALSE api membership to be rejected")
	}

	// Test B/C: API login with direct + transitive custom role memberships (INHERIT FALSE, SET FALSE)
	apiCustomPool, err := InitDatabase(ctx, apiCustomDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiCustom: %v", err)
	}
	defer apiCustomPool.Close()
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_direct", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_mid", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_leaf", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "pg_database_owner", false, false)
	if err := VerifyDatabaseIdentity(ctx, apiCustomPool, "otsoc_api_role", true); err == nil {
		t.Fatal("expected api identity with custom direct/transitive roles to be rejected")
	}

	// Test D: Worker login with pg_monitor (INHERIT FALSE, SET FALSE) -> transitive pg_read_all_stats
	workerPredefPool, err := InitDatabase(ctx, workerPredefDSN)
	if err != nil {
		t.Fatalf("InitDatabase workerPredef: %v", err)
	}
	defer workerPredefPool.Close()
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_monitor", false, true)
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_read_all_stats", false, true)
	if err := VerifyDatabaseIdentity(ctx, workerPredefPool, "otsoc_worker_role", true); err == nil {
		t.Fatal("expected worker identity with pg_monitor membership to be rejected")
	}

	// Test E: API login owning disposable database (implicit pg_database_owner MEMBER=true)
	apiOwnerPool, err := InitDatabase(ctx, apiOwnerDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiOwner: %v", err)
	}
	defer apiOwnerPool.Close()
	assertRoleMembership(t, apiOwnerPool, "otsoc_api_owner_probe", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiOwnerPool, "otsoc_api_owner_probe", "pg_database_owner", true, true)
	if err := VerifyDatabaseIdentity(ctx, apiOwnerPool, "otsoc_api_role", true); err == nil {
		t.Fatal("expected api identity owning database (implicit pg_database_owner) to be rejected")
	}
}
