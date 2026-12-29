package config

import (
	"context"
	"os"
	"strings"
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

func assertRoleSetCapability(t *testing.T, pool *pgxpool.Pool, expectedUser, targetRole string, wantSet bool) {
	t.Helper()
	var sessionUser string
	var gotSet bool
	err := pool.QueryRow(context.Background(),
		`SELECT session_user::text, pg_has_role(session_user, $1, 'SET')`,
		targetRole,
	).Scan(&sessionUser, &gotSet)
	if err != nil {
		t.Fatalf("query SET capability for %q on %q: %v", expectedUser, targetRole, err)
	}
	if sessionUser != expectedUser {
		t.Fatalf("expected session_user=%q, got %q", expectedUser, sessionUser)
	}
	if gotSet != wantSet {
		t.Fatalf("role %q for %q: got SET=%v, want SET=%v", targetRole, expectedUser, gotSet, wantSet)
	}
}

func assertDirectMembershipOptions(t *testing.T, pool *pgxpool.Pool, expectedUser, grantedRole, memberRole string, wantInherit, wantSet, wantAdmin bool) {
	t.Helper()
	var sessionUser string
	var gotInherit, gotSet, gotAdmin bool
	err := pool.QueryRow(context.Background(), `
		SELECT session_user::text, m.inherit_option, m.set_option, m.admin_option
		FROM pg_auth_members m
		JOIN pg_roles r ON r.oid = m.roleid
		JOIN pg_roles u ON u.oid = m.member
		WHERE r.rolname = $1 AND u.rolname = $2
	`, grantedRole, memberRole).Scan(&sessionUser, &gotInherit, &gotSet, &gotAdmin)
	if err != nil {
		t.Fatalf("query pg_auth_members (%s -> %s): %v", memberRole, grantedRole, err)
	}
	if sessionUser != expectedUser {
		t.Fatalf("expected session_user=%q, got %q", expectedUser, sessionUser)
	}
	if gotInherit != wantInherit || gotSet != wantSet || gotAdmin != wantAdmin {
		t.Fatalf("direct membership %s -> %s: got INHERIT=%v SET=%v ADMIN=%v, want INHERIT=%v SET=%v ADMIN=%v",
			memberRole, grantedRole, gotInherit, gotSet, gotAdmin, wantInherit, wantSet, wantAdmin)
	}
}

func assertVerifyDatabaseIdentityError(t *testing.T, err error, wantSubstrs ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected VerifyDatabaseIdentity error containing %v, got nil", wantSubstrs)
	}
	msg := err.Error()
	for _, sub := range wantSubstrs {
		if !strings.Contains(msg, sub) {
			t.Fatalf("VerifyDatabaseIdentity error %q missing expected substring %q", msg, sub)
		}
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
	apiSetTrueDSN := os.Getenv("TEST_API_SET_TRUE_DATABASE_URL")
	apiAdminTrueDSN := os.Getenv("TEST_API_ADMIN_TRUE_DATABASE_URL")
	apiNoInheritDSN := os.Getenv("TEST_API_NOINHERIT_DATABASE_URL")
	if apiDSN == "" || workerDSN == "" || apiNonInheritDSN == "" || workerNonInheritDSN == "" || apiCustomDSN == "" || workerPredefDSN == "" || apiOwnerDSN == "" || apiSetTrueDSN == "" || apiAdminTrueDSN == "" || apiNoInheritDSN == "" {
		if os.Getenv("GATE07_CI") == "true" {
			t.Fatal("GATE07_CI=true requires all 10 GATE-07 live PostgreSQL DSNs")
		}
		t.Skip("GATE-07 live PostgreSQL DSNs not set")
	}
	ctx := context.Background()

	// A. Valid runtime identities
	apiPool, err := InitDatabase(ctx, apiDSN)
	if err != nil {
		t.Fatalf("InitDatabase api: %v", err)
	}
	defer apiPool.Close()
	assertRoleMembership(t, apiPool, "otsoc_api_login", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiPool, "otsoc_api_login", "otsoc_worker_role", false, false)
	assertRoleSetCapability(t, apiPool, "otsoc_api_login", "otsoc_api_role", false)
	assertDirectMembershipOptions(t, apiPool, "otsoc_api_login", "otsoc_api_role", "otsoc_api_login", true, false, false)

	workerPool, err := InitDatabase(ctx, workerDSN)
	if err != nil {
		t.Fatalf("InitDatabase worker: %v", err)
	}
	defer workerPool.Close()
	assertRoleMembership(t, workerPool, "otsoc_worker_login", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerPool, "otsoc_worker_login", "otsoc_api_role", false, false)
	assertRoleSetCapability(t, workerPool, "otsoc_worker_login", "otsoc_worker_role", false)
	assertDirectMembershipOptions(t, workerPool, "otsoc_worker_login", "otsoc_worker_role", "otsoc_worker_login", true, false, false)

	if err := VerifyDatabaseIdentity(ctx, apiPool, "otsoc_api_role", true); err != nil {
		t.Fatalf("valid api identity failed: %v", err)
	}
	if err := VerifyDatabaseIdentity(ctx, workerPool, "otsoc_worker_role", true); err != nil {
		t.Fatalf("valid worker identity failed: %v", err)
	}
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, apiPool, "otsoc_worker_role", true), "unexpected role memberships", "otsoc_api_role")
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, workerPool, "otsoc_api_role", true), "unexpected role memberships", "otsoc_worker_role")

	// B. Opposite-role membership with INHERIT FALSE
	apiNIPool, err := InitDatabase(ctx, apiNonInheritDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiNonInherit: %v", err)
	}
	defer apiNIPool.Close()
	assertDirectMembershipOptions(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_api_role", "otsoc_api_noninherit_worker", true, false, false)
	assertDirectMembershipOptions(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_worker_role", "otsoc_api_noninherit_worker", false, false, false)
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_worker_role", false, true)
	assertRoleMembership(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_migrator_role", false, false)
	assertRoleSetCapability(t, apiNIPool, "otsoc_api_noninherit_worker", "otsoc_worker_role", false)
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, apiNIPool, "otsoc_api_role", true), "unexpected role memberships", "otsoc_worker_role")

	workerNIPool, err := InitDatabase(ctx, workerNonInheritDSN)
	if err != nil {
		t.Fatalf("InitDatabase workerNonInherit: %v", err)
	}
	defer workerNIPool.Close()
	assertDirectMembershipOptions(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_worker_role", "otsoc_worker_noninherit_api", true, false, false)
	assertDirectMembershipOptions(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_api_role", "otsoc_worker_noninherit_api", false, false, false)
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_api_role", false, true)
	assertRoleMembership(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_migrator_role", false, false)
	assertRoleSetCapability(t, workerNIPool, "otsoc_worker_noninherit_api", "otsoc_api_role", false)
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, workerNIPool, "otsoc_worker_role", true), "unexpected role memberships", "otsoc_api_role")

	// C. Custom direct + transitive memberships
	apiCustomPool, err := InitDatabase(ctx, apiCustomDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiCustom: %v", err)
	}
	defer apiCustomPool.Close()
	assertDirectMembershipOptions(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_api_role", "otsoc_api_custom_probe", true, false, false)
	assertDirectMembershipOptions(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_direct", "otsoc_api_custom_probe", false, false, true)
	assertDirectMembershipOptions(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_mid", "otsoc_api_custom_probe", false, false, false)
	assertDirectMembershipOptions(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_leaf", "otsoc_custom_mid", false, false, false)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_direct", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_mid", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_leaf", false, true)
	assertRoleMembership(t, apiCustomPool, "otsoc_api_custom_probe", "pg_database_owner", false, false)
	assertRoleSetCapability(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_direct", false)
	assertRoleSetCapability(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_mid", false)
	assertRoleSetCapability(t, apiCustomPool, "otsoc_api_custom_probe", "otsoc_custom_leaf", false)
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, apiCustomPool, "otsoc_api_role", true), "unexpected role memberships", "otsoc_custom_direct", "otsoc_custom_mid", "otsoc_custom_leaf")

	// D. Predefined pg_monitor + nested pg_read_all_stats
	workerPredefPool, err := InitDatabase(ctx, workerPredefDSN)
	if err != nil {
		t.Fatalf("InitDatabase workerPredef: %v", err)
	}
	defer workerPredefPool.Close()
	assertDirectMembershipOptions(t, workerPredefPool, "otsoc_worker_predef_probe", "otsoc_worker_role", "otsoc_worker_predef_probe", true, false, false)
	assertDirectMembershipOptions(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_monitor", "otsoc_worker_predef_probe", false, false, false)
	assertDirectMembershipOptions(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_read_all_stats", "pg_monitor", true, true, false)
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "otsoc_worker_role", true, true)
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_monitor", false, true)
	assertRoleMembership(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_read_all_stats", false, true)
	assertRoleSetCapability(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_monitor", false)
	assertRoleSetCapability(t, workerPredefPool, "otsoc_worker_predef_probe", "pg_read_all_stats", false)
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, workerPredefPool, "otsoc_worker_role", true), "unexpected role memberships", "pg_monitor")

	// E. Implicit pg_database_owner membership
	apiOwnerPool, err := InitDatabase(ctx, apiOwnerDSN)
	if err != nil {
		t.Fatalf("InitDatabase apiOwner: %v", err)
	}
	defer apiOwnerPool.Close()
	assertRoleMembership(t, apiOwnerPool, "otsoc_api_owner_probe", "otsoc_api_role", true, true)
	assertRoleMembership(t, apiOwnerPool, "otsoc_api_owner_probe", "pg_database_owner", true, true)
	assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, apiOwnerPool, "otsoc_api_role", true), "unexpected role memberships", "pg_database_owner")

	// F. Expected-role invalid-option negative tests (SET TRUE, ADMIN TRUE, INHERIT FALSE)
	for _, tc := range []struct {
		name, dsn, user  string
		wInh, wSet, wAdm bool
		wEffSet          bool
	}{
		{"set_true", apiSetTrueDSN, "otsoc_api_set_true", true, true, false, true},
		{"admin_true", apiAdminTrueDSN, "otsoc_api_admin_true", true, false, true, false},
		{"inherit_false", apiNoInheritDSN, "otsoc_api_noinherit", false, false, false, false},
	} {
		p, err := InitDatabase(ctx, tc.dsn)
		if err != nil {
			t.Fatalf("InitDatabase %s: %v", tc.name, err)
		}
		assertDirectMembershipOptions(t, p, tc.user, "otsoc_api_role", tc.user, tc.wInh, tc.wSet, tc.wAdm)
		assertRoleSetCapability(t, p, tc.user, "otsoc_api_role", tc.wEffSet)
		assertVerifyDatabaseIdentityError(t, VerifyDatabaseIdentity(ctx, p, "otsoc_api_role", true), "INHERIT=true SET=false ADMIN=false")
		p.Close()
	}
}
