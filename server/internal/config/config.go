package config

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	APIAddr                        string
	HealthAddr                     string
	TLSCertFile                    string
	TLSKeyFile                     string
	TLSClientCAFile                string
	AllowInsecureLoopback          bool
	OIDCIssuer                     string
	OIDCAudience                   string
	OIDCJWKSURL                    string
	ValkeyAddr                     string
	DatabaseURL                    string
	APIDatabaseURL                 string
	WorkerDatabaseURL              string
	DatabaseRoleSeparationRequired bool
	QuarantineEncryptionKey        string
	RequireQuarantineEncrypt       bool
}

func LoadConfig() Config {
	reqEnc := strings.EqualFold(strings.TrimSpace(os.Getenv("QUARANTINE_REQUIRE_ENCRYPTION")), "true") ||
		strings.TrimSpace(os.Getenv("QUARANTINE_REQUIRE_ENCRYPTION")) == "1"

	roleSepReq := strings.EqualFold(strings.TrimSpace(os.Getenv("DATABASE_ROLE_SEPARATION_REQUIRED")), "true") ||
		strings.TrimSpace(os.Getenv("DATABASE_ROLE_SEPARATION_REQUIRED")) == "1"

	apiDB := strings.TrimSpace(os.Getenv("API_DATABASE_URL"))
	workerDB := strings.TrimSpace(os.Getenv("WORKER_DATABASE_URL"))
	if !roleSepReq {
		apiDB = firstNonEmpty(apiDB, os.Getenv("DATABASE_URL"))
		workerDB = firstNonEmpty(workerDB, os.Getenv("DATABASE_URL"))
	}

	cfg := Config{
		APIAddr:                        os.Getenv("API_ADDR"),
		HealthAddr:                     os.Getenv("API_HEALTH_ADDR"),
		TLSCertFile:                    os.Getenv("API_TLS_CERT_FILE"),
		TLSKeyFile:                     os.Getenv("API_TLS_KEY_FILE"),
		TLSClientCAFile:                os.Getenv("API_TLS_CLIENT_CA_FILE"),
		AllowInsecureLoopback:          os.Getenv("API_ALLOW_INSECURE_LOOPBACK") == "true",
		OIDCIssuer:                     os.Getenv("API_OIDC_ISSUER"),
		OIDCAudience:                   os.Getenv("API_OIDC_AUDIENCE"),
		OIDCJWKSURL:                    os.Getenv("API_OIDC_JWKS_URL"),
		ValkeyAddr:                     os.Getenv("VALKEY_ADDR"),
		APIDatabaseURL:                 apiDB,
		WorkerDatabaseURL:              workerDB,
		DatabaseRoleSeparationRequired: roleSepReq,
		DatabaseURL:                    os.Getenv("DATABASE_URL"),
		QuarantineEncryptionKey:        strings.TrimSpace(os.Getenv("QUARANTINE_ENCRYPTION_KEY")),
		RequireQuarantineEncrypt:       reqEnc,
	}

	// Default to loopback so unauthenticated pre-Phase-9 endpoints are never bound
	// across all host interfaces unless an operator explicitly configures API_ADDR.
	if cfg.APIAddr == "" {
		cfg.APIAddr = "127.0.0.1:8081"
	}
	if cfg.ValkeyAddr == "" {
		cfg.ValkeyAddr = "localhost:6379"
	}
	if cfg.DatabaseURL == "" {
		cfg.DatabaseURL = "postgres://root:development_password@localhost:5433/redcyberfox"
	}

	return cfg
}

// ParseQuarantineEncryptionKey decodes a 32-byte AES-256 key from 64-char hex or base64.
func ParseQuarantineEncryptionKey(raw string) ([]byte, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if len(raw) == 64 {
		b, err := hex.DecodeString(raw)
		if err == nil && len(b) == 32 {
			return b, nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(raw); err == nil && len(b) == 32 {
			return b, nil
		}
	}
	return nil, fmt.Errorf("QUARANTINE_ENCRYPTION_KEY must encode exactly 32 bytes (64 hex chars or base64)")
}

func InitValkey(ctx context.Context, addr string) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	// Add startup readiness check
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to ping Valkey at %s: %w", addr, err)
	}

	return rdb, nil
}

func InitDatabase(ctx context.Context, url string) (*pgxpool.Pool, error) {
	dbpool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("unable to parse database config: %w", err)
	}

	// Add startup readiness check
	if err := dbpool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return dbpool, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// ValidateAPIDatabaseConfig enforces API_DATABASE_URL when DATABASE_ROLE_SEPARATION_REQUIRED=true.
func (c Config) ValidateAPIDatabaseConfig() error {
	if strings.TrimSpace(c.APIDatabaseURL) == "" {
		if c.DatabaseRoleSeparationRequired {
			return fmt.Errorf("API_DATABASE_URL is required when DATABASE_ROLE_SEPARATION_REQUIRED=true")
		}
		return fmt.Errorf("API_DATABASE_URL or DATABASE_URL must be configured")
	}
	if c.DatabaseRoleSeparationRequired && strings.TrimSpace(c.WorkerDatabaseURL) != "" && c.APIDatabaseURL == c.WorkerDatabaseURL {
		return fmt.Errorf("API_DATABASE_URL must not match WORKER_DATABASE_URL when DATABASE_ROLE_SEPARATION_REQUIRED=true")
	}
	return nil
}

// ValidateWorkerDatabaseConfig enforces WORKER_DATABASE_URL when DATABASE_ROLE_SEPARATION_REQUIRED=true.
func (c Config) ValidateWorkerDatabaseConfig() error {
	if strings.TrimSpace(c.WorkerDatabaseURL) == "" {
		if c.DatabaseRoleSeparationRequired {
			return fmt.Errorf("WORKER_DATABASE_URL is required when DATABASE_ROLE_SEPARATION_REQUIRED=true")
		}
		return fmt.Errorf("WORKER_DATABASE_URL or DATABASE_URL must be configured")
	}
	if c.DatabaseRoleSeparationRequired && strings.TrimSpace(c.APIDatabaseURL) != "" && c.APIDatabaseURL == c.WorkerDatabaseURL {
		return fmt.Errorf("WORKER_DATABASE_URL must not match API_DATABASE_URL when DATABASE_ROLE_SEPARATION_REQUIRED=true")
	}
	return nil
}

// VerifyDatabaseIdentity verifies the live PostgreSQL session_user role membership and
// non-privileged attributes when DATABASE_ROLE_SEPARATION_REQUIRED=true.
func VerifyDatabaseIdentity(ctx context.Context, pool *pgxpool.Pool, expectedRole string, required bool) error {
	if !required {
		return nil
	}
	if pool == nil {
		return fmt.Errorf("database pool is required when DATABASE_ROLE_SEPARATION_REQUIRED=true")
	}
	var sessionUser, currentUser string
	var rolSuper, rolCreateDB, rolCreateRole, rolReplication, rolBypassRLS bool
	var isAPIUsage, isWorkerUsage, isAPIMember, isWorkerMember, isMigratorMember bool
	err := pool.QueryRow(ctx, `
		SELECT
			session_user,
			current_user,
			rolsuper,
			rolcreatedb,
			rolcreaterole,
			rolreplication,
			rolbypassrls,
			pg_has_role(session_user, 'otsoc_api_role', 'USAGE'),
			pg_has_role(session_user, 'otsoc_worker_role', 'USAGE'),
			pg_has_role(session_user, 'otsoc_api_role', 'MEMBER'),
			pg_has_role(session_user, 'otsoc_worker_role', 'MEMBER'),
			pg_has_role(session_user, 'otsoc_migrator_role', 'MEMBER')
		FROM pg_roles
		WHERE rolname = session_user
	`).Scan(&sessionUser, &currentUser, &rolSuper, &rolCreateDB, &rolCreateRole, &rolReplication, &rolBypassRLS, &isAPIUsage, &isWorkerUsage, &isAPIMember, &isWorkerMember, &isMigratorMember)
	if err != nil {
		return fmt.Errorf("verify database identity: %w", err)
	}
	if sessionUser != currentUser {
		return fmt.Errorf("unexpected role switch: session_user=%q current_user=%q", sessionUser, currentUser)
	}
	if rolSuper || rolCreateDB || rolCreateRole || rolReplication || rolBypassRLS {
		return fmt.Errorf("database identity %q has forbidden elevated privileges (super=%v createdb=%v createrole=%v replication=%v bypassrls=%v)", sessionUser, rolSuper, rolCreateDB, rolCreateRole, rolReplication, rolBypassRLS)
	}
	if expectedRole != "otsoc_api_role" && expectedRole != "otsoc_worker_role" {
		return fmt.Errorf("unknown expected database role %q", expectedRole)
	}
	var unexpectedRoles []string
	if err := pool.QueryRow(ctx, `
		SELECT COALESCE(
			array_agg(r.rolname::text ORDER BY r.rolname::text),
			ARRAY[]::text[]
		)
		FROM pg_roles AS r
		WHERE r.rolname::text <> session_user::text
		  AND r.rolname::text <> $1::text
		  AND pg_has_role(session_user, r.rolname::text, 'MEMBER')
	`, expectedRole).Scan(&unexpectedRoles); err != nil {
		return fmt.Errorf("verify role allowlist: %w", err)
	}
	if len(unexpectedRoles) > 0 {
		return fmt.Errorf("database identity %q has unexpected role memberships: %v", sessionUser, unexpectedRoles)
	}
	var directInherit, directSet, directAdmin bool
	err = pool.QueryRow(ctx, `
		SELECT m.inherit_option, m.set_option, m.admin_option
		FROM pg_auth_members m
		JOIN pg_roles r ON r.oid = m.roleid
		JOIN pg_roles u ON u.oid = m.member
		WHERE u.rolname = session_user
		  AND r.rolname = $1
	`, expectedRole).Scan(&directInherit, &directSet, &directAdmin)
	if err != nil {
		return fmt.Errorf("verify direct %s membership options for %q: %w", expectedRole, sessionUser, err)
	}
	if !directInherit || directSet || directAdmin {
		return fmt.Errorf("database identity %q direct %s membership must have INHERIT=true SET=false ADMIN=false (got inherit=%v set=%v admin=%v)",
			sessionUser, expectedRole, directInherit, directSet, directAdmin)
	}
	switch expectedRole {
	case "otsoc_api_role":
		if !isAPIUsage || isWorkerMember || isMigratorMember {
			return fmt.Errorf("database identity %q must have USAGE on otsoc_api_role and no MEMBER in worker/migrator (api_usage=%v worker_member=%v migrator_member=%v)", sessionUser, isAPIUsage, isWorkerMember, isMigratorMember)
		}
	case "otsoc_worker_role":
		if !isWorkerUsage || isAPIMember || isMigratorMember {
			return fmt.Errorf("database identity %q must have USAGE on otsoc_worker_role and no MEMBER in api/migrator (worker_usage=%v api_member=%v migrator_member=%v)", sessionUser, isWorkerUsage, isAPIMember, isMigratorMember)
		}
	default:
		return fmt.Errorf("unknown expected database role %q", expectedRole)
	}
	return nil
}
