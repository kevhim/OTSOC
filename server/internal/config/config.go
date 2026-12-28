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
	APIAddr                  string
	HealthAddr               string
	TLSCertFile              string
	TLSKeyFile               string
	TLSClientCAFile          string
	AllowInsecureLoopback    bool
	OIDCIssuer               string
	OIDCAudience             string
	OIDCJWKSURL              string
	ValkeyAddr               string
	DatabaseURL              string
	APIDatabaseURL           string
	WorkerDatabaseURL        string
	QuarantineEncryptionKey  string
	RequireQuarantineEncrypt bool
}

func LoadConfig() Config {
	reqEnc := strings.EqualFold(strings.TrimSpace(os.Getenv("QUARANTINE_REQUIRE_ENCRYPTION")), "true") ||
		strings.TrimSpace(os.Getenv("QUARANTINE_REQUIRE_ENCRYPTION")) == "1"

	cfg := Config{
		APIAddr:                  os.Getenv("API_ADDR"),
		HealthAddr:               os.Getenv("API_HEALTH_ADDR"),
		TLSCertFile:              os.Getenv("API_TLS_CERT_FILE"),
		TLSKeyFile:               os.Getenv("API_TLS_KEY_FILE"),
		TLSClientCAFile:          os.Getenv("API_TLS_CLIENT_CA_FILE"),
		AllowInsecureLoopback:    os.Getenv("API_ALLOW_INSECURE_LOOPBACK") == "true",
		OIDCIssuer:               os.Getenv("API_OIDC_ISSUER"),
		OIDCAudience:             os.Getenv("API_OIDC_AUDIENCE"),
		OIDCJWKSURL:              os.Getenv("API_OIDC_JWKS_URL"),
		ValkeyAddr:               os.Getenv("VALKEY_ADDR"),
		APIDatabaseURL:           firstNonEmpty(os.Getenv("API_DATABASE_URL"), os.Getenv("DATABASE_URL")),
		WorkerDatabaseURL:        firstNonEmpty(os.Getenv("WORKER_DATABASE_URL"), os.Getenv("DATABASE_URL")),
		DatabaseURL:              os.Getenv("DATABASE_URL"),
		QuarantineEncryptionKey:  strings.TrimSpace(os.Getenv("QUARANTINE_ENCRYPTION_KEY")),
		RequireQuarantineEncrypt: reqEnc,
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
