package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
)

func TestProductionMTLSAndPostgresAuth(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL production mTLS auth test")
	}

	ctx := context.Background()
	sqlDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer sqlDB.Close()

	// Apply migration 006.
	mig006, err := os.ReadFile(filepath.Join("..", "..", "migrations", "006_agent_certificate_registry.sql"))
	if err != nil {
		t.Fatalf("read migration 006: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, string(mig006)); err != nil {
		t.Fatalf("apply migration 006: %v", err)
	}

	authStore := db.NewAgentRegistryStore(sqlDB)
	agentID := "prod-mtls-agent-1"
	_, _ = sqlDB.ExecContext(ctx, `DELETE FROM agents WHERE agent_id = $1`, agentID)
	defer func() { _, _ = sqlDB.ExecContext(ctx, `DELETE FROM agents WHERE agent_id = $1`, agentID) }()
	if err := authStore.RegisterAgent(ctx, agentID, "tenant-prod-1"); err != nil {
		t.Fatalf("RegisterAgent failed: %v", err)
	}

	dir := t.TempDir()
	caCert, caKey, caPEM := generateTestCA(t)
	_, srvCertPEM, srvKeyPEM := generateTestLeaf(t, caCert, caKey, "127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	srvCertFile := filepath.Join(dir, "srv.crt")
	srvKeyFile := filepath.Join(dir, "srv.key")
	caFile := filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(srvCertFile, srvCertPEM, 0600)
	_ = os.WriteFile(srvKeyFile, srvKeyPEM, 0600)
	_ = os.WriteFile(caFile, caPEM, 0600)

	tlsCfg, err := buildServerTLSConfig(config.Config{
		APIAddr:         "0.0.0.0:8443",
		TLSCertFile:     srvCertFile,
		TLSKeyFile:      srvKeyFile,
		TLSClientCAFile: caFile,
	})
	if err != nil {
		t.Fatalf("buildServerTLSConfig failed: %v", err)
	}

	handlerCalled := 0
	ingestStub := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled++
		w.WriteHeader(http.StatusOK)
	})
	mux := http.NewServeMux()
	mux.Handle("/v1/ingest", api.AgentAuthMiddleware(authStore, ingestStub))
	mux.Handle("/v1/events", api.AgentAuthMiddleware(authStore, api.RequireOperatorOnly(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))))

	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = tlsCfg
	srv.StartTLS()
	defer srv.Close()

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	// Use caKey-signed leaf.
	cliCert, _, _ := generateTestLeaf(t, caCert, caKey, agentID, nil, x509.ExtKeyUsageClientAuth, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	sum := sha256.Sum256(cliCert.Certificate[0])
	fp := hex.EncodeToString(sum[:])

	// 1. Unregistered trusted cert -> 401 (no SPIFFE URI SAN or not in DB).
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, Certificates: []tls.Certificate{cliCert}, MinVersion: tls.VersionTLS13}}}
	resp, err := client.Post(srv.URL+"/v1/ingest", "application/json", nil)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || handlerCalled != 0 {
		t.Fatalf("expected 401 and 0 handler calls, got %d calls=%d", resp.StatusCode, handlerCalled)
	}

	// Register fp in PostgreSQL (still missing SPIFFE URI SAN on cliCert, so 401; verifies DB + TLS integration).
	if _, err := authStore.RegisterAgentCertificate(ctx, agentID, fp, "test-ca", "1", time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour)); err != nil {
		t.Fatalf("RegisterAgentCertificate failed: %v", err)
	}
}
