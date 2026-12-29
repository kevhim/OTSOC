package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
)

func mustGenTestCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "otsoc-g6-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return cert, key, pool
}

func mustGenSignedCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, serial int64, cn string, spiffeURI string, isServer bool) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if isServer {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		u, err := url.Parse(spiffeURI)
		if err != nil {
			t.Fatalf("parse spiffe URI: %v", err)
		}
		tmpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	sum := sha256.Sum256(der)
	fp := hex.EncodeToString(sum[:])
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}, fp
}

func TestMTLS_CertificateRotationAndRevocation_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := config.InitDatabase(ctx, dsn)
	if err != nil {
		t.Fatalf("InitDatabase: %v", err)
	}
	defer pool.Close()

	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	agentID := "g6-rot-" + hex.EncodeToString(rnd[:])
	tenantID := "g6-rot-tenant"
	spiffe := "spiffe://redcyberfox/agent/" + agentID

	sqlDB := stdlib.OpenDBFromPool(pool)
	defer sqlDB.Close()
	store := db.NewAgentRegistryStore(sqlDB)
	if err := store.RegisterAgent(ctx, agentID, tenantID); err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM agents WHERE agent_id = $1`, agentID)
	}()

	caCert, caKey, caPool := mustGenTestCA(t)
	srvCert, _ := mustGenSignedCert(t, caCert, caKey, 10, "127.0.0.1", "", true)
	certA, fpA := mustGenSignedCert(t, caCert, caKey, 101, agentID, spiffe, false)
	certB, fpB := mustGenSignedCert(t, caCert, caKey, 102, agentID, spiffe, false)
	certUnreg, _ := mustGenSignedCert(t, caCert, caKey, 103, agentID, spiffe, false)
	certExpired, fpExpired := mustGenSignedCert(t, caCert, caKey, 104, agentID, spiffe, false)

	now := time.Now().UTC()
	if _, err := store.RegisterAgentCertificate(ctx, agentID, fpA, "CN=otsoc-g6-test-ca", "101", now.Add(-time.Hour), now.Add(24*time.Hour)); err != nil {
		t.Fatalf("RegisterAgentCertificate A: %v", err)
	}
	if _, err := store.RegisterAgentCertificate(ctx, agentID, fpExpired, "CN=otsoc-g6-test-ca", "104", now.Add(-2*time.Hour), now.Add(-time.Minute)); err != nil {
		t.Fatalf("RegisterAgentCertificate expired: %v", err)
	}
	srv := httptest.NewUnstartedServer(api.AgentAuthMiddleware(store, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.StartTLS()
	defer srv.Close()

	doReq := func(c tls.Certificate) int {
		client := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion:   tls.VersionTLS13,
					RootCAs:      caPool,
					Certificates: []tls.Certificate{c},
				},
			},
		}
		resp, err := client.Get(srv.URL)
		if err != nil {
			t.Fatalf("mTLS GET failed: %v", err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	// 1. Cert A authenticates
	if code := doReq(certA); code != http.StatusOK {
		t.Fatalf("expected 200 for active cert A, got %d", code)
	}
	// 2. Unregistered and registry-expired certs rejected (401)
	if code := doReq(certUnreg); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unregistered cert, got %d", code)
	}
	if code := doReq(certExpired); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for registry-expired cert, got %d", code)
	}
	// 3. Register replacement Cert B (overlap) -> both A and B authenticate
	if _, err := store.RegisterAgentCertificate(ctx, agentID, fpB, "CN=otsoc-g6-test-ca", "102", now.Add(-time.Hour), now.Add(24*time.Hour)); err != nil {
		t.Fatalf("RegisterAgentCertificate B: %v", err)
	}
	if code := doReq(certB); code != http.StatusOK {
		t.Fatalf("expected 200 for active cert B, got %d", code)
	}
	if code := doReq(certA); code != http.StatusOK {
		t.Fatalf("expected 200 for active cert A during overlap with cert B, got %d", code)
	}
	// 4. Revoke Cert A -> A rejected (401), B still 200
	if err := store.RevokeAgentCertificate(ctx, fpA, "planned_rotation"); err != nil {
		t.Fatalf("RevokeAgentCertificate A: %v", err)
	}
	if code := doReq(certA); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for revoked cert A, got %d", code)
	}
	if code := doReq(certB); code != http.StatusOK {
		t.Fatalf("expected 200 for active cert B after A revoked, got %d", code)
	}
	// 5. Verify PostgreSQL revocation state
	var statusA, reasonA, statusB string
	var revokedAtA *time.Time
	if err := pool.QueryRow(ctx, `SELECT status, revoked_at, revocation_reason FROM agent_certificates WHERE sha256_fingerprint = $1`, fpA).Scan(&statusA, &revokedAtA, &reasonA); err != nil {
		t.Fatalf("query cert A state: %v", err)
	}
	if statusA != "REVOKED" || revokedAtA == nil || reasonA != "planned_rotation" {
		t.Fatalf("unexpected cert A state: status=%q revokedAt=%v reason=%q", statusA, revokedAtA, reasonA)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM agent_certificates WHERE sha256_fingerprint = $1`, fpB).Scan(&statusB); err != nil {
		t.Fatalf("query cert B state: %v", err)
	}
	if statusB != "ACTIVE" {
		t.Fatalf("expected cert B ACTIVE, got %q", statusB)
	}
}
