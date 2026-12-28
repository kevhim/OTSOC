package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/server/internal/config"
)

func generateTestCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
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
	cert, _ := x509.ParseCertificate(der)
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return cert, key, pemBytes
}

func generateTestLeaf(t *testing.T, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, ips []net.IP, eku x509.ExtKeyUsage, notBefore, notAfter time.Time) (tls.Certificate, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalECPrivateKey(key)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return tlsCert, certPEM, keyPEM
}

func TestBuildServerTLSConfig_PlaintextGuards(t *testing.T) {
	if _, err := buildServerTLSConfig(config.Config{APIAddr: "0.0.0.0:8081"}); err == nil {
		t.Fatalf("expected non-loopback plaintext to fail")
	}
	if _, err := buildServerTLSConfig(config.Config{APIAddr: "127.0.0.1:8081", AllowInsecureLoopback: false}); err == nil {
		t.Fatalf("expected loopback plaintext without AllowInsecureLoopback to fail")
	}
	tlsCfg, err := buildServerTLSConfig(config.Config{APIAddr: "127.0.0.1:8081", AllowInsecureLoopback: true})
	if err != nil || tlsCfg != nil {
		t.Fatalf("expected explicit loopback dev mode to succeed with nil tlsCfg, got tlsCfg=%v err=%v", tlsCfg, err)
	}
}

func TestServerMTLS_HandshakeEnforcement(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey, caPEM := generateTestCA(t)
	_, _, _ = caCert, caKey, caPEM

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

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = tlsCfg
	srv.StartTLS()
	defer srv.Close()

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	// 1. Missing client cert -> rejected at TLS handshake.
	noCertClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, MinVersion: tls.VersionTLS13}}}
	if _, err := noCertClient.Get(srv.URL); err == nil {
		t.Fatalf("expected missing client cert to fail TLS handshake")
	}

	// 2. Untrusted CA client cert -> rejected at TLS handshake.
	badCA, badCAKey, _ := generateTestCA(t)
	badClientCert, _, _ := generateTestLeaf(t, badCA, badCAKey, "agent-bad", nil, x509.ExtKeyUsageClientAuth, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	badClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, Certificates: []tls.Certificate{badClientCert}, MinVersion: tls.VersionTLS13}}}
	if _, err := badClient.Get(srv.URL); err == nil {
		t.Fatalf("expected untrusted client cert to fail TLS handshake")
	}

	// 3. Expired client cert -> rejected at TLS handshake.
	expCert, _, _ := generateTestLeaf(t, caCert, caKey, "agent-exp", nil, x509.ExtKeyUsageClientAuth, time.Now().Add(-48*time.Hour), time.Now().Add(-24*time.Hour))
	expClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, Certificates: []tls.Certificate{expCert}, MinVersion: tls.VersionTLS13}}}
	if _, err := expClient.Get(srv.URL); err == nil {
		t.Fatalf("expected expired client cert to fail TLS handshake")
	}

	// 4. Valid client cert -> succeeds.
	okCert, _, _ := generateTestLeaf(t, caCert, caKey, "agent-ok", nil, x509.ExtKeyUsageClientAuth, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	okClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, Certificates: []tls.Certificate{okCert}, MinVersion: tls.VersionTLS13}}}
	resp, err := okClient.Get(srv.URL)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected valid mTLS request to succeed, got resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()
}
