package forwarder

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
)

func genTestCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "fwd-test-ca"},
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
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func genTestLeaf(t *testing.T, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, ips []net.IP, eku x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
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

func TestNewForwarderWithTLS_ConfigValidation(t *testing.T) {
	if _, err := NewForwarderWithTLS("https://127.0.0.1:8443", "t1", nil, TLSConfig{CertFile: "only-cert.pem"}); err == nil {
		t.Fatalf("expected error when CertFile is set without KeyFile")
	}
	if _, err := NewForwarderWithTLS("https://127.0.0.1:8443", "t1", nil, TLSConfig{CAFile: filepath.Join(t.TempDir(), "missing.pem")}); err == nil {
		t.Fatalf("expected error when CAFile does not exist")
	}
}

func TestForwarderMTLS_EndToEndHandshake(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey, caPEM := genTestCA(t)
	srvCert, _, _ := genTestLeaf(t, caCert, caKey, "127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth)
	_, cliCertPEM, cliKeyPEM := genTestLeaf(t, caCert, caKey, "agent-1", nil, x509.ExtKeyUsageClientAuth)

	caFile := filepath.Join(dir, "ca.crt")
	cliCertFile := filepath.Join(dir, "cli.crt")
	cliKeyFile := filepath.Join(dir, "cli.key")
	_ = os.WriteFile(caFile, caPEM, 0600)
	_ = os.WriteFile(cliCertFile, cliCertPEM, 0600)
	_ = os.WriteFile(cliKeyFile, cliKeyPEM, 0600)

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 {
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		Certificates: []tls.Certificate{srvCert},
	}
	srv.StartTLS()
	defer srv.Close()

	// 1. Valid mTLS forwarder succeeds with TLS 1.3.
	fwd, err := NewForwarderWithTLS(srv.URL, "t1", nil, TLSConfig{
		CertFile: cliCertFile,
		KeyFile:  cliKeyFile,
		CAFile:   caFile,
	})
	if err != nil {
		t.Fatalf("NewForwarderWithTLS failed: %v", err)
	}
	resp, err := fwd.httpClient.Get(srv.URL + "/v1/ingest")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected valid mTLS GET to succeed with TLS 1.3, got resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 2. Missing client cert rejected by mTLS server.
	noCertFwd, err := NewForwarderWithTLS(srv.URL, "t1", nil, TLSConfig{CAFile: caFile})
	if err != nil {
		t.Fatalf("NewForwarderWithTLS (no client cert) failed: %v", err)
	}
	if _, err := noCertFwd.httpClient.Get(srv.URL + "/v1/ingest"); err == nil {
		t.Fatalf("expected missing client cert to fail mTLS handshake")
	}
}
