package otsensor

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func writeTestCerts(t *testing.T, dir string) (caFile, srvCertFile, srvKeyFile, cliCertFile, cliKeyFile string) {
	t.Helper()
	caKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "OTSOC-Test-CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	caFile = filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600)

	issue := func(cn string, isServer bool, serial int64) (string, string) {
		k, _ := rsa.GenerateKey(rand.Reader, 2048)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		}
		if isServer {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			tmpl.DNSNames = []string{"localhost"}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, _ := x509.CreateCertificate(rand.Reader, tmpl, caTmpl, &k.PublicKey, caKey)
		cf := filepath.Join(dir, cn+".crt")
		kf := filepath.Join(dir, cn+".key")
		_ = os.WriteFile(cf, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
		_ = os.WriteFile(kf, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)}), 0o600)
		return cf, kf
	}

	srvCertFile, srvKeyFile = issue("server", true, 2)
	cliCertFile, cliKeyFile = issue("otsensor-01", false, 3)
	return
}

func TestEndToEnd_MTLSForwarderAndBackpressure(t *testing.T) {
	dir := t.TempDir()
	caFile, srvCertFile, srvKeyFile, cliCertFile, cliKeyFile := writeTestCerts(t, dir)

	caPEM, _ := os.ReadFile(caFile)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	srvCert, _ := tls.LoadX509KeyPair(srvCertFile, srvKeyFile)

	var mu sync.Mutex
	var received []events.CanonicalEvent
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/ingest" && r.URL.Path != "/v1/ingest/v1/ingest" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var ev events.CanonicalEvent
		if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, ev)
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.StartTLS()
	defer srv.Close()

	// Negative mTLS check: client without cert must fail TLS handshake
	noCertClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool}}}
	if resp, err := noCertClient.Get(srv.URL + "/v1/ingest"); err == nil {
		resp.Body.Close()
		t.Fatalf("expected mTLS rejection without client certificate")
	}

	// Durable SQLite + StreamLogOnce + ForwarderWithTLS
	store := storage.NewSQLiteStorage(filepath.Join(dir, "sensor.db"), "otsensor-01", 50*1024*1024)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("store.Init failed: %v", err)
	}
	defer store.Close()

	zeekLog := filepath.Join(dir, "conn.log")
	zeekCP := filepath.Join(dir, "zeek.cp.json")
	_ = os.WriteFile(zeekLog, []byte(`{"ts":1700000000.5,"uid":"C1","id.orig_h":"172.28.20.20","id.orig_p":45000,"id.resp_h":"172.28.20.10","id.resp_p":5020,"proto":"tcp","service":"modbus","conn_state":"SF"}`+"\n"), 0o600)

	// Backpressure check: simulated queue-full error must NOT advance checkpoint
	errQueueFull := errors.New("queue full")
	metrics := &SensorMetrics{QueueCapacity: 200}
	_, err := StreamLogOnce(zeekLog, zeekCP, "zeek", "otsensor-01", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		metrics.RecordEnqueue(false, true, 200)
		return errQueueFull
	})
	if !errors.Is(err, errQueueFull) {
		t.Fatalf("expected errQueueFull, got %v", err)
	}
	cpAfterFull, _ := LoadCheckpoint(zeekCP)
	if cpAfterFull.Offset != 0 || metrics.QueueFullEvents.Load() != 1 {
		t.Fatalf("checkpoint advanced or metric missing on ErrQueueFull: offset=%d full=%d", cpAfterFull.Offset, metrics.QueueFullEvents.Load())
	}

	// Normal durable commit + mTLS forwarder delivery
	_, err = StreamLogOnce(zeekLog, zeekCP, "zeek", "otsensor-01", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		if err := store.Store(context.Background(), &ev); err != nil {
			metrics.SQLitePersistErrors.Add(1)
			return err
		}
		metrics.SQLitePersistOK.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamLogOnce failed: %v", err)
	}

	fwd, err := forwarder.NewForwarderWithTLS(srv.URL+"/v1/ingest", "ot-tenant", store, forwarder.TLSConfig{
		CertFile: cliCertFile,
		KeyFile:  cliKeyFile,
		CAFile:   caFile,
	})
	if err != nil {
		t.Fatalf("NewForwarderWithTLS failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go fwd.Start(ctx)
	fwd.Wakeup()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(received)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].Source != "zeek" || received[0].SeqNo <= 0 {
		t.Fatalf("expected 1 persisted & forwarded zeek event with SeqNo>0, got %+v", received)
	}
}
