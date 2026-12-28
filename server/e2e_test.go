//go:build e2e

package main

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

func pollForCondition(t *testing.T, description string, check func() bool) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			t.Fatalf("Timeout waiting for condition: %s", description)
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

func startEphemeralJWKSServer(t *testing.T, addr string) (*rsa.PrivateKey, func()) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("Failed to generate ephemeral RSA key: %v", err)
	}

	jwksPayload, err := json.Marshal(map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"kid": "e2e-key-1",
				"use": "sig",
				"alg": "RS256",
				"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
			},
		},
	})
	if err != nil {
		t.Fatalf("Failed to marshal JWKS: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/jwks.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksPayload)
	})

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("Failed to listen for JWKS server on %s: %v", addr, err)
	}
	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(ln)
	}()

	return priv, func() {
		_ = srv.Close()
	}
}

func signE2EJWT(t *testing.T, priv *rsa.PrivateKey, issuer, audience, subject string) string {
	t.Helper()
	headerJSON, _ := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
		"kid": "e2e-key-1",
	})
	now := time.Now().UTC()
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss": issuer,
		"aud": audience,
		"sub": subject,
		"iat": now.Add(-10 * time.Second).Unix(),
		"exp": now.Add(5 * time.Minute).Unix(),
	})

	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("Failed to sign E2E JWT: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func buildE2EMTLSClients(t *testing.T) (mtlsClient *http.Client, tlsOnlyClient *http.Client) {
	t.Helper()
	caPath := os.Getenv("E2E_TLS_CA_FILE")
	certPath := os.Getenv("E2E_TLS_CERT_FILE")
	keyPath := os.Getenv("E2E_TLS_KEY_FILE")
	if caPath == "" || certPath == "" || keyPath == "" {
		t.Fatalf("E2E_TLS_CA_FILE, E2E_TLS_CERT_FILE, and E2E_TLS_KEY_FILE must be set")
	}

	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("Failed reading E2E_TLS_CA_FILE: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatalf("Failed parsing E2E_TLS_CA_FILE")
	}

	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("Failed loading E2E client cert/key: %v", err)
	}

	mtlsClient = &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS13,
				RootCAs:      pool,
				Certificates: []tls.Certificate{cert},
			},
		},
	}

	tlsOnlyClient = &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS13,
				RootCAs:    pool,
			},
		},
	}

	return mtlsClient, tlsOnlyClient
}

func doOperatorGET(client *http.Client, url, bearerToken string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	return client.Do(req)
}

func TestE2EFlow(t *testing.T) {
	jwksAddr := os.Getenv("E2E_JWKS_ADDR")
	if jwksAddr == "" {
		jwksAddr = "127.0.0.1:18089"
	}
	issuer := os.Getenv("E2E_OIDC_ISSUER")
	if issuer == "" {
		issuer = "https://e2e-oidc.local"
	}
	audience := os.Getenv("E2E_OIDC_AUDIENCE")
	if audience == "" {
		audience = "redcyberfox-api"
	}

	privKey, stopJWKS := startEphemeralJWKSServer(t, jwksAddr)
	defer stopJWKS()

	token := signE2EJWT(t, privKey, issuer, audience, "e2e-operator-subject")
	client, tlsOnlyClient := buildE2EMTLSClients(t)

	const baseURL = "https://localhost:8081"

	// Negative security checks:
	// a) Missing client certificate must be rejected at TLS handshake.
	if resp, err := tlsOnlyClient.Get(baseURL + "/v1/events?tenant_id=e2e-tenant"); err == nil {
		resp.Body.Close()
		t.Fatalf("Expected mTLS handshake failure without client certificate, got HTTP %d", resp.StatusCode)
	}

	// b) Missing operator Bearer token must be rejected with 401.
	respNoTok, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=e2e-tenant", "")
	if err != nil {
		t.Fatalf("API server not reachable over mTLS: %v", err)
	}
	respNoTok.Body.Close()
	if respNoTok.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Expected 401 Unauthorized without Bearer token, got %d", respNoTok.StatusCode)
	}

	// c) Invalid operator Bearer token must be rejected with 401.
	respBadTok, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=e2e-tenant", "invalid.jwt.token")
	if err != nil {
		t.Fatalf("Failed invalid-token check: %v", err)
	}
	respBadTok.Body.Close()
	if respBadTok.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Expected 401 Unauthorized with invalid Bearer token, got %d", respBadTok.StatusCode)
	}

	// d) Cross-tenant operator access must be rejected with 403.
	respCrossTenant, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=other-tenant", token)
	if err != nil {
		t.Fatalf("Failed cross-tenant check: %v", err)
	}
	respCrossTenant.Body.Close()
	if respCrossTenant.StatusCode != http.StatusForbidden {
		t.Fatalf("Expected 403 Forbidden for unassigned tenant, got %d", respCrossTenant.StatusCode)
	}

	// Valid operator check on assigned tenant.
	resp, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=e2e-tenant", token)
	if err != nil {
		t.Fatalf("API server not reachable for authorized operator: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected 200 OK for authorized operator, got %d", resp.StatusCode)
	}

	// 1. Ingest a normal event
	eventID := uuid.New().String()
	now := time.Now().UTC()
	seqNo := int64(time.Now().UnixNano())
	ev := events.CanonicalEvent{
		EventID:       eventID,
		TenantID:      "e2e-tenant",
		SiteID:        "e2e-site",
		OccurredAt:    now,
		SeqNo:         seqNo,
		Source:        "e2e-test",
		Category:      "test",
		Severity:      "INFO",
		SchemaVersion: "1.0.0",
	}

	payload, _ := json.Marshal(ev)
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/ingest?tenant_id=e2e-tenant", bytes.NewBuffer(payload))
	req.Header.Set("Content-Type", "application/json")

	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("Failed to ingest event: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("Expected status 202 Accepted, got %d", resp.StatusCode)
	}

	// 2 & 3. Wait for worker to process and verify event is available
	pollForCondition(t, "event to be processed and available in API", func() bool {
		resp, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=e2e-tenant", token)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}

		var fetchedEvents []events.CanonicalEvent
		if err := json.NewDecoder(resp.Body).Decode(&fetchedEvents); err != nil {
			return false
		}

		duplicateCount := 0
		for _, fe := range fetchedEvents {
			if fe.EventID == eventID {
				duplicateCount++
			}
		}

		if duplicateCount > 1 {
			t.Errorf("Duplicate events generated! Expected exactly 1, got %d", duplicateCount)
			return true
		}

		return duplicateCount == 1
	})

	// 3b. Test Invalid Event
	invalidEv := ev
	invalidEv.EventID = "invalid-uuid-format"
	invalidPayload, _ := json.Marshal(invalidEv)
	reqInv, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/ingest?tenant_id=e2e-tenant", bytes.NewBuffer(invalidPayload))
	reqInv.Header.Set("Content-Type", "application/json")
	respInv, err := client.Do(reqInv)
	if err != nil {
		t.Fatalf("Failed to ingest invalid event: %v", err)
	}
	respInv.Body.Close()
	if respInv.StatusCode != http.StatusBadRequest {
		t.Errorf("Expected status 400 Bad Request for invalid event, got %d", respInv.StatusCode)
	}

	// 4. Test duplicate event idempotency (ON CONFLICT DO NOTHING)
	reqDup, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/ingest?tenant_id=e2e-tenant", bytes.NewBuffer(payload))
	reqDup.Header.Set("Content-Type", "application/json")
	resp, err = client.Do(reqDup)
	if err != nil {
		t.Fatalf("Failed to ingest duplicate event: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusConflict {
		t.Fatalf("Expected duplicate ingest to return 202 Accepted or 409 Conflict, got %d", resp.StatusCode)
	}

	pollForCondition(t, "duplicate event to be processed", func() bool {
		resp, err := doOperatorGET(client, baseURL+"/v1/events?tenant_id=e2e-tenant", token)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var fetchedEvents []events.CanonicalEvent
		return json.NewDecoder(resp.Body).Decode(&fetchedEvents) == nil
	})

	// 5. Test Alert Generation (severity CRITICAL)
	alertEventID := uuid.New().String()
	alertEv := ev
	alertEv.EventID = alertEventID
	alertEv.SeqNo = seqNo + 1
	alertEv.Severity = "CRITICAL"

	payload, _ = json.Marshal(alertEv)
	req, _ = http.NewRequest(http.MethodPost, baseURL+"/v1/ingest?tenant_id=e2e-tenant", bytes.NewBuffer(payload))
	req.Header.Set("Content-Type", "application/json")

	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("Failed to ingest alert event: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("Expected status 202 Accepted for alert event, got %d", resp.StatusCode)
	}

	pollForCondition(t, "alert to be generated and available", func() bool {
		resp, err := doOperatorGET(client, baseURL+"/v1/alerts?tenant_id=e2e-tenant", token)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}

		var fetchedAlerts []events.Alert
		if err := json.NewDecoder(resp.Body).Decode(&fetchedAlerts); err != nil {
			return false
		}

		for _, fa := range fetchedAlerts {
			if fa.EventID == alertEventID {
				return true
			}
		}
		return false
	})

	// 6. Dedicated scan-status persistence, post-commit receipt, conflict handling, and device isolation.
	genID := uuid.New().String()
	stID := events.DeterministicScanStatusID("e2e-tenant", eventID)
	statusObj := events.DurableScanStatus{
		StatusID:           stID,
		TenantID:           "e2e-tenant",
		DeviceID:           "e2e-device-01",
		StreamGenerationID: genID,
		SourceEventID:      eventID,
		SourceSeqNo:        1,
		ScanStatus:         events.ScanStatusCompleteWithFindings,
		TotalRules:         2,
		RulesEvaluated:     2,
		FindingsCount:      1,
		PartialReasons:     []string{},
		Errors:             []string{},
		DurationMS:         5,
	}
	statusReqBytes, _ := json.Marshal(events.ScanStatusBatchRequest{
		DeviceID: "e2e-device-01",
		Statuses: []events.DurableScanStatus{statusObj},
	})
	statusResp, err := client.Post(baseURL+"/v1/scan-statuses?tenant_id=e2e-tenant", "application/json", bytes.NewReader(statusReqBytes))
	if err != nil {
		t.Fatalf("Failed to submit scan status: %v", err)
	}
	defer statusResp.Body.Close()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("Expected HTTP 200 OK after durable scan-status commit, got %d", statusResp.StatusCode)
	}
	var parsedStatusResp events.ScanStatusBatchResponse
	if err := json.NewDecoder(statusResp.Body).Decode(&parsedStatusResp); err != nil {
		t.Fatalf("Failed decoding scan-status response: %v", err)
	}
	if !parsedStatusResp.DBCommitted || len(parsedStatusResp.CommittedStatusIDs) != 1 || parsedStatusResp.CommittedStatusIDs[0] != stID {
		t.Fatalf("Unexpected scan-status commit response: %+v", parsedStatusResp)
	}

	// Cross-device receipt query must NOT confirm e2e-device-01's status.
	sha, _ := statusObj.PayloadSHA256()
	wrongDevReceipt, _ := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: "e2e-other-device",
		Statuses: []events.ScanStatusReceiptQuery{{StatusID: stID, PayloadSHA256: sha}},
	})
	recWrongResp, err := client.Post(baseURL+"/v1/scan-statuses/receipts?tenant_id=e2e-tenant", "application/json", bytes.NewReader(wrongDevReceipt))
	if err != nil {
		t.Fatalf("Failed querying cross-device receipt: %v", err)
	}
	defer recWrongResp.Body.Close()
	var parsedWrongRec events.ScanStatusBatchResponse
	_ = json.NewDecoder(recWrongResp.Body).Decode(&parsedWrongRec)
	if len(parsedWrongRec.CommittedStatusIDs) != 0 {
		t.Fatalf("Cross-device receipt leaked committed status: %+v", parsedWrongRec)
	}
}
