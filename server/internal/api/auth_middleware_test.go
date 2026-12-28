package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"redcyberfox/server/internal/db"
)

type stubAgentAuth struct {
	principal *db.AgentPrincipal
	err       error
}

func (s stubAgentAuth) AuthenticateAgentCertificate(ctx context.Context, agentID, fingerprint string, now time.Time) (*db.AgentPrincipal, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.principal, nil
}

func TestExtractAgentSPIFFEID(t *testing.T) {
	uOK, _ := url.Parse("spiffe://redcyberfox/agent/agent-01")
	uBadDomain, _ := url.Parse("spiffe://other/agent/agent-01")
	uBadPath, _ := url.Parse("spiffe://redcyberfox/operator/op-01")

	if id, err := ExtractAgentSPIFFEID(&x509.Certificate{URIs: []*url.URL{uOK}}); err != nil || id != "agent-01" {
		t.Fatalf("expected agent-01, got %q err=%v", id, err)
	}
	if _, err := ExtractAgentSPIFFEID(&x509.Certificate{Subject: pkix.Name{CommonName: "agent-01"}}); err == nil {
		t.Fatalf("expected CN-only cert to be rejected")
	}
	if _, err := ExtractAgentSPIFFEID(&x509.Certificate{URIs: []*url.URL{uBadDomain}}); err == nil {
		t.Fatalf("expected wrong trust domain to be rejected")
	}
	if _, err := ExtractAgentSPIFFEID(&x509.Certificate{URIs: []*url.URL{uBadPath}}); err == nil {
		t.Fatalf("expected wrong path to be rejected")
	}
	if _, err := ExtractAgentSPIFFEID(&x509.Certificate{URIs: []*url.URL{uOK, uOK}}); err == nil {
		t.Fatalf("expected multiple URI SANs to be rejected")
	}
}

func TestAgentAuthMiddleware_StatesAndOperatorDenial(t *testing.T) {
	uOK, _ := url.Parse("spiffe://redcyberfox/agent/agent-01")
	cert := &x509.Certificate{Raw: []byte("dummy-der"), URIs: []*url.URL{uOK}}
	tlsState := &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{cert},
		VerifiedChains:   [][]*x509.Certificate{{cert}},
	}

	cases := []struct {
		name     string
		auth     stubAgentAuth
		wantCode int
	}{
		{"active", stubAgentAuth{principal: &db.AgentPrincipal{AgentID: "agent-01", TenantID: "t1"}}, http.StatusOK},
		{"unregistered", stubAgentAuth{err: db.ErrCertUnregistered}, http.StatusUnauthorized},
		{"revoked", stubAgentAuth{err: db.ErrCertRevoked}, http.StatusUnauthorized},
		{"disabled", stubAgentAuth{err: db.ErrAgentDisabled}, http.StatusForbidden},
		{"db_unavailable", stubAgentAuth{err: errors.New("db down")}, http.StatusServiceUnavailable},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := AgentAuthMiddleware(tc.auth, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				p, ok := AgentPrincipalFromContext(r.Context())
				if !ok || p.AgentID != "agent-01" || p.TenantID != "t1" {
					t.Fatalf("expected principal in context, got %+v ok=%v", p, ok)
				}
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(http.MethodPost, "/v1/ingest", nil)
			req.TLS = tlsState
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.wantCode {
				t.Fatalf("got status %d, want %d", rr.Code, tc.wantCode)
			}
		})
	}

	// Operator-only route must deny authenticated agent with 403.
	opHandler := AgentAuthMiddleware(stubAgentAuth{principal: &db.AgentPrincipal{AgentID: "agent-01", TenantID: "t1"}},
		RequireOperatorOnly(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})),
	)
	req := httptest.NewRequest(http.MethodGet, "/v1/events", nil)
	req.TLS = tlsState
	rr := httptest.NewRecorder()
	opHandler.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for agent on operator-only route, got %d", rr.Code)
	}
}
