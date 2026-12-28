package api

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"redcyberfox/server/internal/db"
)

type agentPrincipalCtxKey struct{}

// AgentAuthenticator validates a verified mTLS peer certificate against the registry.
type AgentAuthenticator interface {
	AuthenticateAgentCertificate(ctx context.Context, agentID, fingerprint string, now time.Time) (*db.AgentPrincipal, error)
}

// WithAgentPrincipal binds an authenticated AgentPrincipal into ctx.
func WithAgentPrincipal(ctx context.Context, p *db.AgentPrincipal) context.Context {
	return context.WithValue(ctx, agentPrincipalCtxKey{}, p)
}

// AgentPrincipalFromContext returns the authenticated AgentPrincipal, if present.
func AgentPrincipalFromContext(ctx context.Context) (*db.AgentPrincipal, bool) {
	p, ok := ctx.Value(agentPrincipalCtxKey{}).(*db.AgentPrincipal)
	return p, ok && p != nil
}

// ExtractAgentSPIFFEID extracts the canonical spiffe://redcyberfox/agent/<agent_id> URI SAN.
// It rejects missing, multiple, malformed, or wrong-trust-domain URI SANs and never falls back to CN.
func ExtractAgentSPIFFEID(cert *x509.Certificate) (string, error) {
	if cert == nil {
		return "", fmt.Errorf("nil certificate")
	}
	if len(cert.URIs) != 1 {
		return "", fmt.Errorf("expected exactly 1 URI SAN, got %d", len(cert.URIs))
	}
	u := cert.URIs[0]
	if u.Scheme != "spiffe" || u.Host != "redcyberfox" {
		return "", fmt.Errorf("invalid SPIFFE trust domain: %q", u.String())
	}
	const prefix = "/agent/"
	if !strings.HasPrefix(u.Path, prefix) {
		return "", fmt.Errorf("invalid SPIFFE agent path: %q", u.Path)
	}
	agentID := strings.TrimPrefix(u.Path, prefix)
	if agentID == "" || strings.Contains(agentID, "/") {
		return "", fmt.Errorf("invalid agent_id in SPIFFE URI: %q", u.String())
	}
	return agentID, nil
}

// AgentAuthMiddleware enforces mTLS peer certificate registration, active status, and revocation.
func AgentAuthMiddleware(store AgentAuthenticator, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "client certificate required", http.StatusUnauthorized)
			return
		}
		cert := r.TLS.PeerCertificates[0]
		agentID, err := ExtractAgentSPIFFEID(cert)
		if err != nil {
			http.Error(w, "invalid client certificate identity", http.StatusUnauthorized)
			return
		}
		sum := sha256.Sum256(cert.Raw)
		fp := hex.EncodeToString(sum[:])

		principal, err := store.AuthenticateAgentCertificate(r.Context(), agentID, fp, time.Now().UTC())
		if err != nil {
			switch {
			case errors.Is(err, db.ErrAgentDisabled):
				http.Error(w, "agent disabled", http.StatusForbidden)
			case errors.Is(err, db.ErrCertUnregistered), errors.Is(err, db.ErrCertRevoked), errors.Is(err, db.ErrCertExpired):
				http.Error(w, "certificate unauthorized", http.StatusUnauthorized)
			default:
				http.Error(w, "authentication registry unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		next.ServeHTTP(w, r.WithContext(WithAgentPrincipal(r.Context(), principal)))
	})
}

// RequireOperatorOnly is the fail-closed fallback used when OIDC operator authentication
// is not configured: it rejects authenticated agent principals with 403 and other requests with 401.
func RequireOperatorOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, isAgent := AgentPrincipalFromContext(r.Context()); isAgent {
			http.Error(w, "operator privileges required", http.StatusForbidden)
			return
		}
		http.Error(w, "operator authentication required", http.StatusUnauthorized)
	})
}

// resolveAuthorizedTenantID derives tenant_id from the authenticated AgentPrincipal
// when present, rejecting any mismatched query or header tenant_id with 403 Forbidden.
func resolveAuthorizedTenantID(r *http.Request) (string, int, string) {
	if p, ok := AgentPrincipalFromContext(r.Context()); ok {
		for _, q := range r.URL.Query()["tenant_id"] {
			if q != "" && q != p.TenantID {
				return "", http.StatusForbidden, "Forbidden: tenant_id mismatch"
			}
		}
		for _, h := range r.Header.Values("X-Tenant-ID") {
			if h != "" && h != p.TenantID {
				return "", http.StatusForbidden, "Forbidden: X-Tenant-ID mismatch"
			}
		}
		return p.TenantID, 0, ""
	}
	return r.URL.Query().Get("tenant_id"), 0, ""
}
