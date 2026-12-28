package api

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"redcyberfox/server/internal/db"
)

type stubOpResolver struct {
	principal *db.OperatorPrincipal
	err       error
}

func (s stubOpResolver) ResolveOperator(ctx context.Context, issuer, subject string) (*db.OperatorPrincipal, error) {
	return s.principal, s.err
}

func signTestJWT(t *testing.T, priv *rsa.PrivateKey, alg, kid, iss, sub, aud string, exp int64) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": alg, "kid": kid, "typ": "JWT"})
	claims, _ := json.Marshal(map[string]interface{}{"iss": iss, "sub": sub, "aud": aud, "exp": exp})
	hEnc := base64.RawURLEncoding.EncodeToString(hdr)
	cEnc := base64.RawURLEncoding.EncodeToString(claims)
	signingInput := hEnc + "." + cEnc
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestOIDCAndOperatorPermissionMiddleware(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen rsa key: %v", err)
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"keys": []map[string]string{{
				"kty": "RSA",
				"kid": "k1",
				"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
			}},
		})
	}))
	defer jwksSrv.Close()

	verifier := NewOIDCVerifier("https://idp.example.com", "redcyberfox-api", jwksSrv.URL)
	viewer := &db.OperatorPrincipal{
		OperatorID:     "op-viewer",
		Role:           "VIEWER",
		Permissions:    db.PermissionsForRole("VIEWER", false),
		AllowedTenants: map[string]bool{"tenant-a": true},
	}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	eventsH := OperatorAuthMiddleware(verifier, stubOpResolver{principal: viewer}, RequireOperatorPermission(db.PermEventsRead, okHandler))
	retentionH := OperatorAuthMiddleware(verifier, stubOpResolver{principal: viewer}, RequireOperatorPermission(db.PermRetentionRead, okHandler))

	tok := signTestJWT(t, priv, "RS256", "k1", "https://idp.example.com", "sub-1", "redcyberfox-api", time.Now().Add(time.Hour).Unix())

	// 1. Viewer allowed /v1/events?tenant_id=tenant-a.
	r1 := httptest.NewRequest(http.MethodGet, "/v1/events?tenant_id=tenant-a", nil)
	r1.Header.Set("Authorization", "Bearer "+tok)
	rr1 := httptest.NewRecorder()
	eventsH.ServeHTTP(rr1, r1)
	if rr1.Code != http.StatusOK {
		t.Fatalf("expected 200 for viewer on tenant-a events, got %d", rr1.Code)
	}

	// 2. Viewer denied /v1/events?tenant_id=tenant-b (403).
	r2 := httptest.NewRequest(http.MethodGet, "/v1/events?tenant_id=tenant-b", nil)
	r2.Header.Set("Authorization", "Bearer "+tok)
	rr2 := httptest.NewRecorder()
	eventsH.ServeHTTP(rr2, r2)
	if rr2.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer on tenant-b events, got %d", rr2.Code)
	}

	// 3. Viewer denied /v1/retention/readiness (403).
	r3 := httptest.NewRequest(http.MethodGet, "/v1/retention/readiness", nil)
	r3.Header.Set("Authorization", "Bearer "+tok)
	rr3 := httptest.NewRecorder()
	retentionH.ServeHTTP(rr3, r3)
	if rr3.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer on retention readiness, got %d", rr3.Code)
	}

	// 4. Expired token -> 401.
	expTok := signTestJWT(t, priv, "RS256", "k1", "https://idp.example.com", "sub-1", "redcyberfox-api", time.Now().Add(-time.Hour).Unix())
	r4 := httptest.NewRequest(http.MethodGet, "/v1/events", nil)
	r4.Header.Set("Authorization", "Bearer "+expTok)
	rr4 := httptest.NewRecorder()
	eventsH.ServeHTTP(rr4, r4)
	if rr4.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for expired token, got %d", rr4.Code)
	}
}
