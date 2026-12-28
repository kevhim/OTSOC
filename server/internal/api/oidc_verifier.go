package api

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// VerifiedTokenClaims holds validated OIDC access-token claims.
type VerifiedTokenClaims struct {
	Issuer  string
	Subject string
}

// OIDCVerifier validates RS256 OIDC access tokens against a trusted JWKS endpoint.
type OIDCVerifier struct {
	Issuer     string
	Audience   string
	JWKSURL    string
	HTTPClient *http.Client
	ClockSkew  time.Duration

	mu   sync.RWMutex
	keys map[string]*rsa.PublicKey
}

func NewOIDCVerifier(issuer, audience, jwksURL string) *OIDCVerifier {
	return &OIDCVerifier{
		Issuer:     issuer,
		Audience:   audience,
		JWKSURL:    jwksURL,
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		ClockSkew:  30 * time.Second,
		keys:       make(map[string]*rsa.PublicKey),
	}
}

func (v *OIDCVerifier) refreshJWKS(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.JWKSURL, nil)
	if err != nil {
		return err
	}
	resp, err := v.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks endpoint returned %d", resp.StatusCode)
	}
	var doc struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			N   string `json:"n"`
			E   string `json:"e"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return err
	}
	parsed := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" || k.Kid == "" {
			continue
		}
		nb, err1 := base64.RawURLEncoding.DecodeString(k.N)
		eb, err2 := base64.RawURLEncoding.DecodeString(k.E)
		if err1 != nil || err2 != nil {
			continue
		}
		eInt := new(big.Int).SetBytes(eb).Int64()
		parsed[k.Kid] = &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: int(eInt)}
	}
	v.mu.Lock()
	v.keys = parsed
	v.mu.Unlock()
	return nil
}

func (v *OIDCVerifier) getKey(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	v.mu.RLock()
	k := v.keys[kid]
	v.mu.RUnlock()
	if k != nil {
		return k, nil
	}
	if err := v.refreshJWKS(ctx); err != nil {
		return nil, err
	}
	v.mu.RLock()
	k = v.keys[kid]
	v.mu.RUnlock()
	if k == nil {
		return nil, fmt.Errorf("unknown kid %q", kid)
	}
	return k, nil
}

func (v *OIDCVerifier) VerifyAccessToken(ctx context.Context, token string) (*VerifiedTokenClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("malformed JWT")
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("decode header: %w", err)
	}
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return nil, fmt.Errorf("parse header: %w", err)
	}
	if hdr.Alg != "RS256" {
		return nil, fmt.Errorf("unsupported alg %q", hdr.Alg)
	}
	pub, err := v.getKey(ctx, hdr.Kid)
	if err != nil {
		return nil, err
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("decode signature: %w", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig); err != nil {
		return nil, fmt.Errorf("invalid signature: %w", err)
	}

	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("decode claims: %w", err)
	}
	var claims struct {
		Iss string          `json:"iss"`
		Sub string          `json:"sub"`
		Aud json.RawMessage `json:"aud"`
		Exp int64           `json:"exp"`
		Nbf int64           `json:"nbf"`
	}
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return nil, fmt.Errorf("parse claims: %w", err)
	}
	if claims.Iss != v.Issuer || claims.Sub == "" {
		return nil, fmt.Errorf("invalid issuer or subject")
	}
	if !hasAudience(claims.Aud, v.Audience) {
		return nil, fmt.Errorf("invalid audience")
	}
	now := time.Now().UTC()
	if claims.Exp == 0 || now.After(time.Unix(claims.Exp, 0).Add(v.ClockSkew)) {
		return nil, fmt.Errorf("token expired")
	}
	if claims.Nbf != 0 && now.Before(time.Unix(claims.Nbf, 0).Add(-v.ClockSkew)) {
		return nil, fmt.Errorf("token not yet valid")
	}
	return &VerifiedTokenClaims{Issuer: claims.Iss, Subject: claims.Sub}, nil
}

func hasAudience(raw json.RawMessage, expected string) bool {
	if expected == "" || len(raw) == 0 {
		return false
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return single == expected
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		for _, a := range list {
			if a == expected {
				return true
			}
		}
	}
	return false
}
