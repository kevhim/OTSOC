package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"redcyberfox/server/internal/db"
)

type operatorPrincipalCtxKey struct{}

type TokenVerifier interface {
	VerifyAccessToken(ctx context.Context, token string) (*VerifiedTokenClaims, error)
}

type OperatorResolver interface {
	ResolveOperator(ctx context.Context, issuer, subject string) (*db.OperatorPrincipal, error)
}

func WithOperatorPrincipal(ctx context.Context, p *db.OperatorPrincipal) context.Context {
	return context.WithValue(ctx, operatorPrincipalCtxKey{}, p)
}

func OperatorPrincipalFromContext(ctx context.Context) (*db.OperatorPrincipal, bool) {
	p, ok := ctx.Value(operatorPrincipalCtxKey{}).(*db.OperatorPrincipal)
	return p, ok && p != nil
}

func OperatorAuthMiddleware(verifier TokenVerifier, store OperatorResolver, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, isAgent := AgentPrincipalFromContext(r.Context()); isAgent {
			http.Error(w, "operator privileges required", http.StatusForbidden)
			return
		}
		authz := r.Header.Get("Authorization")
		if !strings.HasPrefix(authz, "Bearer ") {
			http.Error(w, "bearer token required", http.StatusUnauthorized)
			return
		}
		rawToken := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
		claims, err := verifier.VerifyAccessToken(r.Context(), rawToken)
		if err != nil {
			http.Error(w, "invalid access token", http.StatusUnauthorized)
			return
		}
		principal, err := store.ResolveOperator(r.Context(), claims.Issuer, claims.Subject)
		if err != nil {
			switch {
			case errors.Is(err, db.ErrOperatorDisabled):
				http.Error(w, "operator disabled", http.StatusForbidden)
			case errors.Is(err, db.ErrOperatorUnknown):
				http.Error(w, "operator unauthorized", http.StatusUnauthorized)
			default:
				http.Error(w, "operator registry unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		next.ServeHTTP(w, r.WithContext(WithOperatorPrincipal(r.Context(), principal)))
	})
}

func RequireOperatorPermission(permission string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, isAgent := AgentPrincipalFromContext(r.Context()); isAgent {
			http.Error(w, "operator privileges required", http.StatusForbidden)
			return
		}
		p, ok := OperatorPrincipalFromContext(r.Context())
		if !ok {
			http.Error(w, "operator authentication required", http.StatusUnauthorized)
			return
		}
		if !p.Permissions[permission] {
			http.Error(w, "insufficient operator permission", http.StatusForbidden)
			return
		}
		for _, tid := range r.URL.Query()["tenant_id"] {
			if tid != "" && !p.IsGlobalAdmin && !p.AllowedTenants[tid] {
				http.Error(w, "unauthorized tenant", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
