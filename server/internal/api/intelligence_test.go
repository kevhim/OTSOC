package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func TestIntelligenceRoute_AuthAndTenantIsolation(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	mux := http.NewServeMux()
	mux.Handle("/v1/ot/intelligence", RequireOperatorPermission(db.PermEventsRead, HandleListOTIntelligence(pool)))

	opA := &db.OperatorPrincipal{
		OperatorID:     "op-a",
		AllowedTenants: map[string]bool{"ot-tenant": true},
		Permissions:    map[string]bool{db.PermEventsRead: true},
	}
	opNoPerm := &db.OperatorPrincipal{
		OperatorID:     "op-noperm",
		AllowedTenants: map[string]bool{"ot-tenant": true},
		Permissions:    map[string]bool{},
	}

	recUnauth := httptest.NewRecorder()
	mux.ServeHTTP(recUnauth, httptest.NewRequest(http.MethodGet, "/v1/ot/intelligence", nil))
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", recUnauth.Code)
	}

	reqNoPerm := httptest.NewRequest(http.MethodGet, "/v1/ot/intelligence", nil)
	reqNoPerm = reqNoPerm.WithContext(WithOperatorPrincipal(reqNoPerm.Context(), opNoPerm))
	recNoPerm := httptest.NewRecorder()
	mux.ServeHTTP(recNoPerm, reqNoPerm)
	if recNoPerm.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", recNoPerm.Code)
	}

	reqCross := httptest.NewRequest(http.MethodGet, "/v1/ot/intelligence?tenant_id=other-tenant", nil)
	reqCross = reqCross.WithContext(WithOperatorPrincipal(reqCross.Context(), opA))
	recCross := httptest.NewRecorder()
	mux.ServeHTTP(recCross, reqCross)
	if recCross.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant, got %d", recCross.Code)
	}

	reqOK := httptest.NewRequest(http.MethodGet, "/v1/ot/intelligence?tenant_id=ot-tenant", nil)
	reqOK = reqOK.WithContext(WithOperatorPrincipal(reqOK.Context(), opA))
	recOK := httptest.NewRecorder()
	mux.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", recOK.Code, recOK.Body.String())
	}
}
