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

func TestSearchRoute_AuthPermissionsValidationAndTenantIsolation(t *testing.T) {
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
	mux.Handle("/v1/search", RequireOperatorPermission(db.PermEventsRead, HandleSearch(pool)))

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

	// 1. Unauthenticated -> 401
	recUnauth := httptest.NewRecorder()
	mux.ServeHTTP(recUnauth, httptest.NewRequest(http.MethodGet, "/v1/search?q=modbus", nil))
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", recUnauth.Code)
	}

	// 2. Missing permission -> 403
	reqNoPerm := httptest.NewRequest(http.MethodGet, "/v1/search?q=modbus", nil)
	reqNoPerm = reqNoPerm.WithContext(WithOperatorPrincipal(reqNoPerm.Context(), opNoPerm))
	recNoPerm := httptest.NewRecorder()
	mux.ServeHTTP(recNoPerm, reqNoPerm)
	if recNoPerm.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", recNoPerm.Code)
	}

	// 3. Cross-tenant -> 403
	reqCross := httptest.NewRequest(http.MethodGet, "/v1/search?q=modbus&tenant_id=other-tenant", nil)
	reqCross = reqCross.WithContext(WithOperatorPrincipal(reqCross.Context(), opA))
	recCross := httptest.NewRecorder()
	mux.ServeHTTP(recCross, reqCross)
	if recCross.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant, got %d", recCross.Code)
	}

	// 4. Empty query -> 400
	reqBad := httptest.NewRequest(http.MethodGet, "/v1/search?q=&tenant_id=ot-tenant", nil)
	reqBad = reqBad.WithContext(WithOperatorPrincipal(reqBad.Context(), opA))
	recBad := httptest.NewRecorder()
	mux.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 empty q, got %d", recBad.Code)
	}

	// 5. Valid search -> 200
	reqOK := httptest.NewRequest(http.MethodGet, "/v1/search?q=modbus&tenant_id=ot-tenant", nil)
	reqOK = reqOK.WithContext(WithOperatorPrincipal(reqOK.Context(), opA))
	recOK := httptest.NewRecorder()
	mux.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", recOK.Code, recOK.Body.String())
	}
}
