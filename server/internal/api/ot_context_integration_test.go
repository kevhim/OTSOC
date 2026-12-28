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

func TestOTContextRoutes_AuthPermissionsAndTenantIsolation(t *testing.T) {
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
	mux.Handle("/v1/ot/assets", RequireOperatorPermission(db.PermEventsRead, HandleListOTAssets(pool)))
	mux.Handle("/v1/ot/zones", RequireOperatorPermission(db.PermEventsRead, HandleListOTZones(pool)))
	mux.Handle("/v1/ot/conduits", RequireOperatorPermission(db.PermEventsRead, HandleListOTConduits(pool)))
	mux.Handle("/v1/ot/modbus-transactions", RequireOperatorPermission(db.PermEventsRead, HandleListOTModbusTransactions(pool)))

	routes := []string{"/v1/ot/assets", "/v1/ot/zones", "/v1/ot/conduits", "/v1/ot/modbus-transactions"}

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

	for _, route := range routes {
		// 1. Unauthenticated -> 401
		reqUnauth := httptest.NewRequest(http.MethodGet, route, nil)
		recUnauth := httptest.NewRecorder()
		mux.ServeHTTP(recUnauth, reqUnauth)
		if recUnauth.Code != http.StatusUnauthorized {
			t.Fatalf("%s unauthenticated: expected 401, got %d", route, recUnauth.Code)
		}

		// 2. Missing permission -> 403
		reqNoPerm := httptest.NewRequest(http.MethodGet, route, nil)
		reqNoPerm = reqNoPerm.WithContext(WithOperatorPrincipal(reqNoPerm.Context(), opNoPerm))
		recNoPerm := httptest.NewRecorder()
		mux.ServeHTTP(recNoPerm, reqNoPerm)
		if recNoPerm.Code != http.StatusForbidden {
			t.Fatalf("%s no-perm: expected 403, got %d", route, recNoPerm.Code)
		}

		// 3. Cross-tenant query param -> 403
		reqCross := httptest.NewRequest(http.MethodGet, route+"?tenant_id=other-tenant", nil)
		reqCross = reqCross.WithContext(WithOperatorPrincipal(reqCross.Context(), opA))
		recCross := httptest.NewRecorder()
		mux.ServeHTTP(recCross, reqCross)
		if recCross.Code != http.StatusForbidden {
			t.Fatalf("%s cross-tenant: expected 403, got %d", route, recCross.Code)
		}

		// 4. Valid authenticated operator -> 200
		reqOK := httptest.NewRequest(http.MethodGet, route+"?tenant_id=ot-tenant", nil)
		reqOK = reqOK.WithContext(WithOperatorPrincipal(reqOK.Context(), opA))
		recOK := httptest.NewRecorder()
		mux.ServeHTTP(recOK, reqOK)
		if recOK.Code != http.StatusOK {
			t.Fatalf("%s valid: expected 200, got %d (%s)", route, recOK.Code, recOK.Body.String())
		}
	}
}
