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

func TestCorrelationRiskRoutes_AuthAndTenantIsolation(t *testing.T) {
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
	mux.Handle("/v1/ot/incidents", RequireOperatorPermission(db.PermEventsRead, HandleListOTIncidents(pool)))
	mux.Handle("/v1/ot/risk-assessments", RequireOperatorPermission(db.PermEventsRead, HandleListOTRiskAssessments(pool)))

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

	for _, route := range []string{"/v1/ot/incidents", "/v1/ot/risk-assessments"} {
		recUnauth := httptest.NewRecorder()
		mux.ServeHTTP(recUnauth, httptest.NewRequest(http.MethodGet, route, nil))
		if recUnauth.Code != http.StatusUnauthorized {
			t.Fatalf("%s unauth: expected 401, got %d", route, recUnauth.Code)
		}

		reqNoPerm := httptest.NewRequest(http.MethodGet, route, nil)
		reqNoPerm = reqNoPerm.WithContext(WithOperatorPrincipal(reqNoPerm.Context(), opNoPerm))
		recNoPerm := httptest.NewRecorder()
		mux.ServeHTTP(recNoPerm, reqNoPerm)
		if recNoPerm.Code != http.StatusForbidden {
			t.Fatalf("%s no-perm: expected 403, got %d", route, recNoPerm.Code)
		}

		reqCross := httptest.NewRequest(http.MethodGet, route+"?tenant_id=other-tenant", nil)
		reqCross = reqCross.WithContext(WithOperatorPrincipal(reqCross.Context(), opA))
		recCross := httptest.NewRecorder()
		mux.ServeHTTP(recCross, reqCross)
		if recCross.Code != http.StatusForbidden {
			t.Fatalf("%s cross-tenant: expected 403, got %d", route, recCross.Code)
		}

		reqOK := httptest.NewRequest(http.MethodGet, route+"?tenant_id=ot-tenant", nil)
		reqOK = reqOK.WithContext(WithOperatorPrincipal(reqOK.Context(), opA))
		recOK := httptest.NewRecorder()
		mux.ServeHTTP(recOK, reqOK)
		if recOK.Code != http.StatusOK {
			t.Fatalf("%s valid: expected 200, got %d (%s)", route, recOK.Code, recOK.Body.String())
		}
	}
}
