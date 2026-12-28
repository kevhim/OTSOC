package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"redcyberfox/server/internal/db"
)

func TestSecurityHeadersMiddleware(t *testing.T) {
	h := SecurityHeadersMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/ot/assets", nil))
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing X-Content-Type-Options: nosniff")
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatalf("missing X-Frame-Options: DENY")
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing Cache-Control: no-store")
	}
}

func TestOTWrite_OversizedBodyRejected(t *testing.T) {
	op := &db.OperatorPrincipal{
		OperatorID:     "op-sec",
		AllowedTenants: map[string]bool{"ot-tenant": true},
		Permissions:    map[string]bool{db.PermAdminManage: true},
	}
	h := RequireOperatorPermission(db.PermAdminManage, HandleApproveOTAsset(nil))
	oversized := `{"asset_id":"a1","asset_type":"PLC","reason":"` + strings.Repeat("A", 70*1024) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/ot/assets/approve?tenant_id=ot-tenant", bytes.NewBufferString(oversized))
	req = req.WithContext(WithOperatorPrincipal(req.Context(), op))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized JSON body, got %d", rec.Code)
	}
}
