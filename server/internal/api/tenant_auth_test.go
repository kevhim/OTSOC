package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"redcyberfox/server/internal/db"
)

func TestResolveAuthorizedTenantID_SpoofingRejected(t *testing.T) {
	ctx := WithAgentPrincipal(t.Context(), &db.AgentPrincipal{AgentID: "agent-a", TenantID: "tenant-a"})

	// 1. Omitted query/header -> derives tenant-a.
	r1 := httptest.NewRequest(http.MethodPost, "/v1/ingest", nil).WithContext(ctx)
	if tid, code, _ := resolveAuthorizedTenantID(r1); code != 0 || tid != "tenant-a" {
		t.Fatalf("expected tenant-a, got %q code=%d", tid, code)
	}

	// 2. Spoofed query tenant_id -> 403.
	r2 := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=tenant-b", nil).WithContext(ctx)
	if _, code, _ := resolveAuthorizedTenantID(r2); code != http.StatusForbidden {
		t.Fatalf("expected 403 for spoofed query tenant_id, got %d", code)
	}

	// 3. Spoofed X-Tenant-ID header -> 403.
	r3 := httptest.NewRequest(http.MethodPost, "/v1/ingest", nil).WithContext(ctx)
	r3.Header.Set("X-Tenant-ID", "tenant-b")
	if _, code, _ := resolveAuthorizedTenantID(r3); code != http.StatusForbidden {
		t.Fatalf("expected 403 for spoofed X-Tenant-ID header, got %d", code)
	}

	// 4. Spoofed body tenant_id on /v1/ingest -> rejected.
	h := NewDurableIngestHandler(nil, nil)
	body := []byte(`{"event_id":"e1","schema_version":"1.0","tenant_id":"tenant-b","device_id":"d1","stream_generation_id":"g1","seq_no":1,"timestamp":"2026-01-01T00:00:00Z","category":"process","event_type":"process/exec","severity":"INFO"}`)
	r4 := httptest.NewRequest(http.MethodPost, "/v1/ingest", bytes.NewReader(body)).WithContext(ctx)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, r4)
	if rr.Code != http.StatusBadRequest && rr.Code != http.StatusForbidden {
		t.Fatalf("expected 400/403 for spoofed body tenant_id, got %d", rr.Code)
	}
}
