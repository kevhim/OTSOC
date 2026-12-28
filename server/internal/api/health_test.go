package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type stubPinger struct {
	err error
}

func (s stubPinger) PingContext(ctx context.Context) error {
	return s.err
}

func TestHandleReadyz_HealthyDegradedAndPrivacy(t *testing.T) {
	// Healthy DB -> 200
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	HandleReadyz(stubPinger{err: nil})(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"status":"ready"`) {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}

	// Unavailable DB -> 503 without leaking DSN/secrets
	req2 := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec2 := httptest.NewRecorder()
	HandleReadyz(stubPinger{err: errors.New("postgres://secret:pass@127.0.0.1:5434/db")})(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec2.Code)
	}
	if strings.Contains(rec2.Body.String(), "secret") || strings.Contains(rec2.Body.String(), "postgres://") {
		t.Fatalf("readyz leaked sensitive error details: %s", rec2.Body.String())
	}

	// Nil pinger -> 503
	req3 := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec3 := httptest.NewRecorder()
	HandleReadyz(nil)(rec3, req3)
	if rec3.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for nil pinger, got %d", rec3.Code)
	}
}
