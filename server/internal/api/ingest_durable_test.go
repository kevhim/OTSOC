package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

type stubAdmitter struct {
	outcome db.AdmitOutcome
	hash    string
	err     error
}

func (s *stubAdmitter) AdmitInboxEvent(_ context.Context, _ *events.CanonicalEvent) (db.AdmitOutcome, string, error) {
	return s.outcome, s.hash, s.err
}

type failingPublisher struct{}

func (f *failingPublisher) Publish(_ context.Context, _ *events.CanonicalEvent) error {
	return errors.New("valkey unavailable")
}

func TestDurableIngestHandler_Returns202EvenWhenValkeyFailsAfterDBCommit(t *testing.T) {
	h := NewDurableIngestHandler(&stubAdmitter{outcome: db.AdmitAccepted, hash: "h1"}, &failingPublisher{})
	payload := `{"schema_version":"1.0.0","event_id":"11111111-1111-1111-1111-111111111111","tenant_id":"t1","site_id":"site-1","device_id":"d1","stream_generation_id":"22222222-2222-2222-2222-222222222222","seq_no":1,"occurred_at":"2026-01-01T00:00:00Z","source":"process","category":"process","action":"process_start","severity":"INFO"}`
	req := httptest.NewRequest(http.MethodPost, "/ingest?tenant_id=t1", strings.NewReader(payload))
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted after durable DB commit even if Valkey fails, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestDurableIngestHandler_Returns503WhenDBUnavailable(t *testing.T) {
	h := NewDurableIngestHandler(&stubAdmitter{err: errors.New("pg down")}, &stubPublisher{})
	payload := `{"schema_version":"1.0.0","event_id":"11111111-1111-1111-1111-111111111111","tenant_id":"t1","site_id":"site-1","device_id":"d1","stream_generation_id":"22222222-2222-2222-2222-222222222222","seq_no":1,"occurred_at":"2026-01-01T00:00:00Z","source":"process","category":"process","action":"process_start","severity":"INFO"}`
	req := httptest.NewRequest(http.MethodPost, "/ingest?tenant_id=t1", strings.NewReader(payload))
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable when DB fails, got %d", rec.Code)
	}
}
