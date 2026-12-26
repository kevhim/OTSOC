package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"redcyberfox/pkg/events"
)

type stubPublisher struct {
	called int
}

func (s *stubPublisher) Publish(_ context.Context, _ *events.CanonicalEvent) error {
	s.called++
	return nil
}

func TestIngestHandler_RejectsNullCharacter(t *testing.T) {
	pub := &stubPublisher{}
	h := NewIngestHandler(pub)

	payload := `{"event_id":"11111111-1111-1111-1111-111111111111","tenant_id":"t1","device_id":"d1","seq_no":1,"occurred_at":"2026-01-01T00:00:00Z","source":"process","category":"process","action":"process_start","severity":"info","metadata":{"command_line":"foo\u0000bar"}}`
	req := httptest.NewRequest(http.MethodPost, "/ingest?tenant_id=t1", strings.NewReader(payload))
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for U+0000, got %d (%s)", rec.Code, rec.Body.String())
	}
	if pub.called != 0 {
		t.Fatalf("expected publisher not to be called, got %d", pub.called)
	}
}

func TestIngestHandler_RejectsOversizedPayloadWith413(t *testing.T) {
	pub := &stubPublisher{}
	h := NewIngestHandler(pub)

	oversized := `{"metadata":{"blob":"` + strings.Repeat("a", int(maxIngestBodyBytes)+1024) + `"}}`
	req := httptest.NewRequest(http.MethodPost, "/ingest?tenant_id=t1", strings.NewReader(oversized))
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large, got %d", rec.Code)
	}
	if pub.called != 0 {
		t.Fatalf("expected publisher not to be called, got %d", pub.called)
	}
}
