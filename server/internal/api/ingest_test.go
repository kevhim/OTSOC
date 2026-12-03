package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"redcyberfox/pkg/events"
)

type MockProducer struct {
	PublishedEvents []*events.CanonicalEvent
	ShouldFail      bool
}

func (m *MockProducer) Publish(ctx context.Context, ev *events.CanonicalEvent) error {
	if m.ShouldFail {
		return context.DeadlineExceeded
	}
	m.PublishedEvents = append(m.PublishedEvents, ev)
	return nil
}

func TestIngestHandler(t *testing.T) {
	mockProducer := &MockProducer{}
	handler := NewIngestHandler(mockProducer)

	tests := []struct {
		name            string
		queryTenant     string
		payload         interface{}
		expectedStatus  int
		shouldFailQueue bool
	}{
		{
			name:        "valid event",
			queryTenant: "t1",
			payload: events.CanonicalEvent{
				EventID:       "123e4567-e89b-12d3-a456-426614174000",
				TenantID:      "t1",
				SiteID:        "s1",
				Source:        "sensor-1",
				Category:      "network",
				OccurredAt:    time.Now(),
				SchemaVersion: "1.0.0",
				Severity:      "INFO",
			},
			expectedStatus: http.StatusAccepted,
		},
		{
			name:        "missing required fields",
			queryTenant: "t1",
			payload: events.CanonicalEvent{
				EventID:  "123",
				TenantID: "t1",
				// Missing SiteID, OccurredAt, SchemaVersion
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "invalid uuid",
			queryTenant: "t1",
			payload: events.CanonicalEvent{
				EventID:       "123",
				TenantID:      "t1",
				SiteID:        "s1",
				Source:        "sensor-1",
				Category:      "network",
				OccurredAt:    time.Now(),
				SchemaVersion: "1.0.0",
				Severity:      "INFO",
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "queue failure",
			queryTenant: "t1",
			payload: events.CanonicalEvent{
				EventID:       "123e4567-e89b-12d3-a456-426614174000",
				TenantID:      "t1",
				SiteID:        "s1",
				Source:        "sensor-1",
				Category:      "network",
				OccurredAt:    time.Now(),
				SchemaVersion: "1.0.0",
				Severity:      "INFO",
			},
			expectedStatus:  http.StatusInternalServerError,
			shouldFailQueue: true,
		},
		{
			name:        "missing tenant_id query",
			queryTenant: "",
			payload: events.CanonicalEvent{
				EventID:       "123e4567-e89b-12d3-a456-426614174000",
				TenantID:      "t1",
				SiteID:        "s1",
				Source:        "sensor-1",
				Category:      "network",
				OccurredAt:    time.Now(),
				SchemaVersion: "1.0.0",
				Severity:      "INFO",
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "tenant_id mismatch",
			queryTenant: "t2",
			payload: events.CanonicalEvent{
				EventID:       "123e4567-e89b-12d3-a456-426614174000",
				TenantID:      "t1",
				SiteID:        "s1",
				Source:        "sensor-1",
				Category:      "network",
				OccurredAt:    time.Now(),
				SchemaVersion: "1.0.0",
				Severity:      "INFO",
			},
			expectedStatus: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockProducer.ShouldFail = tt.shouldFailQueue

			var body bytes.Buffer
			json.NewEncoder(&body).Encode(tt.payload)

			req := httptest.NewRequest(http.MethodPost, "/v1/ingest", &body)
			if tt.queryTenant != "" {
				q := req.URL.Query()
				q.Add("tenant_id", tt.queryTenant)
				req.URL.RawQuery = q.Encode()
			}
			w := httptest.NewRecorder()

			handler.ServeHTTP(w, req)

			if w.Code != tt.expectedStatus {
				t.Errorf("expected status %d, got %d", tt.expectedStatus, w.Code)
			}
		})
	}
}

func TestIngestRejectsMultipleJSONEvents(t *testing.T) {
	producer := &MockProducer{}
	h := NewIngestHandler(producer)
	ev := events.CanonicalEvent{
		EventID:  "550e8400-e29b-41d4-a716-446655440000",
		TenantID: "t1", SiteID: "s1", OccurredAt: time.Now().UTC(),
		Source: "test", Category: "network", Severity: "INFO", SchemaVersion: "1.0.0",
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{string(payload) + string(payload), string(payload) + " extra"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=t1", strings.NewReader(body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("got HTTP %d, want 400", w.Code)
		}
	}
	if len(producer.PublishedEvents) != 0 {
		t.Fatal("rejected request must not be published")
	}
}

func TestIngestRejectsOversizedBody(t *testing.T) {
	producer := &MockProducer{}
	h := NewIngestHandler(producer)
	body := `{"tenant_id":"t1","metadata":"` + strings.Repeat("x", int(maxIngestBodyBytes)) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=t1", strings.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("got HTTP %d, want 413", w.Code)
	}
	if len(producer.PublishedEvents) != 0 {
		t.Fatal("oversized request must not be published")
	}
}

func TestIngestHandler_StreamGenerationPropagationAndValidation(t *testing.T) {
	const validGen = "6ba7b810-9dad-41d1-80b4-00c04fd430c8"

	t.Run("propagates_device_and_generation_and_preserves_asset_id_separation", func(t *testing.T) {
		producer := &MockProducer{}
		h := NewIngestHandler(producer)
		ev := events.CanonicalEvent{
			EventID:            "550e8400-e29b-41d4-a716-446655440001",
			TenantID:           "t1",
			SiteID:             "s1",
			AssetID:            "plc-asset-09",
			DeviceID:           "edge-gateway-01",
			StreamGenerationID: validGen,
			OccurredAt:         time.Now().UTC(),
			SeqNo:              3,
			Source:             "process",
			Category:           "process/exec",
			Severity:           "INFO",
			SchemaVersion:      "1.0.0",
		}
		payload, _ := json.Marshal(ev)
		req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=t1", bytes.NewReader(payload))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		if w.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", w.Code, w.Body.String())
		}
		if len(producer.PublishedEvents) != 1 {
			t.Fatalf("expected 1 published event, got %d", len(producer.PublishedEvents))
		}
		got := producer.PublishedEvents[0]
		if got.DeviceID != "edge-gateway-01" || got.StreamGenerationID != validGen || got.AssetID != "plc-asset-09" || got.SeqNo != 3 {
			t.Fatalf("published event corrupted identity: %+v", got)
		}
	})

	t.Run("legacy_payload_accepted_without_inferring_device_from_asset", func(t *testing.T) {
		producer := &MockProducer{}
		h := NewIngestHandler(producer)
		ev := events.CanonicalEvent{
			EventID:       "550e8400-e29b-41d4-a716-446655440002",
			TenantID:      "t1",
			SiteID:        "s1",
			AssetID:       "plc-asset-legacy",
			OccurredAt:    time.Now().UTC(),
			SeqNo:         1,
			Source:        "legacy-sensor",
			Category:      "network",
			Severity:      "INFO",
			SchemaVersion: "1.0.0",
		}
		payload, _ := json.Marshal(ev)
		req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=t1", bytes.NewReader(payload))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		if w.Code != http.StatusAccepted {
			t.Fatalf("expected legacy payload 202 Accepted, got %d: %s", w.Code, w.Body.String())
		}
		got := producer.PublishedEvents[0]
		if got.DeviceID != "" || got.StreamGenerationID != "" || got.AssetID != "plc-asset-legacy" {
			t.Fatalf("must not infer device_id or stream_generation_id for legacy payload: %+v", got)
		}
	})

	t.Run("rejects_malformed_or_incomplete_stream_identity", func(t *testing.T) {
		badPayloads := []events.CanonicalEvent{
			{
				EventID: "550e8400-e29b-41d4-a716-446655440003", TenantID: "t1", SiteID: "s1",
				DeviceID: "edge-1", OccurredAt: time.Now().UTC(), SeqNo: 1,
				Source: "s", Category: "c", Severity: "INFO", SchemaVersion: "1.0.0",
			},
			{
				EventID: "550e8400-e29b-41d4-a716-446655440004", TenantID: "t1", SiteID: "s1",
				StreamGenerationID: validGen, OccurredAt: time.Now().UTC(), SeqNo: 1,
				Source: "s", Category: "c", Severity: "INFO", SchemaVersion: "1.0.0",
			},
			{
				EventID: "550e8400-e29b-41d4-a716-446655440005", TenantID: "t1", SiteID: "s1",
				DeviceID: "edge-1", StreamGenerationID: "00000000-0000-0000-0000-000000000000",
				OccurredAt: time.Now().UTC(), SeqNo: 1, Source: "s", Category: "c", Severity: "INFO", SchemaVersion: "1.0.0",
			},
			{
				EventID: "550e8400-e29b-41d4-a716-446655440006", TenantID: "t1", SiteID: "s1",
				DeviceID: "edge-1", StreamGenerationID: validGen,
				OccurredAt: time.Now().UTC(), SeqNo: 0, Source: "s", Category: "c", Severity: "INFO", SchemaVersion: "1.0.0",
			},
		}
		for i, bad := range badPayloads {
			producer := &MockProducer{}
			h := NewIngestHandler(producer)
			payload, _ := json.Marshal(bad)
			req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id=t1", bytes.NewReader(payload))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != http.StatusBadRequest {
				t.Errorf("case %d: expected 400 Bad Request, got %d", i, w.Code)
			}
			if len(producer.PublishedEvents) != 0 {
				t.Errorf("case %d: rejected event must not be published", i)
			}
		}
	})
}
