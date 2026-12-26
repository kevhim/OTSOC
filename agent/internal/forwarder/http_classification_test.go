package forwarder

import (
	"net/http"
	"testing"

	"redcyberfox/pkg/events"
)

func TestClassifyPermanentEventHTTPFailure(t *testing.T) {
	permanent := []int{
		http.StatusBadRequest,
		http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity,
	}
	for _, code := range permanent {
		reason, ok := classifyPermanentEventHTTPFailure(code)
		if !ok || reason == "" {
			t.Fatalf("expected HTTP %d to be classified as permanent DLQ failure", code)
		}
	}

	nonDLQ := []int{
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusConflict,
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
	}
	for _, code := range nonDLQ {
		if reason, ok := classifyPermanentEventHTTPFailure(code); ok {
			t.Fatalf("expected HTTP %d NOT to be permanent DLQ failure, got (%s)", code, reason)
		}
	}
}

func TestIsVerifiedIdempotentDuplicate(t *testing.T) {
	ev := &events.CanonicalEvent{EventID: "evt-1", TenantID: "t1"}
	hash := "abc123"

	valid := []byte(`{"status":"duplicate_accepted","event_id":"evt-1","tenant_id":"t1","payload_hash":"abc123"}`)
	if !isVerifiedIdempotentDuplicate(valid, ev, "t1", hash) {
		t.Fatalf("expected exact matching duplicate proof to be accepted")
	}

	cases := [][]byte{
		[]byte(`{"status":"duplicate_accepted","event_id":"evt-1","tenant_id":"t1","payload_hash":"different"}`),
		[]byte(`{"status":"duplicate_accepted","event_id":"evt-1","tenant_id":"t2","payload_hash":"abc123"}`),
		[]byte(`{"status":"duplicate_accepted","event_id":"","tenant_id":"t1","payload_hash":"abc123"}`),
		[]byte(`already exists`),
	}
	for _, body := range cases {
		if isVerifiedIdempotentDuplicate(body, ev, "t1", hash) {
			t.Fatalf("expected invalid/mismatched conflict proof %s NOT to be accepted", string(body))
		}
	}
}
