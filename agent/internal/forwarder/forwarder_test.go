package forwarder

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/governor"
	"redcyberfox/pkg/events"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func responseWithStatus(status int) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}
}

type MockStorage struct {
	events  []*events.CanonicalEvent
	removed []string
	failed  []string
	dlq     []string
	mu      sync.Mutex
}

func (m *MockStorage) GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.events, nil
}

func (m *MockStorage) RemoveEvent(ctx context.Context, eventID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removed = append(m.removed, eventID)
	return nil
}

func (m *MockStorage) MarkFailed(ctx context.Context, eventID string, retryAfter int, err error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, eventID)
	return nil
}

func (m *MockStorage) MoveToDLQ(ctx context.Context, event *events.CanonicalEvent, failureType, failureReason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dlq = append(m.dlq, event.EventID)
	return nil
}

func (m *MockStorage) Init(ctx context.Context) error                                { return nil }
func (m *MockStorage) Store(ctx context.Context, event *events.CanonicalEvent) error { return nil }
func (m *MockStorage) GetDeviceID() string                                           { return "mock-device" }
func (m *MockStorage) Close() error                                                  { return nil }

func TestForwarder_202Accepted(t *testing.T) {
	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-1", TenantID: "tenant-1"},
		},
	}
	f := NewForwarder("http://example.invalid", "tenant-1", store)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return responseWithStatus(http.StatusAccepted), nil
	})
	if f.NetworkState() != governor.NetworkUnknown {
		t.Fatalf("connectivity must be unknown before an HTTP attempt")
	}

	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOnline {
		t.Fatalf("successful HTTP response must establish online state: got %s, failed=%v", f.NetworkState(), store.failed)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.removed) != 1 || store.removed[0] != "ev-1" {
		t.Errorf("Event should be removed on 202")
	}
}

func TestForwarder_400BadRequest(t *testing.T) {
	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-2", TenantID: "tenant-1"},
		},
	}
	f := NewForwarder("http://example.invalid", "tenant-1", store)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return responseWithStatus(http.StatusBadRequest), nil
	})

	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOnline {
		t.Fatalf("HTTP 400 still proves that the server was reached: got %s, failed=%v", f.NetworkState(), store.failed)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.dlq) != 1 || store.dlq[0] != "ev-2" {
		t.Errorf("Event should be moved to DLQ on 400")
	}
}

func TestForwarder_429TooManyRequests(t *testing.T) {
	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-3", TenantID: "tenant-1"},
		},
	}
	f := NewForwarder("http://example.invalid", "tenant-1", store)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp := responseWithStatus(http.StatusTooManyRequests)
		resp.Header.Set("Retry-After", "30")
		return resp, nil
	})

	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOnline {
		t.Fatalf("HTTP 429 still proves that the server was reached: got %s, failed=%v", f.NetworkState(), store.failed)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.failed) != 1 || store.failed[0] != "ev-3" {
		t.Errorf("Event should be marked failed on 429")
	}
}

func TestForwarder_NetworkStateRecoversAfterResponse(t *testing.T) {
	store := &MockStorage{events: []*events.CanonicalEvent{{EventID: "ev-recovery", TenantID: "tenant-1"}}}
	f := NewForwarder("http://example.invalid", "tenant-1", store)
	attempts := 0
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("transport unavailable")
		}
		return responseWithStatus(http.StatusAccepted), nil
	})
	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOffline {
		t.Fatalf("failed transport must set offline state, got %s", f.NetworkState())
	}
	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOnline || len(store.removed) != 1 {
		t.Fatalf("successful retry must restore online state and remove event: state=%s removed=%v", f.NetworkState(), store.removed)
	}
}

func TestForwarder_LostResponseTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-4", TenantID: "tenant-1"},
		},
	}
	f := NewForwarder(srv.URL, "tenant-1", store)
	f.httpClient.Timeout = 10 * time.Millisecond // fast timeout

	f.processPending(context.Background())
	if f.NetworkState() != governor.NetworkOffline {
		t.Fatalf("HTTP timeout must mark connectivity offline")
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.failed) != 1 || store.failed[0] != "ev-4" {
		t.Errorf("Event should be marked failed on timeout")
	}
	if len(store.removed) != 0 {
		t.Errorf("Event should not be removed on timeout")
	}
}

func TestForwarder_TenantMismatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-tenant", TenantID: "wrong-tenant"},
		},
	}
	f := NewForwarder(srv.URL, "correct-tenant", store)
	f.processPending(context.Background())

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.dlq) != 1 || store.dlq[0] != "ev-tenant" {
		t.Errorf("Event should be moved to DLQ on tenant mismatch")
	}
	if len(store.removed) > 0 {
		t.Errorf("Event should not be removed")
	}
}

type ErrorMockStorage struct {
	MockStorage
	failRemove bool
	failDLQ    bool
}

func (m *ErrorMockStorage) RemoveEvent(ctx context.Context, eventID string) error {
	if m.failRemove {
		return context.DeadlineExceeded // arbitrary error
	}
	return m.MockStorage.RemoveEvent(ctx, eventID)
}

func (m *ErrorMockStorage) MoveToDLQ(ctx context.Context, event *events.CanonicalEvent, failureType, failureReason string) error {
	if m.failDLQ {
		return context.DeadlineExceeded // arbitrary error
	}
	return m.MockStorage.MoveToDLQ(ctx, event, failureType, failureReason)
}

func TestForwarder_LocalRemovalFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	store := &ErrorMockStorage{
		MockStorage: MockStorage{
			events: []*events.CanonicalEvent{
				{EventID: "ev-remove-fail", TenantID: "tenant-1"},
			},
		},
		failRemove: true,
	}
	f := NewForwarder(srv.URL, "tenant-1", store)
	f.processPending(context.Background())

	store.mu.Lock()
	defer store.mu.Unlock()
	// The event remains in the store and wasn't removed (removed count is 0)
	// It is not moved to DLQ, just logged.
	if len(store.removed) != 0 {
		t.Errorf("Expected 0 removed since RemoveEvent failed")
	}
}

func TestForwarder_MoveToDLQFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest) // 400
	}))
	defer srv.Close()

	store := &ErrorMockStorage{
		MockStorage: MockStorage{
			events: []*events.CanonicalEvent{
				{EventID: "ev-dlq-fail", TenantID: "tenant-1"},
			},
		},
		failDLQ: true,
	}
	f := NewForwarder(srv.URL, "tenant-1", store)
	f.processPending(context.Background())

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.dlq) != 0 {
		t.Errorf("Expected 0 dlq since MoveToDLQ failed")
	}
	if len(store.removed) != 0 {
		t.Errorf("Original event must not be removed")
	}
}

func TestForwarder_Lifecycle(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	store := &MockStorage{}
	f := NewForwarder(srv.URL, "tenant-1", store)

	// Test Start
	err := f.Start(context.Background())
	if err != nil {
		t.Fatalf("Expected no error on first start, got %v", err)
	}

	// Test double Start
	err = f.Start(context.Background())
	if err == nil {
		t.Fatalf("Expected error on second start")
	}
	if err.Error() != "forwarder already started" {
		t.Fatalf("Expected 'forwarder already started' error, got %v", err)
	}

	// Test Stop
	err = f.Stop()
	if err != nil {
		t.Fatalf("Expected no error on stop, got %v", err)
	}

	// Test idempotent Stop
	err = f.Stop()
	if err != nil {
		t.Fatalf("Expected no error on second stop, got %v", err)
	}
}

func TestForwarder_Accounting(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ingest", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "ev-202") {
			w.WriteHeader(http.StatusAccepted)
		} else if strings.Contains(string(body), "ev-400") {
			w.WriteHeader(http.StatusBadRequest)
		} else if strings.Contains(string(body), "ev-429") {
			w.WriteHeader(http.StatusTooManyRequests)
		} else {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-202", TenantID: "tenant-1"},
			{EventID: "ev-400", TenantID: "tenant-1"},
			{EventID: "ev-429", TenantID: "tenant-1"},
			{EventID: "ev-mismatch", TenantID: "wrong-tenant"},
		},
	}

	f := NewForwarder(srv.URL, "tenant-1", store)
	f.processPending(context.Background())

	acc := f.Accounting()
	if acc.AttemptsTotal != 3 { // 3 HTTP attempts (mismatch was moved to DLQ before HTTP)
		t.Errorf("expected 3 attempts, got %d", acc.AttemptsTotal)
	}
	if acc.HTTPAcceptedTotal != 1 || acc.ForwardedTotal != 1 { // 1 accepted (ev-202)
		t.Errorf("expected 1 accepted/forwarded, got %d", acc.HTTPAcceptedTotal)
	}
	if acc.LocalRemovedTotal != 1 {
		t.Errorf("expected 1 local removed, got %d", acc.LocalRemovedTotal)
	}
	if acc.LocalRemovalErrorsTotal != 0 {
		t.Errorf("expected 0 local removal errors, got %d", acc.LocalRemovalErrorsTotal)
	}
	if acc.DLQTotal != 2 { // 1 bad request (ev-400) + 1 mismatch (ev-mismatch)
		t.Errorf("expected 2 DLQ, got %d", acc.DLQTotal)
	}
	if acc.RetryTotal != 1 { // 1 rate limited (ev-429)
		t.Errorf("expected 1 retry, got %d", acc.RetryTotal)
	}
}

func TestForwarder_409Conflict_PreservesInQueueWithMarkFailed(t *testing.T) {
	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{
				EventID:            "ev-409",
				TenantID:           "tenant-1",
				DeviceID:           "dev-1",
				StreamGenerationID: "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
				SeqNo:              7,
			},
		},
	}
	f := NewForwarder("http://example.invalid", "tenant-1", store)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		if !strings.Contains(string(body), `"stream_generation_id":"6ba7b810-9dad-41d1-80b4-00c04fd430c8"`) {
			t.Errorf("forwarded payload missing stream_generation_id: %s", string(body))
		}
		return &http.Response{
			StatusCode: http.StatusConflict,
			Body:       io.NopCloser(strings.NewReader("STREAM_GENERATION_CONFLICT")),
			Header:     make(http.Header),
		}, nil
	})

	f.processPending(context.Background())

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.dlq) != 0 || len(store.removed) != 0 {
		t.Fatalf("expected 0 DLQ moves and 0 removals on HTTP 409 conflict, dlq=%v removed=%v", store.dlq, store.removed)
	}
	if len(store.failed) != 1 || store.failed[0] != "ev-409" {
		t.Fatalf("expected ev-409 marked failed in durable queue on HTTP 409, failed=%v", store.failed)
	}
}

func TestForwarder_NetworkStateHookTransitionsOnly(t *testing.T) {
	store := &MockStorage{
		events: []*events.CanonicalEvent{
			{EventID: "ev-net-1", TenantID: "tenant-1", DeviceID: "dev-1"},
			{EventID: "ev-net-2", TenantID: "tenant-1", DeviceID: "dev-1"},
		},
	}
	var failTransport bool
	var mu sync.Mutex
	var transitions []governor.NetworkState

	f := NewForwarder("http://example.invalid", "tenant-1", store)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if failTransport {
			return nil, errors.New("dial tcp: unreachable")
		}
		return &http.Response{
			StatusCode: http.StatusAccepted,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})
	f.SetNetworkStateHook(func(st governor.NetworkState) {
		mu.Lock()
		transitions = append(transitions, st)
		mu.Unlock()
	})

	// 1. Two consecutive offline errors: only UNKNOWN -> OFFLINE fires once.
	failTransport = true
	f.processPending(context.Background())
	f.processPending(context.Background())

	// 2. Recovery online: only OFFLINE -> ONLINE fires once across remaining events.
	failTransport = false
	f.processPending(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if len(transitions) != 2 || transitions[0] != governor.NetworkOffline || transitions[1] != governor.NetworkOnline {
		t.Fatalf("expected [OFFLINE, ONLINE] edge transitions only, got %v", transitions)
	}
}
