package forwarder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

// ForwarderAccounting records observable metrics for forwarded events.
//
// HTTP Accepted Accounting Contract:
// HTTPAcceptedTotal counts total accepted HTTP responses (HTTP 202) received from the upstream
// ingest server, including any repeats/retries caused by local deletion failures, duplicate delivery,
// or retried requests. It specifically represents accepted HTTP response count, NOT a count of
// proven unique events, as deduplication requires an authoritative bounded window mechanism.
type ForwarderAccounting struct {
	AttemptsTotal           uint64 `json:"attempts_total"`
	HTTPAcceptedTotal       uint64 `json:"http_accepted_total"`
	DLQTotal                uint64 `json:"dlq_total"`
	RetryTotal              uint64 `json:"retry_total"`
	LocalRemovedTotal       uint64 `json:"local_removed_total"`
	LocalRemovalErrorsTotal uint64 `json:"local_removal_errors_total"`
	ForwardedTotal          uint64 `json:"forwarded_total"` // backward compatibility alias for HTTPAcceptedTotal
}

type Forwarder struct {
	apiURL     string
	tenantID   string
	httpClient *http.Client
	storage    interfaces.Storage

	mu           sync.Mutex
	wakeup       chan struct{}
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	started      bool
	stopped      bool
	networkState atomic.Uint32

	accMu                   sync.Mutex
	attemptsTotal           uint64
	httpAcceptedTotal       uint64
	dlqTotal                uint64
	retryTotal              uint64
	localRemovedTotal       uint64
	localRemovalErrorsTotal uint64
}

// SetHTTPTimeout configures the timeout for the internal HTTP client.
func (f *Forwarder) SetHTTPTimeout(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.httpClient.Timeout = d
}

// Accounting returns a synchronized snapshot of forwarder accounting statistics.
func (f *Forwarder) Accounting() ForwarderAccounting {
	f.accMu.Lock()
	defer f.accMu.Unlock()
	return ForwarderAccounting{
		AttemptsTotal:           f.attemptsTotal,
		HTTPAcceptedTotal:       f.httpAcceptedTotal,
		DLQTotal:                f.dlqTotal,
		RetryTotal:              f.retryTotal,
		LocalRemovedTotal:       f.localRemovedTotal,
		LocalRemovalErrorsTotal: f.localRemovalErrorsTotal,
		ForwardedTotal:          f.httpAcceptedTotal,
	}
}

const (
	networkUnknown uint32 = iota
	networkOnline
	networkOffline
)

func NewForwarder(apiURL, tenantID string, storage interfaces.Storage) *Forwarder {
	return &Forwarder{
		apiURL:   strings.TrimRight(apiURL, "/"),
		tenantID: tenantID,
		storage:  storage,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		wakeup: make(chan struct{}, 1),
	}
}

// NetworkState reflects observed HTTP connectivity. Until the first request,
// the state is unknown; this method does not probe the network.
func (f *Forwarder) NetworkState() governor.NetworkState {
	switch f.networkState.Load() {
	case networkOnline:
		return governor.NetworkOnline
	case networkOffline:
		return governor.NetworkOffline
	default:
		return governor.NetworkUnknown
	}
}

// Wakeup can be called when new events are stored
func (f *Forwarder) Wakeup() {
	select {
	case f.wakeup <- struct{}{}:
	default:
	}
}

// Start begins the forwarder loop in a background goroutine.
// Lifecycle contract:
// - A Forwarder instance may be started exactly once.
// - Start() after a successful start returns an error.
// - The forwarder is not restartable; once stopped, it cannot be started again.
func (f *Forwarder) Start(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.stopped {
		return fmt.Errorf("forwarder cannot be restarted")
	}
	if f.started {
		return fmt.Errorf("forwarder already started")
	}

	f.started = true
	runCtx, cancel := context.WithCancel(ctx)
	f.cancel = cancel

	f.wg.Add(1)
	go f.run(runCtx)
	return nil
}

// Stop gracefully shuts down the forwarder.
// Lifecycle contract:
// - Stop() is idempotent and can be called multiple times safely.
// - Stop() cancels the internal context and waits for the run goroutine to exit.
func (f *Forwarder) Stop() error {
	f.mu.Lock()
	if f.cancel != nil {
		f.cancel()
		f.cancel = nil
	}
	f.stopped = true
	f.mu.Unlock()

	f.wg.Wait()

	return nil
}

func (f *Forwarder) run(ctx context.Context) {
	defer f.wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		f.processPending(ctx)

		select {
		case <-ctx.Done():
			return
		case <-f.wakeup:
		case <-ticker.C:
		}
	}
}

func (f *Forwarder) processPending(ctx context.Context) {
	eventsList, err := f.storage.GetPendingEvents(ctx, 50)
	if err != nil {
		if err.Error() != "DEGRADED_STORAGE: DB not initialized" {
			log.Printf("Forwarder failed to get pending events: %v", err)
		}
		return
	}

	for _, ev := range eventsList {
		if ctx.Err() != nil {
			return
		}
		f.sendEvent(ctx, ev)
	}
}

func (f *Forwarder) sendEvent(ctx context.Context, event *events.CanonicalEvent) {
	if event.TenantID != f.tenantID {
		f.accMu.Lock()
		f.dlqTotal++
		f.accMu.Unlock()
		err := f.storage.MoveToDLQ(ctx, event, "tenant_mismatch", fmt.Sprintf("Event tenant %s != forwarder tenant %s", event.TenantID, f.tenantID))
		if err != nil {
			log.Printf("CRITICAL: Failed to move tenant mismatched event %s to DLQ: %v", event.EventID, err)
		}
		return
	}

	payload, err := json.Marshal(event)
	if err != nil {
		f.accMu.Lock()
		f.dlqTotal++
		f.accMu.Unlock()
		err = f.storage.MoveToDLQ(ctx, event, "serialization_error", err.Error())
		if err != nil {
			log.Printf("CRITICAL: Failed to move serialization-error event %s to DLQ: %v", event.EventID, err)
		}
		return
	}

	req, err := http.NewRequestWithContext(ctx, "POST", f.apiURL+"/v1/ingest", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.retryTotal++
		f.accMu.Unlock()
		if err := f.storage.MarkFailed(ctx, event.EventID, 0, err); err != nil {
			log.Printf("CRITICAL: Failed to mark event %s as failed (req creation): %v", event.EventID, err)
		}
		return
	}

	req.Header.Set("Content-Type", "application/json")
	q := req.URL.Query()
	q.Add("tenant_id", f.tenantID)
	req.URL.RawQuery = q.Encode()

	f.accMu.Lock()
	f.attemptsTotal++
	f.accMu.Unlock()

	resp, err := f.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			f.networkState.Store(networkOffline)
		}
		f.accMu.Lock()
		f.retryTotal++
		f.accMu.Unlock()
		if err := f.storage.MarkFailed(ctx, event.EventID, 0, err); err != nil {
			log.Printf("CRITICAL: Failed to mark event %s as failed (http do): %v", event.EventID, err)
		}
		return
	}
	defer resp.Body.Close()
	f.networkState.Store(networkOnline)

	// Bounded response read to prevent memory exhaustion on oversized upstream bodies
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))

	if resp.StatusCode == http.StatusAccepted { // 202
		f.accMu.Lock()
		f.httpAcceptedTotal++
		f.accMu.Unlock()

		if err := f.storage.RemoveEvent(ctx, event.EventID); err != nil {
			f.accMu.Lock()
			f.localRemovalErrorsTotal++
			f.accMu.Unlock()
			log.Printf("CRITICAL: Failed to remove event %s after 202 response: %v", event.EventID, err)
		} else {
			f.accMu.Lock()
			f.localRemovedTotal++
			f.accMu.Unlock()
		}
		return
	}

	if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusConflict { // 400 / 409
		f.accMu.Lock()
		f.dlqTotal++
		f.accMu.Unlock()
		bodyStr := string(body)
		if len(bodyStr) > 512 {
			bodyStr = bodyStr[:512] + "...(truncated)"
		}
		failureType := "http_400"
		if resp.StatusCode == http.StatusConflict {
			failureType = "http_409_stream_conflict"
		}
		if err := f.storage.MoveToDLQ(ctx, event, failureType, bodyStr); err != nil {
			log.Printf("CRITICAL: Failed to move event %s to DLQ after %d: %v", event.EventID, resp.StatusCode, err)
		}
		return
	}

	// For 429, respect Retry-After
	retryAfter := 0
	if resp.StatusCode == http.StatusTooManyRequests {
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			if s, err := strconv.Atoi(ra); err == nil {
				retryAfter = s
			}
		}
	}

	bodyStr := string(body)
	if len(bodyStr) > 512 {
		bodyStr = bodyStr[:512] + "...(truncated)"
	}

	f.accMu.Lock()
	f.retryTotal++
	f.accMu.Unlock()
	if err := f.storage.MarkFailed(ctx, event.EventID, retryAfter, fmt.Errorf("HTTP %d: %s", resp.StatusCode, bodyStr)); err != nil {
		log.Printf("CRITICAL: Failed to mark event %s as failed (HTTP %d): %v", event.EventID, resp.StatusCode, err)
	}
}
