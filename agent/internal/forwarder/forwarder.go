package forwarder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	AttemptsTotal                        uint64 `json:"attempts_total"`
	HTTPAcceptedTotal                    uint64 `json:"http_accepted_total"`
	DLQTotal                             uint64 `json:"dlq_total"`
	RetryTotal                           uint64 `json:"retry_total"`
	LocalRemovedTotal                    uint64 `json:"local_removed_total"`
	LocalRemovalErrorsTotal              uint64 `json:"local_removal_errors_total"`
	ForwardedTotal                       uint64 `json:"forwarded_total"` // backward compatibility alias for HTTPAcceptedTotal
	StatusAttemptsTotal                  uint64 `json:"status_attempts_total"`
	StatusDBAckedTotal                   uint64 `json:"status_db_acked_total"`
	StatusLocalAckedTotal                uint64 `json:"status_local_acked_total"`
	StatusLocalAckErrorsTotal            uint64 `json:"status_local_ack_errors_total"`
	StatusHTTPAcceptedWithoutCommitTotal uint64 `json:"status_http_accepted_without_commit_total"`
	StatusConflictTotal                  uint64 `json:"status_conflict_total"`
	StatusPermanentFailureTotal          uint64 `json:"status_permanent_failure_total"`
	StatusRetryTotal                     uint64 `json:"status_retry_total"`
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
	networkHook  atomic.Pointer[func(governor.NetworkState)]

	accMu                                sync.Mutex
	attemptsTotal                        uint64
	httpAcceptedTotal                    uint64
	dlqTotal                             uint64
	retryTotal                           uint64
	localRemovedTotal                    uint64
	localRemovalErrorsTotal              uint64
	statusAttemptsTotal                  uint64
	statusDBAckedTotal                   uint64
	statusLocalAckedTotal                uint64
	statusLocalAckErrorsTotal            uint64
	statusHTTPAcceptedWithoutCommitTotal uint64
	statusConflictTotal                  uint64
	statusPermanentFailureTotal          uint64
	statusRetryTotal                     uint64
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
		AttemptsTotal:                        f.attemptsTotal,
		HTTPAcceptedTotal:                    f.httpAcceptedTotal,
		DLQTotal:                             f.dlqTotal,
		RetryTotal:                           f.retryTotal,
		LocalRemovedTotal:                    f.localRemovedTotal,
		LocalRemovalErrorsTotal:              f.localRemovalErrorsTotal,
		ForwardedTotal:                       f.httpAcceptedTotal,
		StatusAttemptsTotal:                  f.statusAttemptsTotal,
		StatusDBAckedTotal:                   f.statusDBAckedTotal,
		StatusLocalAckedTotal:                f.statusLocalAckedTotal,
		StatusLocalAckErrorsTotal:            f.statusLocalAckErrorsTotal,
		StatusHTTPAcceptedWithoutCommitTotal: f.statusHTTPAcceptedWithoutCommitTotal,
		StatusConflictTotal:                  f.statusConflictTotal,
		StatusPermanentFailureTotal:          f.statusPermanentFailureTotal,
		StatusRetryTotal:                     f.statusRetryTotal,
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

// SetNetworkStateHook registers a lock-free callback invoked when Forwarder
// connectivity transitions between states (e.g., ONLINE <-> OFFLINE).
func (f *Forwarder) SetNetworkStateHook(fn func(governor.NetworkState)) {
	if fn == nil {
		f.networkHook.Store(nil)
		return
	}
	f.networkHook.Store(&fn)
}

func (f *Forwarder) updateNetworkState(next uint32) {
	prev := f.networkState.Swap(next)
	if prev == next {
		return
	}
	if ptr := f.networkHook.Load(); ptr != nil && *ptr != nil {
		var st governor.NetworkState
		switch next {
		case networkOnline:
			st = governor.NetworkOnline
		case networkOffline:
			st = governor.NetworkOffline
		default:
			st = governor.NetworkUnknown
		}
		(*ptr)(st)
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
		f.processPendingScanStatuses(ctx)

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
			f.updateNetworkState(networkOffline)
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
	f.updateNetworkState(networkOnline)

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

func (f *Forwarder) processPendingScanStatuses(ctx context.Context) {
	statusStore, ok := f.storage.(interfaces.ScanStatusTransportStore)
	if !ok {
		return
	}

	pending, err := statusStore.GetPendingScanStatuses(ctx, 50)
	if err != nil {
		if err.Error() != "DEGRADED_STORAGE: DB not initialized" {
			log.Printf("Forwarder failed to query pending scan statuses: %v", err)
		}
		return
	}
	if len(pending) == 0 {
		return
	}

	byDevice := make(map[string][]events.DurableScanStatus)
	var deviceOrder []string
	for _, st := range pending {
		if st == nil {
			continue
		}
		if st.TenantID != f.tenantID {
			f.accMu.Lock()
			f.statusConflictTotal++
			f.accMu.Unlock()
			sha, _ := st.PayloadSHA256()
			_ = statusStore.MarkScanStatusTransportConflict(ctx, st.TenantID, st.StatusID, sha,
				fmt.Sprintf("scan status tenant %s != forwarder tenant %s", st.TenantID, f.tenantID))
			continue
		}
		if _, exists := byDevice[st.DeviceID]; !exists {
			deviceOrder = append(deviceOrder, st.DeviceID)
		}
		byDevice[st.DeviceID] = append(byDevice[st.DeviceID], *st)
	}

	for _, devID := range deviceOrder {
		if ctx.Err() != nil {
			return
		}
		f.sendScanStatusBatch(ctx, statusStore, devID, byDevice[devID])
	}
}

const (
	maxScanStatusBatchItems    = 100
	maxScanStatusRequestBytes  = 1 << 20 // 1 MiB, matching server maxIngestBodyBytes
	maxScanStatusResponseBytes = 1 << 20
)

func statusAckTargets(ids []string, sentSHA map[string]string) []interfaces.ScanStatusAckTarget {
	targets := make([]interfaces.ScanStatusAckTarget, 0, len(ids))
	for _, sid := range ids {
		targets = append(targets, interfaces.ScanStatusAckTarget{
			StatusID:      sid,
			PayloadSHA256: sentSHA[sid],
		})
	}
	return targets
}

func marshalScanStatusBatch(deviceID string, items []events.DurableScanStatus) ([]byte, error) {
	return json.Marshal(events.ScanStatusBatchRequest{
		DeviceID: deviceID,
		Statuses: items,
	})
}

func (f *Forwarder) sendScanStatusBatch(ctx context.Context, statusStore interfaces.ScanStatusTransportStore, deviceID string, batch []events.DurableScanStatus) {
	if len(batch) == 0 {
		return
	}

	sentSHA := make(map[string]string, len(batch))
	valid := make([]events.DurableScanStatus, 0, len(batch))
	for i := range batch {
		batch[i].Normalize()
		sha, shaErr := batch[i].PayloadSHA256()
		if shaErr != nil {
			f.accMu.Lock()
			f.statusPermanentFailureTotal++
			f.accMu.Unlock()
			_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, batch[i].StatusID, "",
				interfaces.ScanStatusTransportStatePermanentRejected, shaErr.Error())
			continue
		}
		if err := batch[i].Validate(); err != nil {
			f.accMu.Lock()
			f.statusPermanentFailureTotal++
			f.accMu.Unlock()
			termState := interfaces.ScanStatusTransportStatePermanentRejected
			if errors.Is(err, events.ErrScanStatusOversized) {
				termState = interfaces.ScanStatusTransportStatePermanentOversized
			}
			_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, batch[i].StatusID, sha, termState, err.Error())
			continue
		}
		sentSHA[batch[i].StatusID] = sha
		valid = append(valid, batch[i])
	}
	if len(valid) == 0 {
		return
	}

	chunks, payloads, oversized := chunkScanStatusBatch(deviceID, valid, maxScanStatusBatchItems, maxScanStatusRequestBytes)
	for _, item := range oversized {
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, item.StatusID, sentSHA[item.StatusID],
			interfaces.ScanStatusTransportStatePermanentOversized,
			fmt.Sprintf("single scan status exceeds %d-byte transport frame limit", maxScanStatusRequestBytes))
	}

	for idx, chunk := range chunks {
		if ctx.Err() != nil {
			return
		}
		f.sendScanStatusChunk(ctx, statusStore, deviceID, chunk, payloads[idx], sentSHA)
	}
}

func chunkScanStatusBatch(
	deviceID string,
	items []events.DurableScanStatus,
	maxItems, maxBytes int,
) (chunks [][]events.DurableScanStatus, payloads [][]byte, oversized []events.DurableScanStatus) {
	baseBytes, _ := marshalScanStatusBatch(deviceID, []events.DurableScanStatus{})
	overhead := len(baseBytes)

	var cur []events.DurableScanStatus
	curEst := overhead

	flush := func() {
		if len(cur) == 0 {
			return
		}
		p, err := marshalScanStatusBatch(deviceID, cur)
		if err != nil || len(p) <= maxBytes || len(cur) == 1 {
			if err == nil && len(p) > maxBytes && len(cur) == 1 {
				oversized = append(oversized, cur[0])
			} else if err == nil {
				chunks = append(chunks, cur)
				payloads = append(payloads, p)
			}
			cur = nil
			curEst = overhead
			return
		}
		// Exact JSON boundary exceeded estimate: shrink until within maxBytes without dropping items.
		var overflow []events.DurableScanStatus
		for len(cur) > 1 && len(p) > maxBytes {
			last := cur[len(cur)-1]
			overflow = append([]events.DurableScanStatus{last}, overflow...)
			cur = cur[:len(cur)-1]
			p, err = marshalScanStatusBatch(deviceID, cur)
			if err == nil && len(p) <= maxBytes {
				chunks = append(chunks, cur)
				payloads = append(payloads, p)
				cur = nil
				curEst = overhead
				for _, rem := range overflow {
					remBytes, _ := json.Marshal(rem)
					if len(cur) > 0 && (len(cur) >= maxItems || curEst+1+len(remBytes) > maxBytes) {
						remP, remErr := marshalScanStatusBatch(deviceID, cur)
						if remErr == nil && len(remP) <= maxBytes {
							chunks = append(chunks, cur)
							payloads = append(payloads, remP)
						}
						cur = nil
						curEst = overhead
					}
					cur = append(cur, rem)
					if len(cur) == 1 {
						curEst = overhead + len(remBytes)
					} else {
						curEst += 1 + len(remBytes)
					}
				}
				return
			}
		}
		cur = nil
		curEst = overhead
	}

	for _, item := range items {
		itemBytes, err := json.Marshal(item)
		if err != nil {
			oversized = append(oversized, item)
			continue
		}
		// Fast check via single-item batch marshaling when item approaches maxBytes.
		if overhead+len(itemBytes) >= maxBytes {
			singlePayload, sErr := marshalScanStatusBatch(deviceID, []events.DurableScanStatus{item})
			if sErr != nil || len(singlePayload) > maxBytes {
				oversized = append(oversized, item)
				continue
			}
		}
		nextEst := curEst + len(itemBytes)
		if len(cur) > 0 {
			nextEst++ // comma separator
		}
		if len(cur) >= maxItems || nextEst > maxBytes {
			flush()
		}
		cur = append(cur, item)
		if len(cur) == 1 {
			curEst = overhead + len(itemBytes)
		} else {
			curEst += 1 + len(itemBytes)
		}
	}
	flush()
	return chunks, payloads, oversized
}

func (f *Forwarder) sendScanStatusChunk(
	ctx context.Context,
	statusStore interfaces.ScanStatusTransportStore,
	deviceID string,
	chunk []events.DurableScanStatus,
	payload []byte,
	sentSHA map[string]string,
) {
	if len(chunk) == 0 {
		return
	}
	chunkIDs := make([]string, 0, len(chunk))
	for _, item := range chunk {
		chunkIDs = append(chunkIDs, item.StatusID)
	}
	targets := statusAckTargets(chunkIDs, sentSHA)

	if len(payload) == 0 {
		var err error
		payload, err = marshalScanStatusBatch(deviceID, chunk)
		if err != nil {
			_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, err)
			return
		}
	}
	if len(payload) > maxScanStatusRequestBytes {
		if len(chunk) > 1 {
			mid := len(chunk) / 2
			f.sendScanStatusChunk(ctx, statusStore, deviceID, chunk[:mid], nil, sentSHA)
			if ctx.Err() == nil {
				f.sendScanStatusChunk(ctx, statusStore, deviceID, chunk[mid:], nil, sentSHA)
			}
			return
		}
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
			interfaces.ScanStatusTransportStatePermanentOversized,
			fmt.Sprintf("single scan status exceeds %d-byte transport frame limit (%d bytes)", maxScanStatusRequestBytes, len(payload)))
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.apiURL+"/v1/scan-statuses", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	q := req.URL.Query()
	q.Add("tenant_id", f.tenantID)
	req.URL.RawQuery = q.Encode()

	f.accMu.Lock()
	f.statusAttemptsTotal++
	f.accMu.Unlock()

	resp, err := f.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			f.updateNetworkState(networkOffline)
		}
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	defer resp.Body.Close()
	f.updateNetworkState(networkOnline)

	rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxScanStatusResponseBytes))

	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		if len(chunk) > 1 {
			mid := len(chunk) / 2
			f.sendScanStatusChunk(ctx, statusStore, deviceID, chunk[:mid], nil, sentSHA)
			if ctx.Err() == nil {
				f.sendScanStatusChunk(ctx, statusStore, deviceID, chunk[mid:], nil, sentSHA)
			}
			return
		}
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
			interfaces.ScanStatusTransportStatePermanentOversized,
			"server HTTP 413 Request Entity Too Large for single scan status")
		return
	}

	if resp.StatusCode == http.StatusBadRequest {
		var badResp events.ScanStatusBatchResponse
		if json.Unmarshal(rawBody, &badResp) == nil && badResp.TenantID == f.tenantID && badResp.DeviceID == deviceID && len(badResp.RejectedStatuses) > 0 {
			handled := make(map[string]bool)
			for _, item := range badResp.RejectedStatuses {
				sid := strings.ToLower(strings.TrimSpace(item.StatusID))
				if sha, known := sentSHA[sid]; known {
					handled[sid] = true
					f.accMu.Lock()
					f.statusPermanentFailureTotal++
					f.accMu.Unlock()
					_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, sid, sha,
						interfaces.ScanStatusTransportStatePermanentRejected, item.Reason)
				}
			}
			var retryIDs []string
			for _, sid := range chunkIDs {
				if !handled[sid] {
					retryIDs = append(retryIDs, sid)
				}
			}
			if len(retryIDs) > 0 {
				f.accMu.Lock()
				f.statusRetryTotal++
				f.accMu.Unlock()
				_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, statusAckTargets(retryIDs, sentSHA), 0, fmt.Errorf("HTTP 400 partial rejection"))
			}
			return
		}
		if len(chunk) == 1 && strings.Contains(string(rawBody), "Invalid scan status") {
			f.accMu.Lock()
			f.statusPermanentFailureTotal++
			f.accMu.Unlock()
			_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
				interfaces.ScanStatusTransportStatePermanentRejected, string(rawBody))
			return
		}
	}

	if resp.StatusCode == http.StatusAccepted {
		// HTTP 202 indicates only gateway queuing; NEVER treat 202 as durable DB acknowledgement.
		f.accMu.Lock()
		f.statusHTTPAcceptedWithoutCommitTotal++
		f.accMu.Unlock()
		f.reconcileScanStatusReceiptsAfter202(ctx, statusStore, deviceID, sentSHA, chunkIDs)
		return
	}

	if resp.StatusCode == http.StatusConflict {
		var conflictResp events.ScanStatusBatchResponse
		handled := make(map[string]bool)
		if json.Unmarshal(rawBody, &conflictResp) == nil && len(conflictResp.ConflictedStatuses) > 0 {
			for _, item := range conflictResp.ConflictedStatuses {
				sid := strings.ToLower(strings.TrimSpace(item.StatusID))
				if sha, known := sentSHA[sid]; known {
					handled[sid] = true
					f.accMu.Lock()
					f.statusConflictTotal++
					f.accMu.Unlock()
					_ = statusStore.MarkScanStatusTransportConflict(ctx, f.tenantID, sid, sha, "HTTP 409: "+item.Reason)
				}
			}
		}
		for _, sid := range chunkIDs {
			if !handled[sid] {
				f.accMu.Lock()
				f.statusConflictTotal++
				f.accMu.Unlock()
				_ = statusStore.MarkScanStatusTransportConflict(ctx, f.tenantID, sid, sentSHA[sid], "HTTP 409 conflict")
			}
		}
		return
	}

	if resp.StatusCode != http.StatusOK {
		retryAfter := 0
		if resp.StatusCode == http.StatusTooManyRequests {
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if parsed, convErr := strconv.Atoi(ra); convErr == nil {
					retryAfter = parsed
				}
			}
		}
		bodyStr := string(rawBody)
		if len(bodyStr) > 512 {
			bodyStr = bodyStr[:512] + "...(truncated)"
		}
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, retryAfter, fmt.Errorf("HTTP %d: %s", resp.StatusCode, bodyStr))
		return
	}

	var parsed events.ScanStatusBatchResponse
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("invalid status response JSON: %w", err))
		return
	}

	f.applyCommittedScanStatusResponse(ctx, statusStore, deviceID, sentSHA, chunkIDs, &parsed)
}

func (f *Forwarder) reconcileScanStatusReceiptsAfter202(
	ctx context.Context,
	statusStore interfaces.ScanStatusTransportStore,
	deviceID string,
	sentSHA map[string]string,
	sentIDs []string,
) {
	targets := statusAckTargets(sentIDs, sentSHA)
	queries := make([]events.ScanStatusReceiptQuery, 0, len(sentIDs))
	for _, sid := range sentIDs {
		queries = append(queries, events.ScanStatusReceiptQuery{
			StatusID:      sid,
			PayloadSHA256: sentSHA[sid],
		})
	}
	payload, err := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: deviceID,
		Statuses: queries,
	})
	if err != nil {
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	if len(payload) > maxScanStatusRequestBytes {
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0,
			fmt.Errorf("receipt query payload exceeds %d-byte transport frame limit", maxScanStatusRequestBytes))
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.apiURL+"/v1/scan-statuses/receipts", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	q := req.URL.Query()
	q.Add("tenant_id", f.tenantID)
	req.URL.RawQuery = q.Encode()

	resp, err := f.httpClient.Do(req)
	if err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("http 202 without db commit receipt: %w", err))
		return
	}
	defer resp.Body.Close()

	rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxScanStatusResponseBytes))
	if resp.StatusCode != http.StatusOK {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("http 202 without postgresql commit confirmation (receipt HTTP %d)", resp.StatusCode))
		return
	}

	var receiptResp events.ScanStatusBatchResponse
	if err := json.Unmarshal(rawBody, &receiptResp); err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("invalid scan status receipt JSON: %w", err))
		return
	}
	f.applyCommittedScanStatusResponse(ctx, statusStore, deviceID, sentSHA, sentIDs, &receiptResp)
}

func (f *Forwarder) applyCommittedScanStatusResponse(
	ctx context.Context,
	statusStore interfaces.ScanStatusTransportStore,
	deviceID string,
	sentSHA map[string]string,
	sentIDs []string,
	respBody *events.ScanStatusBatchResponse,
) {
	if respBody == nil || !respBody.DBCommitted || respBody.TenantID != f.tenantID || respBody.DeviceID != deviceID {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, statusAckTargets(sentIDs, sentSHA), 0, fmt.Errorf("response lacks verified PostgreSQL commit receipt"))
		return
	}

	handled := make(map[string]bool)
	ackTargets := make([]interfaces.ScanStatusAckTarget, 0, len(respBody.CommittedStatusIDs))
	seenAck := make(map[string]bool)
	for _, rawID := range respBody.CommittedStatusIDs {
		sid := strings.ToLower(strings.TrimSpace(rawID))
		sha, known := sentSHA[sid]
		if !known || seenAck[sid] {
			continue
		}
		seenAck[sid] = true
		handled[sid] = true
		ackTargets = append(ackTargets, interfaces.ScanStatusAckTarget{
			StatusID:      sid,
			PayloadSHA256: sha,
		})
	}

	if len(ackTargets) > 0 {
		f.accMu.Lock()
		f.statusDBAckedTotal += uint64(len(ackTargets))
		f.accMu.Unlock()
		if err := statusStore.AckScanStatusBatch(ctx, f.tenantID, deviceID, ackTargets); err != nil {
			f.accMu.Lock()
			f.statusLocalAckErrorsTotal++
			f.accMu.Unlock()
			log.Printf("CRITICAL: Failed local ACK for committed scan statuses: %v", err)
		} else {
			f.accMu.Lock()
			f.statusLocalAckedTotal += uint64(len(ackTargets))
			f.accMu.Unlock()
		}
	}

	for _, item := range respBody.ConflictedStatuses {
		sid := strings.ToLower(strings.TrimSpace(item.StatusID))
		sha, known := sentSHA[sid]
		if !known || handled[sid] {
			continue
		}
		handled[sid] = true
		f.accMu.Lock()
		f.statusConflictTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportConflict(ctx, f.tenantID, sid, sha, item.Reason)
	}

	for _, item := range respBody.RejectedStatuses {
		sid := strings.ToLower(strings.TrimSpace(item.StatusID))
		sha, known := sentSHA[sid]
		if !known || handled[sid] {
			continue
		}
		handled[sid] = true
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportPermanentFailure(ctx, f.tenantID, sid, sha,
			interfaces.ScanStatusTransportStatePermanentRejected, item.Reason)
	}

	var retryIDs []string
	for _, sid := range sentIDs {
		if !handled[sid] {
			retryIDs = append(retryIDs, sid)
		}
	}
	if len(retryIDs) > 0 {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		_ = statusStore.MarkScanStatusTransportFailed(ctx, f.tenantID, statusAckTargets(retryIDs, sentSHA), 0, fmt.Errorf("awaiting central postgresql commit confirmation"))
	}
}
