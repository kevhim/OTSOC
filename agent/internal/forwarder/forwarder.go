package forwarder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"redcyberfox/agent/internal/storage"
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

	mu                   sync.Mutex
	wakeup               chan struct{}
	cancel               context.CancelFunc
	wg                   sync.WaitGroup
	started              bool
	stopped              bool
	networkState         atomic.Uint32
	experimentalV2Ranges atomic.Bool
	networkHook          atomic.Pointer[func(governor.NetworkState)]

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

const forwarderBurstCoalesceWindow = 500 * time.Millisecond

func (f *Forwarder) run(ctx context.Context) {
	defer f.wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	ctrl, hasCtrl := f.storage.(storage.GroupWriterController)
	coordStore, hasCoord := f.storage.(storage.CoordinatedForwarderBatchStore)
	var lastWorkAt time.Time
	var statusRetryPauseUntil time.Time
	statusConsecEndpointFails := 0
	fromWakeup := false

	for {
		if fromWakeup && hasCtrl && ctrl.WriterEnabled() && !lastWorkAt.IsZero() {
			if since := time.Since(lastWorkAt); since < forwarderBurstCoalesceWindow {
				cTimer := time.NewTimer(forwarderBurstCoalesceWindow - since)
				select {
				case <-ctx.Done():
					cTimer.Stop()
					return
				case <-ticker.C:
					cTimer.Stop()
				case <-cTimer.C:
				}
			}
		}

		if hasCtrl && ctrl.WriterEnabled() && hasCoord {
			var mutBatch storage.ForwarderMutationBatch
			evCount := f.processPendingWithBatch(ctx, &mutBatch)
			stLimit := 200
			if statusConsecEndpointFails > 0 {
				stLimit = 50
			}
			stCount := 0
			// When /v1/scan-statuses repeatedly fails at the transport/404 level,
			// probe one bounded row with exponential backoff (5s..30s) rather than
			// re-scanning or mutating the entire un-ACKed backlog every cycle.
			now := time.Now()
			if statusRetryPauseUntil.IsZero() || now.Add(250*time.Millisecond).After(statusRetryPauseUntil) {
				var saw404, sawAsync202 bool
				stCount, saw404, sawAsync202 = f.processPendingScanStatusesEx(ctx, &mutBatch, stLimit)
				if (saw404 || (len(mutBatch.StatusFailures) > 0 && !sawAsync202)) && len(mutBatch.StatusAcks) == 0 && len(mutBatch.StatusConflicts) == 0 && len(mutBatch.StatusPermanentFailures) == 0 {
					statusConsecEndpointFails++
					shift := statusConsecEndpointFails - 1
					if shift > 3 {
						shift = 3
					}
					backoffSec := 5 << shift
					if backoffSec > 30 {
						backoffSec = 30
					}
					statusRetryPauseUntil = now.Add(time.Duration(backoffSec) * time.Second)
					stCount = 0
				} else {
					statusConsecEndpointFails = 0
					statusRetryPauseUntil = time.Time{}
				}
			}
			f.flushForwarderMutationBatch(ctx, coordStore, &mutBatch)
			if evCount > 0 || stCount > 0 || len(mutBatch.StatusFailures) > 0 {
				lastWorkAt = time.Now()
			}
			if (evCount >= 50 || (statusConsecEndpointFails == 0 && stCount >= stLimit)) && ctx.Err() == nil {
				fromWakeup = false
				continue
			}
		} else {
			f.processPending(ctx)
			f.processPendingScanStatuses(ctx)
		}
		if f.experimentalV2Ranges.Load() {
			f.processPendingScanRanges(ctx)
		}

		fromWakeup = false
		select {
		case <-ctx.Done():
			return
		case <-f.wakeup:
			fromWakeup = true
		case <-ticker.C:
		}
	}
}

func (f *Forwarder) flushForwarderMutationBatch(ctx context.Context, coordStore storage.CoordinatedForwarderBatchStore, batch *storage.ForwarderMutationBatch) {
	if batch == nil {
		return
	}
	if len(batch.RemoveEventIDs) == 0 &&
		len(batch.StatusAcks) == 0 &&
		len(batch.StatusFailures) == 0 &&
		len(batch.StatusConflicts) == 0 &&
		len(batch.StatusPermanentFailures) == 0 {
		return
	}

	res, err := coordStore.CommitForwarderBatch(ctx, *batch)
	if len(batch.RemoveEventIDs) > 0 {
		if err != nil || res.RemoveErr != nil {
			rErr := err
			if rErr == nil {
				rErr = res.RemoveErr
			}
			f.accMu.Lock()
			f.localRemovalErrorsTotal += uint64(len(batch.RemoveEventIDs))
			f.accMu.Unlock()
			log.Printf("CRITICAL: Failed to batch remove %d events after 202 response: %v", len(batch.RemoveEventIDs), rErr)
		} else {
			f.accMu.Lock()
			f.localRemovedTotal += uint64(len(batch.RemoveEventIDs))
			f.accMu.Unlock()
		}
	}

	for i, ack := range batch.StatusAcks {
		var aErr error
		if err != nil {
			aErr = err
		} else if i < len(res.StatusAckErrs) {
			aErr = res.StatusAckErrs[i]
		}
		if aErr != nil {
			f.accMu.Lock()
			f.statusLocalAckErrorsTotal += uint64(len(ack.Targets))
			f.accMu.Unlock()
			log.Printf("CRITICAL: Failed local ACK for committed scan statuses: %v", aErr)
		} else {
			f.accMu.Lock()
			f.statusLocalAckedTotal += uint64(len(ack.Targets))
			f.accMu.Unlock()
		}
	}
}

func (f *Forwarder) processPending(ctx context.Context) {
	f.processPendingWithBatch(ctx, nil)
}

func (f *Forwarder) processPendingWithBatch(ctx context.Context, mutBatch *storage.ForwarderMutationBatch) int {
	eventsList, err := f.storage.GetPendingEvents(ctx, 50)
	if err != nil {
		if err.Error() != "DEGRADED_STORAGE: DB not initialized" {
			log.Printf("Forwarder failed to get pending events: %v", err)
		}
		return 0
	}

	remover, hasBatchRemover := f.storage.(storage.BatchEventRemover)
	ctrl, hasCtrl := f.storage.(storage.GroupWriterController)
	useBatchRemoval := mutBatch != nil || (hasBatchRemover && hasCtrl && ctrl.WriterEnabled())

	var acceptedIDs []string
	for _, ev := range eventsList {
		if ctx.Err() != nil {
			break
		}
		if accepted := f.sendEventInternal(ctx, ev, useBatchRemoval); accepted && useBatchRemoval {
			acceptedIDs = append(acceptedIDs, ev.EventID)
		}
	}

	if mutBatch != nil {
		mutBatch.RemoveEventIDs = append(mutBatch.RemoveEventIDs, acceptedIDs...)
		return len(eventsList)
	}

	if useBatchRemoval && len(acceptedIDs) > 0 {
		if err := remover.RemoveEventsBatch(ctx, acceptedIDs); err != nil {
			f.accMu.Lock()
			f.localRemovalErrorsTotal += uint64(len(acceptedIDs))
			f.accMu.Unlock()
			log.Printf("CRITICAL: Failed to batch remove %d events after 202 response: %v", len(acceptedIDs), err)
		} else {
			f.accMu.Lock()
			f.localRemovedTotal += uint64(len(acceptedIDs))
			f.accMu.Unlock()
		}
	}
	return len(eventsList)
}

func (f *Forwarder) sendEvent(ctx context.Context, event *events.CanonicalEvent) {
	f.sendEventInternal(ctx, event, false)
}

func (f *Forwarder) sendEventInternal(ctx context.Context, event *events.CanonicalEvent, deferRemove bool) bool {
	if event.TenantID != f.tenantID {
		f.accMu.Lock()
		f.dlqTotal++
		f.accMu.Unlock()
		err := f.storage.MoveToDLQ(ctx, event, "tenant_mismatch", fmt.Sprintf("Event tenant %s != forwarder tenant %s", event.TenantID, f.tenantID))
		if err != nil {
			log.Printf("CRITICAL: Failed to move tenant mismatched event %s to DLQ: %v", event.EventID, err)
		}
		return false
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
		return false
	}

	req, err := http.NewRequestWithContext(ctx, "POST", f.apiURL+"/v1/ingest", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.retryTotal++
		f.accMu.Unlock()
		if err := f.storage.MarkFailed(ctx, event.EventID, 0, err); err != nil {
			log.Printf("CRITICAL: Failed to mark event %s as failed (req creation): %v", event.EventID, err)
		}
		return false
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
		return false
	}
	defer resp.Body.Close()
	f.updateNetworkState(networkOnline)

	// Bounded response read to prevent memory exhaustion on oversized upstream bodies
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))

	if resp.StatusCode == http.StatusAccepted { // 202
		f.accMu.Lock()
		f.httpAcceptedTotal++
		f.accMu.Unlock()

		if deferRemove {
			return true
		}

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
		return true
	}

	if resp.StatusCode == http.StatusConflict { // 409
		bodyStr := string(body)
		sum := sha256.Sum256(payload)
		payloadHash := hex.EncodeToString(sum[:])
		if isVerifiedIdempotentDuplicate(body, event, f.tenantID, payloadHash) {
			f.accMu.Lock()
			f.httpAcceptedTotal++
			f.accMu.Unlock()
			if !deferRemove {
				if err := f.storage.RemoveEvent(ctx, event.EventID); err != nil {
					f.accMu.Lock()
					f.localRemovalErrorsTotal++
					f.accMu.Unlock()
					log.Printf("CRITICAL: Failed to remove idempotent-duplicate event %s after 409 response: %v", event.EventID, err)
				} else {
					f.accMu.Lock()
					f.localRemovedTotal++
					f.accMu.Unlock()
				}
			}
			return true
		}
		// Conflicting payload or stream identity: preserve event and surface conflict.
		if len(bodyStr) > 512 {
			bodyStr = bodyStr[:512] + "...(truncated)"
		}
		f.accMu.Lock()
		f.retryTotal++
		f.accMu.Unlock()
		log.Printf("ERROR: HTTP 409 conflict for event %s (preserving in queue): %s", event.EventID, bodyStr)
		if err := f.storage.MarkFailed(ctx, event.EventID, 0, fmt.Errorf("HTTP 409 conflict: %s", bodyStr)); err != nil {
			log.Printf("CRITICAL: Failed to mark event %s as failed (HTTP 409): %v", event.EventID, err)
		}
		return false
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden { // 401 / 403
		bodyStr := string(body)
		if len(bodyStr) > 512 {
			bodyStr = bodyStr[:512] + "...(truncated)"
		}
		f.accMu.Lock()
		f.retryTotal++
		f.accMu.Unlock()
		log.Printf("CRITICAL: Authentication/authorization failure (HTTP %d) for event %s; preserving event in durable queue until credentials/policy are corrected: %s", resp.StatusCode, event.EventID, bodyStr)
		if err := f.storage.MarkFailed(ctx, event.EventID, 0, fmt.Errorf("HTTP %d auth/policy error: %s", resp.StatusCode, bodyStr)); err != nil {
			log.Printf("CRITICAL: Failed to mark event %s as failed (HTTP %d): %v", event.EventID, resp.StatusCode, err)
		}
		return false
	}

	if failureType, isPermanent := classifyPermanentEventHTTPFailure(resp.StatusCode); isPermanent {
		bodyStr := string(body)
		if len(bodyStr) > 512 {
			bodyStr = bodyStr[:512] + "...(truncated)"
		}
		if err := f.storage.MoveToDLQ(ctx, event, failureType, bodyStr); err != nil {
			log.Printf("CRITICAL: Failed to move event %s to DLQ after %d (preserving in queue): %v", event.EventID, resp.StatusCode, err)
			return false
		}
		f.accMu.Lock()
		f.dlqTotal++
		f.accMu.Unlock()
		return false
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
	return false
}

// classifyPermanentEventHTTPFailure classifies HTTP status codes that represent
// permanent client/payload validation failures (400, 413, 422) and should move
// to DLQ immediately rather than retrying indefinitely.
// 401/403 (auth/policy) and 409 (conflict) are intentionally excluded so they
// never cause irreversible event loss.
func classifyPermanentEventHTTPFailure(statusCode int) (string, bool) {
	switch statusCode {
	case http.StatusBadRequest:
		return "http_400", true
	case http.StatusRequestEntityTooLarge:
		return "http_413_payload_too_large", true
	case http.StatusUnprocessableEntity:
		return "http_422_unprocessable_entity", true
	default:
		return "", false
	}
}

type conflictDuplicateProof struct {
	Status      string `json:"status"`
	EventID     string `json:"event_id"`
	TenantID    string `json:"tenant_id"`
	PayloadHash string `json:"payload_hash"`
}

func isVerifiedIdempotentDuplicate(body []byte, event *events.CanonicalEvent, expectedTenantID, payloadHash string) bool {
	if event == nil || event.EventID == "" || expectedTenantID == "" || event.TenantID != expectedTenantID || payloadHash == "" {
		return false
	}
	var proof conflictDuplicateProof
	if err := json.Unmarshal(body, &proof); err != nil {
		return false
	}
	if proof.Status != "duplicate_accepted" && proof.Status != "already_exists" {
		return false
	}
	return proof.EventID == event.EventID &&
		proof.TenantID == expectedTenantID &&
		proof.PayloadHash == payloadHash
}

type statusMutationSink struct {
	f                 *Forwarder
	store             interfaces.ScanStatusTransportStore
	mutBatch          *storage.ForwarderMutationBatch
	sawUnsupported404 bool
	sawAsyncAccepted  bool
}

func (s *statusMutationSink) ackBatch(ctx context.Context, tenantID, deviceID string, ackTargets []interfaces.ScanStatusAckTarget) {
	if s.mutBatch != nil {
		s.f.accMu.Lock()
		s.f.statusDBAckedTotal += uint64(len(ackTargets))
		s.f.accMu.Unlock()
		s.mutBatch.StatusAcks = append(s.mutBatch.StatusAcks, storage.ForwarderStatusAck{
			TenantID: tenantID,
			DeviceID: deviceID,
			Targets:  ackTargets,
		})
		return
	}
	s.f.accMu.Lock()
	s.f.statusDBAckedTotal += uint64(len(ackTargets))
	s.f.accMu.Unlock()
	if err := s.store.AckScanStatusBatch(ctx, tenantID, deviceID, ackTargets); err != nil {
		s.f.accMu.Lock()
		s.f.statusLocalAckErrorsTotal++
		s.f.accMu.Unlock()
		log.Printf("CRITICAL: Failed local ACK for committed scan statuses: %v", err)
	} else {
		s.f.accMu.Lock()
		s.f.statusLocalAckedTotal += uint64(len(ackTargets))
		s.f.accMu.Unlock()
	}
}

func (s *statusMutationSink) markFailed(ctx context.Context, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) {
	if s.mutBatch != nil {
		s.mutBatch.StatusFailures = append(s.mutBatch.StatusFailures, storage.ForwarderStatusFailure{
			TenantID:   tenantID,
			Targets:    targets,
			RetryAfter: retryAfter,
			SendErr:    sendErr,
		})
		return
	}
	_ = s.store.MarkScanStatusTransportFailed(ctx, tenantID, targets, retryAfter, sendErr)
}

func (s *statusMutationSink) markConflict(ctx context.Context, tenantID, statusID, payloadSHA256, reason string) {
	if s.mutBatch != nil {
		s.mutBatch.StatusConflicts = append(s.mutBatch.StatusConflicts, storage.ForwarderStatusConflict{
			TenantID:      tenantID,
			StatusID:      statusID,
			PayloadSHA256: payloadSHA256,
			Reason:        reason,
		})
		return
	}
	_ = s.store.MarkScanStatusTransportConflict(ctx, tenantID, statusID, payloadSHA256, reason)
}

func (s *statusMutationSink) markPermanentFailure(ctx context.Context, tenantID, statusID, payloadSHA256, terminalState, reason string) {
	if s.mutBatch != nil {
		s.mutBatch.StatusPermanentFailures = append(s.mutBatch.StatusPermanentFailures, storage.ForwarderStatusPermanentFailure{
			TenantID:      tenantID,
			StatusID:      statusID,
			PayloadSHA256: payloadSHA256,
			TerminalState: terminalState,
			Reason:        reason,
		})
		return
	}
	_ = s.store.MarkScanStatusTransportPermanentFailure(ctx, tenantID, statusID, payloadSHA256, terminalState, reason)
}

func (f *Forwarder) processPendingScanStatuses(ctx context.Context) {
	f.processPendingScanStatusesWithBatch(ctx, nil)
}

func (f *Forwarder) processPendingScanStatusesWithBatch(ctx context.Context, mutBatch *storage.ForwarderMutationBatch) int {
	return f.processPendingScanStatusesWithLimit(ctx, mutBatch, 50)
}

func (f *Forwarder) processPendingScanStatusesWithLimit(ctx context.Context, mutBatch *storage.ForwarderMutationBatch, limit int) int {
	n, _, _ := f.processPendingScanStatusesEx(ctx, mutBatch, limit)
	return n
}

func (f *Forwarder) processPendingScanStatusesEx(ctx context.Context, mutBatch *storage.ForwarderMutationBatch, limit int) (int, bool, bool) {
	statusStore, ok := f.storage.(interfaces.ScanStatusTransportStore)
	if !ok {
		return 0, false, false
	}
	if limit <= 0 {
		limit = 50
	}

	pending, err := statusStore.GetPendingScanStatuses(ctx, limit)
	if err != nil {
		if err.Error() != "DEGRADED_STORAGE: DB not initialized" {
			log.Printf("Forwarder failed to query pending scan statuses: %v", err)
		}
		return 0, false, false
	}
	if len(pending) == 0 {
		return 0, false, false
	}

	sink := &statusMutationSink{
		f:        f,
		store:    statusStore,
		mutBatch: mutBatch,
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
			sink.markConflict(ctx, st.TenantID, st.StatusID, sha,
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
			return len(pending), sink.sawUnsupported404, sink.sawAsyncAccepted
		}
		f.sendScanStatusBatch(ctx, sink, devID, byDevice[devID])
	}
	return len(pending), sink.sawUnsupported404, sink.sawAsyncAccepted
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

func (f *Forwarder) sendScanStatusBatch(ctx context.Context, sink *statusMutationSink, deviceID string, batch []events.DurableScanStatus) {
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
			sink.markPermanentFailure(ctx, f.tenantID, batch[i].StatusID, "",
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
			sink.markPermanentFailure(ctx, f.tenantID, batch[i].StatusID, sha, termState, err.Error())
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
		sink.markPermanentFailure(ctx, f.tenantID, item.StatusID, sentSHA[item.StatusID],
			interfaces.ScanStatusTransportStatePermanentOversized,
			fmt.Sprintf("single scan status exceeds %d-byte transport frame limit", maxScanStatusRequestBytes))
	}

	for idx, chunk := range chunks {
		if ctx.Err() != nil {
			return
		}
		f.sendScanStatusChunk(ctx, sink, deviceID, chunk, payloads[idx], sentSHA)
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
	sink *statusMutationSink,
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
			sink.markFailed(ctx, f.tenantID, targets, 0, err)
			return
		}
	}
	if len(payload) > maxScanStatusRequestBytes {
		if len(chunk) > 1 {
			mid := len(chunk) / 2
			f.sendScanStatusChunk(ctx, sink, deviceID, chunk[:mid], nil, sentSHA)
			if ctx.Err() == nil {
				f.sendScanStatusChunk(ctx, sink, deviceID, chunk[mid:], nil, sentSHA)
			}
			return
		}
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		sink.markPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
			interfaces.ScanStatusTransportStatePermanentOversized,
			fmt.Sprintf("single scan status exceeds %d-byte transport frame limit (%d bytes)", maxScanStatusRequestBytes, len(payload)))
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.apiURL+"/v1/scan-statuses", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, targets, 0, err)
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
		sink.markFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	defer resp.Body.Close()
	f.updateNetworkState(networkOnline)

	rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxScanStatusResponseBytes))

	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		if len(chunk) > 1 {
			mid := len(chunk) / 2
			f.sendScanStatusChunk(ctx, sink, deviceID, chunk[:mid], nil, sentSHA)
			if ctx.Err() == nil {
				f.sendScanStatusChunk(ctx, sink, deviceID, chunk[mid:], nil, sentSHA)
			}
			return
		}
		f.accMu.Lock()
		f.statusPermanentFailureTotal++
		f.accMu.Unlock()
		sink.markPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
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
					sink.markPermanentFailure(ctx, f.tenantID, sid, sha,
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
				sink.markFailed(ctx, f.tenantID, statusAckTargets(retryIDs, sentSHA), 0, fmt.Errorf("HTTP 400 partial rejection"))
			}
			return
		}
		if len(chunk) == 1 && strings.Contains(string(rawBody), "Invalid scan status") {
			f.accMu.Lock()
			f.statusPermanentFailureTotal++
			f.accMu.Unlock()
			sink.markPermanentFailure(ctx, f.tenantID, chunk[0].StatusID, sentSHA[chunk[0].StatusID],
				interfaces.ScanStatusTransportStatePermanentRejected, string(rawBody))
			return
		}
	}

	if resp.StatusCode == http.StatusAccepted {
		// HTTP 202 indicates only gateway queuing; NEVER treat 202 as durable DB acknowledgement.
		f.accMu.Lock()
		f.statusHTTPAcceptedWithoutCommitTotal++
		f.accMu.Unlock()
		if sink != nil {
			sink.sawAsyncAccepted = true
		}
		f.reconcileScanStatusReceiptsAfter202(ctx, sink, deviceID, sentSHA, chunkIDs)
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
					sink.markConflict(ctx, f.tenantID, sid, sha, "HTTP 409: "+item.Reason)
				}
			}
		}
		for _, sid := range chunkIDs {
			if !handled[sid] {
				f.accMu.Lock()
				f.statusConflictTotal++
				f.accMu.Unlock()
				sink.markConflict(ctx, f.tenantID, sid, sentSHA[sid], "HTTP 409 conflict")
			}
		}
		return
	}

	if resp.StatusCode == http.StatusNotFound {
		// HTTP 404 indicates an unsupported /v1/scan-statuses endpoint rather than a
		// per-record transient failure: keep rows PENDING without burning SQLite retry budgets.
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		if sink != nil {
			sink.sawUnsupported404 = true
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
		sink.markFailed(ctx, f.tenantID, targets, retryAfter, fmt.Errorf("HTTP %d: %s", resp.StatusCode, bodyStr))
		return
	}

	var parsed events.ScanStatusBatchResponse
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("invalid status response JSON: %w", err))
		return
	}

	f.applyCommittedScanStatusResponse(ctx, sink, deviceID, sentSHA, chunkIDs, &parsed)
}

func (f *Forwarder) reconcileScanStatusReceiptsAfter202(
	ctx context.Context,
	sink *statusMutationSink,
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
		sink.markFailed(ctx, f.tenantID, targets, 0, err)
		return
	}
	if len(payload) > maxScanStatusRequestBytes {
		sink.markFailed(ctx, f.tenantID, targets, 0,
			fmt.Errorf("receipt query payload exceeds %d-byte transport frame limit", maxScanStatusRequestBytes))
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.apiURL+"/v1/scan-statuses/receipts", bytes.NewReader(payload))
	if err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, targets, 0, err)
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
		sink.markFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("http 202 without db commit receipt: %w", err))
		return
	}
	defer resp.Body.Close()

	rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxScanStatusResponseBytes))
	if resp.StatusCode == http.StatusNotFound {
		// HTTP 404 indicates an unsupported /v1/scan-statuses endpoint rather than a
		// per-record transient failure: keep rows PENDING without burning SQLite retry budgets.
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		if sink != nil {
			sink.sawUnsupported404 = true
		}
		return
	}

	if resp.StatusCode != http.StatusOK {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("http 202 without postgresql commit confirmation (receipt HTTP %d)", resp.StatusCode))
		return
	}

	var receiptResp events.ScanStatusBatchResponse
	if err := json.Unmarshal(rawBody, &receiptResp); err != nil {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, targets, 0, fmt.Errorf("invalid scan status receipt JSON: %w", err))
		return
	}
	f.applyCommittedScanStatusResponse(ctx, sink, deviceID, sentSHA, sentIDs, &receiptResp)
}

func (f *Forwarder) applyCommittedScanStatusResponse(
	ctx context.Context,
	sink *statusMutationSink,
	deviceID string,
	sentSHA map[string]string,
	sentIDs []string,
	respBody *events.ScanStatusBatchResponse,
) {
	if respBody == nil || !respBody.DBCommitted || respBody.TenantID != f.tenantID || respBody.DeviceID != deviceID {
		f.accMu.Lock()
		f.statusRetryTotal++
		f.accMu.Unlock()
		sink.markFailed(ctx, f.tenantID, statusAckTargets(sentIDs, sentSHA), 0, fmt.Errorf("response lacks verified PostgreSQL commit receipt"))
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
		sink.ackBatch(ctx, f.tenantID, deviceID, ackTargets)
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
		sink.markConflict(ctx, f.tenantID, sid, sha, item.Reason)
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
		sink.markPermanentFailure(ctx, f.tenantID, sid, sha,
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
		sink.markFailed(ctx, f.tenantID, statusAckTargets(retryIDs, sentSHA), 0, fmt.Errorf("awaiting central postgresql commit confirmation"))
	}
}

type scanRangeStore interface {
	GetPendingScanRanges(ctx context.Context, limit int) ([]storage.ScanRangeRecord, error)
	AckScanRangeInterval(ctx context.Context, tenantID, deviceID, genID string, origStart, accStart, accEnd uint64) error
}

// SetExperimentalV2Ranges enables or disables opt-in v2 clean-range forwarding.
func (f *Forwarder) SetExperimentalV2Ranges(enabled bool) {
	f.experimentalV2Ranges.Store(enabled)
}

func (f *Forwarder) processPendingScanRanges(ctx context.Context) {
	rs, ok := f.storage.(scanRangeStore)
	if !ok {
		return
	}
	ranges, err := rs.GetPendingScanRanges(ctx, 32)
	if err != nil || len(ranges) == 0 {
		return
	}
	for _, r := range ranges {
		body, _ := json.Marshal(map[string]any{
			"range_id":             r.RangeID,
			"tenant_id":            r.TenantID,
			"device_id":            r.DeviceID,
			"stream_generation_id": r.StreamGenerationID,
			"start_seq":            r.StartSeq,
			"end_seq":              r.EndSeq,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.apiURL+"/v2/scan-status-ranges", bytes.NewReader(body))
		if err != nil {
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-OTSOC-Range-Protocol", "v2")
		resp, err := f.httpClient.Do(req)
		if err != nil {
			continue
		}
		var out struct {
			AcceptedRanges [][2]uint64 `json:"accepted_ranges"`
		}
		if resp.StatusCode == http.StatusOK {
			_ = json.NewDecoder(resp.Body).Decode(&out)
			for _, iv := range out.AcceptedRanges {
				if ackErr := rs.AckScanRangeInterval(ctx, r.TenantID, r.DeviceID, r.StreamGenerationID, r.StartSeq, iv[0], iv[1]); ackErr != nil {
					log.Printf("[Forwarder] AckScanRangeInterval failed for range %s [%d..%d]: %v", r.RangeID, iv[0], iv[1], ackErr)
					break
				}
			}
		}
		_ = resp.Body.Close()
	}
}
