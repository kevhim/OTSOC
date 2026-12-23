package batchproto

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/pkg/events"
)

// ReceiverMode standardizes qualification mock HTTP behavior across harness and batchproto pipelines
// while separating HTTP transport receipts from remote database durability.
type ReceiverMode string

const (
	// ModeAAck simulates HTTP 202 ingest receipts and explicit central PostgreSQL DB_COMMITTED ACK for scan statuses.
	ModeAAck ReceiverMode = "mode_a_ack"
	// ModeB404 matches current production harness behavior: HTTP 202 ingest, HTTP 404 on /v1/scan-statuses.
	ModeB404 ReceiverMode = "mode_b_404"
	// ModeCTimeout stalls requests past client HTTP timeouts before recovering (or always if RepeatPermanent=true).
	ModeCTimeout ReceiverMode = "mode_c_timeout"
	// ModeDDisconnect accepts and parses the HTTP request (remote receipt) then drops the TCP socket before HTTP response on attempt 1.
	ModeDDisconnect ReceiverMode = "mode_d_disconnect"
	// ModeEDuplicateAck repeatedly returns duplicate HTTP 202 ingest and duplicate DBCommitted status ACKs to test idempotency.
	ModeEDuplicateAck ReceiverMode = "mode_e_duplicate_ack"
	// ModeFAmbiguousRetry returns HTTP 202 (queued=true, db_committed=false) on /v1/scan-statuses so only /v1/scan-statuses/receipts or retry confirms DB commit.
	ModeFAmbiguousRetry ReceiverMode = "mode_f_ambiguous_retry"
)

// AllReceiverModes returns all six canonical qualification receiver modes in deterministic order.
func AllReceiverModes() []ReceiverMode {
	return []ReceiverMode{
		ModeAAck,
		ModeB404,
		ModeCTimeout,
		ModeDDisconnect,
		ModeEDuplicateAck,
		ModeFAmbiguousRetry,
	}
}

// ReceiverConfig customizes injected fault counts and stall durations on QualificationReceiver.
type ReceiverConfig struct {
	Mode              ReceiverMode
	TenantID          string
	DeviceID          string
	TimeoutDelay      time.Duration
	FaultAttempts     int  // Number of initial failing attempts before recovery (Modes C/D/F); <=0 defaults to 1 (Mode F receipt poll recovers automatically).
	RepeatPermanent   bool // When true in ModeCTimeout / ModeB404, never recovers on subsequent attempts.
	CentralDBDurable  bool // Always false for local mock HTTP receivers unless backed by real PostgreSQL.
	StatusReceiptWait int  // ModeFAmbiguousRetry: how many /receipts queries return queued=true before DBCommitted=true.
}

// ReceiverAccounting distinguishes HTTP transport receipts from mock central DB acknowledgements.
type ReceiverAccounting struct {
	Mode                            ReceiverMode `json:"receiver_mode"`
	CentralDurabilityVerified       bool         `json:"central_durability_verified"`
	RemoteIngestHTTPRequests        uint64       `json:"remote_ingest_http_requests"`
	RemoteIngestHTTPAccepted202     uint64       `json:"remote_ingest_http_accepted_202"`
	RemoteIngestUniqueReceived      uint64       `json:"remote_ingest_unique_received"`
	RemoteScanStatusHTTPRequests    uint64       `json:"remote_scan_status_http_requests"`
	RemoteScanStatus404Count        uint64       `json:"remote_scan_status_404_count"`
	RemoteScanStatusTimeoutCount    uint64       `json:"remote_scan_status_timeout_count"`
	RemoteScanStatusDisconnectCount uint64       `json:"remote_scan_status_disconnect_count"`
	RemoteScanStatus202QueuedCount  uint64       `json:"remote_scan_status_202_queued_count"`
	RemoteScanStatusReceiptQueries  uint64       `json:"remote_scan_status_receipt_queries"`
	RemoteScanStatusMockDBCommitted uint64       `json:"remote_scan_status_mock_db_committed"`
}

// QualificationReceiver provides an isolated HTTP server with explicit A–F receiver modes
// and strict separation of local commit, remote receipt, and remote acknowledgement.
type QualificationReceiver struct {
	cfg    ReceiverConfig
	server *httptest.Server

	mu                     sync.Mutex
	ingestUniqueIDs        map[string]struct{}
	receivedStatusPayloads map[string]events.DurableScanStatus
	receiptPollCount       map[string]int

	ingestReqs       atomic.Uint64
	ingest202        atomic.Uint64
	statusReqs       atomic.Uint64
	status404        atomic.Uint64
	statusTimeouts   atomic.Uint64
	statusDisconnect atomic.Uint64
	status202Queued  atomic.Uint64
	statusReceipts   atomic.Uint64
	statusMockCommit atomic.Uint64
}

// NewQualificationReceiver creates a running local HTTP qualification receiver in the requested mode.
func NewQualificationReceiver(cfg ReceiverConfig) *QualificationReceiver {
	if cfg.Mode == "" {
		cfg.Mode = ModeAAck
	}
	if cfg.TimeoutDelay <= 0 {
		cfg.TimeoutDelay = 250 * time.Millisecond
	}
	if cfg.FaultAttempts <= 0 {
		cfg.FaultAttempts = 1
	}
	r := &QualificationReceiver{
		cfg:                    cfg,
		ingestUniqueIDs:        make(map[string]struct{}),
		receivedStatusPayloads: make(map[string]events.DurableScanStatus),
		receiptPollCount:       make(map[string]int),
	}
	r.server = httptest.NewServer(http.HandlerFunc(r.handleHTTP))
	return r
}

func (r *QualificationReceiver) URL() string {
	return r.server.URL
}

func (r *QualificationReceiver) Close() {
	r.server.Close()
}

// Snapshot returns current transport receipt and mock commit counters.
func (r *QualificationReceiver) Snapshot() ReceiverAccounting {
	r.mu.Lock()
	uniq := uint64(len(r.ingestUniqueIDs))
	mockAcked := uint64(len(r.receivedStatusPayloads))
	if r.statusMockCommit.Load() < mockAcked {
		mockAcked = r.statusMockCommit.Load()
	}
	r.mu.Unlock()

	return ReceiverAccounting{
		Mode:                            r.cfg.Mode,
		CentralDurabilityVerified:       r.cfg.CentralDBDurable,
		RemoteIngestHTTPRequests:        r.ingestReqs.Load(),
		RemoteIngestHTTPAccepted202:     r.ingest202.Load(),
		RemoteIngestUniqueReceived:      uniq,
		RemoteScanStatusHTTPRequests:    r.statusReqs.Load(),
		RemoteScanStatus404Count:        r.status404.Load(),
		RemoteScanStatusTimeoutCount:    r.statusTimeouts.Load(),
		RemoteScanStatusDisconnectCount: r.statusDisconnect.Load(),
		RemoteScanStatus202QueuedCount:  r.status202Queued.Load(),
		RemoteScanStatusReceiptQueries:  r.statusReceipts.Load(),
		RemoteScanStatusMockDBCommitted: r.statusMockCommit.Load(),
	}
}

func (r *QualificationReceiver) waitOrCancel(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func hijackAndDrop(w http.ResponseWriter) bool {
	if hj, ok := w.(http.Hijacker); ok {
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
			return true
		}
	}
	return false
}

func (r *QualificationReceiver) handleHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<20))

	switch {
	case req.URL.Path == "/v1/ingest" && req.Method == http.MethodPost:
		attempt := int(r.ingestReqs.Add(1))
		var ev events.CanonicalEvent
		if json.Unmarshal(body, &ev) == nil && ev.EventID != "" {
			r.mu.Lock()
			r.ingestUniqueIDs[ev.EventID] = struct{}{}
			r.mu.Unlock()
		}

		if r.cfg.Mode == ModeCTimeout && (r.cfg.RepeatPermanent || attempt <= r.cfg.FaultAttempts) {
			r.waitOrCancel(req.Context(), r.cfg.TimeoutDelay)
			return
		}
		if r.cfg.Mode == ModeDDisconnect && attempt <= r.cfg.FaultAttempts {
			if hijackAndDrop(w) {
				return
			}
		}

		r.ingest202.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("Accepted\n"))
		return

	case req.URL.Path == "/v1/scan-statuses" && req.Method == http.MethodPost:
		attempt := int(r.statusReqs.Add(1))

		if r.cfg.Mode == ModeB404 {
			r.status404.Add(1)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.cfg.Mode == ModeCTimeout && (r.cfg.RepeatPermanent || attempt <= r.cfg.FaultAttempts) {
			r.statusTimeouts.Add(1)
			r.waitOrCancel(req.Context(), r.cfg.TimeoutDelay)
			return
		}

		var batchReq events.ScanStatusBatchRequest
		if err := json.Unmarshal(body, &batchReq); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		// Record remote receipt before Mode D TCP disconnect!
		r.mu.Lock()
		committedIDs := make([]string, 0, len(batchReq.Statuses))
		for _, s := range batchReq.Statuses {
			s.Normalize()
			r.receivedStatusPayloads[strings.ToLower(s.StatusID)] = s
			committedIDs = append(committedIDs, s.StatusID)
		}
		r.mu.Unlock()

		if r.cfg.Mode == ModeDDisconnect && attempt <= r.cfg.FaultAttempts {
			r.statusDisconnect.Add(1)
			if hijackAndDrop(w) {
				return
			}
		}

		if r.cfg.Mode == ModeFAmbiguousRetry && attempt <= r.cfg.FaultAttempts {
			r.status202Queued.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				DBCommitted:     false,
				Queued:          true,
				TenantID:        r.cfg.TenantID,
				DeviceID:        batchReq.DeviceID,
				QueuedStatusIDs: committedIDs,
			})
			return
		}

		r.statusMockCommit.Add(uint64(len(committedIDs)))
		if r.cfg.Mode == ModeEDuplicateAck && len(committedIDs) > 0 {
			committedIDs = append(committedIDs, committedIDs[0])
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
			DBCommitted:        true,
			TenantID:           r.cfg.TenantID,
			DeviceID:           batchReq.DeviceID,
			CommittedStatusIDs: committedIDs,
		})
		return

	case req.URL.Path == "/v1/scan-statuses/receipts" && req.Method == http.MethodPost:
		r.statusReceipts.Add(1)
		var rReq events.ScanStatusReceiptRequest
		if err := json.Unmarshal(body, &rReq); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.mu.Lock()
		committed := make([]string, 0, len(rReq.Statuses))
		queued := make([]string, 0)
		for _, q := range rReq.Statuses {
			sid := strings.ToLower(strings.TrimSpace(q.StatusID))
			r.receiptPollCount[sid]++
			if stored, ok := r.receivedStatusPayloads[sid]; ok {
				sha, _ := stored.PayloadSHA256()
				if (q.PayloadSHA256 == "" || strings.EqualFold(sha, q.PayloadSHA256)) && r.receiptPollCount[sid] > r.cfg.StatusReceiptWait {
					committed = append(committed, q.StatusID)
				} else {
					queued = append(queued, q.StatusID)
				}
			} else {
				queued = append(queued, q.StatusID)
			}
		}
		r.mu.Unlock()

		dbCommitted := len(committed) > 0
		if dbCommitted {
			r.statusMockCommit.Add(uint64(len(committed)))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
			DBCommitted:        dbCommitted,
			Queued:             len(queued) > 0,
			TenantID:           r.cfg.TenantID,
			DeviceID:           rReq.DeviceID,
			CommittedStatusIDs: committed,
			QueuedStatusIDs:    queued,
		})
		return

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}
