package qualification

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/pkg/events"
)

// ReceiverMode identifies the controlled HTTP behavior of the qualification central receiver mock.
// None of these mock modes exercise real PostgreSQL or Valkey persistence.
type ReceiverMode string

const (
	ReceiverModeHTTP200          ReceiverMode = "mode_a_http200"
	ReceiverModeHTTP202          ReceiverMode = "mode_b_http202"
	ReceiverModeHTTP404          ReceiverMode = "mode_c_http404"
	ReceiverModeOfflineReconnect ReceiverMode = "mode_d_offline_reconnect"
	ReceiverModeHTTP5xx          ReceiverMode = "mode_e_http5xx"
)

// ParseReceiverMode validates and normalizes a ReceiverMode CLI flag string.
func ParseReceiverMode(raw string) (ReceiverMode, error) {
	switch ReceiverMode(strings.TrimSpace(raw)) {
	case "":
		return "", nil
	case ReceiverModeHTTP200:
		return ReceiverModeHTTP200, nil
	case ReceiverModeHTTP202:
		return ReceiverModeHTTP202, nil
	case ReceiverModeHTTP404:
		return ReceiverModeHTTP404, nil
	case ReceiverModeOfflineReconnect:
		return ReceiverModeOfflineReconnect, nil
	case ReceiverModeHTTP5xx:
		return ReceiverModeHTTP5xx, nil
	default:
		return "", fmt.Errorf("unsupported receiver mode %q (want mode_a_http200, mode_b_http202, mode_c_http404, mode_d_offline_reconnect, or mode_e_http5xx)", raw)
	}
}

// ReceiverConfig configures an isolated QualificationReceiver mock server.
type ReceiverConfig struct {
	Mode             ReceiverMode
	AsyncCommitDelay time.Duration // Mode B: 0 keeps 202 statuses unconfirmed; >0 confirms via /receipts after delay.
	OutageAfter      time.Duration // Mode D/E: delay from server start before outage/5xx window begins.
	OutageDuration   time.Duration // Mode D/E: 0 keeps permanent outage/5xx; >0 recovers to 200 OK after duration.
}

// ExpectsEventualStatusAck reports whether this mode is expected to eventually confirm DBCommitted=true.
func (c ReceiverConfig) ExpectsEventualStatusAck() bool {
	switch c.Mode {
	case ReceiverModeHTTP200:
		return true
	case ReceiverModeHTTP202:
		return c.AsyncCommitDelay > 0
	case ReceiverModeOfflineReconnect, ReceiverModeHTTP5xx:
		return c.OutageDuration > 0
	default:
		return false
	}
}

// ModeLabel returns an explicit non-PG-durable label matching reconciliation provenance requirements.
func (c ReceiverConfig) ModeLabel() string {
	switch c.Mode {
	case ReceiverModeHTTP200:
		return "local_mock_mode_a_http200_sync_commit_sim_not_pg_durable"
	case ReceiverModeHTTP202:
		if c.AsyncCommitDelay > 0 {
			return "local_mock_mode_b_http202_async_delayed_receipt_not_pg_durable"
		}
		return "local_mock_mode_b_http202_unconfirmed_not_pg_durable"
	case ReceiverModeHTTP404:
		return "local_mock_mode_c_http404_missing_status_endpoint_not_pg_durable"
	case ReceiverModeOfflineReconnect:
		return "local_mock_mode_d_offline_reconnect_not_pg_durable"
	case ReceiverModeHTTP5xx:
		return "local_mock_mode_e_http5xx_not_pg_durable"
	default:
		return "local_mock_unknown_not_pg_durable"
	}
}

// ReceiverStats summarizes requests, status deliveries, HTTP codes, and explicit mock disclaimer.
type ReceiverStats struct {
	Mode                       ReceiverMode `json:"mode"`
	ModeLabel                  string       `json:"mode_label"`
	PGDurabilityVerified       bool         `json:"pg_durability_verified"`
	IngestRequests             uint64       `json:"ingest_requests"`
	UniqueEventsIngested       uint64       `json:"unique_events_ingested"`
	ScanStatusPostRequests     uint64       `json:"scan_status_post_requests"`
	ScanStatusReceiptsRequests uint64       `json:"scan_status_receipts_requests"`
	ScanStatusItemsReceived    uint64       `json:"scan_status_items_received"`
	ScanStatusItemsCommitted   uint64       `json:"scan_status_items_committed"`
	ScanStatusAsyncPending     int          `json:"scan_status_async_pending"`
	HTTP200Count               uint64       `json:"http_200_count"`
	HTTP202Count               uint64       `json:"http_202_count"`
	HTTP404Count               uint64       `json:"http_404_count"`
	HTTP5xxCount               uint64       `json:"http_5xx_count"`
	TransportDropCount         uint64       `json:"transport_drop_count"`
}

type asyncStatusEntry struct {
	payloadSHA string
	queuedAt   time.Time
}

// QualificationReceiver wraps an isolated in-process httptest.Server implementing Modes A-E.
type QualificationReceiver struct {
	cfg     ReceiverConfig
	started time.Time
	srv     *httptest.Server

	mu         sync.Mutex
	ingested   map[string]struct{}
	asyncQueue map[string]asyncStatusEntry

	ingestReqs          atomic.Uint64
	statusPostReqs      atomic.Uint64
	statusReceiptReqs   atomic.Uint64
	statusItemsReceived atomic.Uint64
	statusItemsCommit   atomic.Uint64
	http200             atomic.Uint64
	http202             atomic.Uint64
	http404             atomic.Uint64
	http5xx             atomic.Uint64
	transportDrops      atomic.Uint64
}

// NewQualificationReceiver starts an isolated localhost mock HTTP receiver in the requested mode.
func NewQualificationReceiver(cfg ReceiverConfig) *QualificationReceiver {
	if cfg.Mode == "" {
		cfg.Mode = ReceiverModeHTTP404
	}
	qr := &QualificationReceiver{
		cfg:        cfg,
		started:    time.Now(),
		ingested:   make(map[string]struct{}),
		asyncQueue: make(map[string]asyncStatusEntry),
	}
	qr.srv = httptest.NewServer(http.HandlerFunc(qr.handle))
	return qr
}

// URL returns the mock HTTP server base URL.
func (q *QualificationReceiver) URL() string {
	return q.srv.URL
}

// Close shuts down the mock HTTP server.
func (q *QualificationReceiver) Close() {
	if q.srv != nil {
		q.srv.Close()
	}
}

// UniqueIngestedCount returns unique canonical event IDs accepted on POST /v1/ingest.
func (q *QualificationReceiver) UniqueIngestedCount() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return uint64(len(q.ingested))
}

// Stats returns an atomic point-in-time snapshot of receiver counters.
func (q *QualificationReceiver) Stats() ReceiverStats {
	q.mu.Lock()
	uniq := uint64(len(q.ingested))
	asyncPending := len(q.asyncQueue)
	q.mu.Unlock()
	return ReceiverStats{
		Mode:                       q.cfg.Mode,
		ModeLabel:                  q.cfg.ModeLabel(),
		PGDurabilityVerified:       false,
		IngestRequests:             q.ingestReqs.Load(),
		UniqueEventsIngested:       uniq,
		ScanStatusPostRequests:     q.statusPostReqs.Load(),
		ScanStatusReceiptsRequests: q.statusReceiptReqs.Load(),
		ScanStatusItemsReceived:    q.statusItemsReceived.Load(),
		ScanStatusItemsCommitted:   q.statusItemsCommit.Load(),
		ScanStatusAsyncPending:     asyncPending,
		HTTP200Count:               q.http200.Load(),
		HTTP202Count:               q.http202.Load(),
		HTTP404Count:               q.http404.Load(),
		HTTP5xxCount:               q.http5xx.Load(),
		TransportDropCount:         q.transportDrops.Load(),
	}
}

func (q *QualificationReceiver) inOutageWindow(now time.Time) bool {
	if q.cfg.Mode != ReceiverModeOfflineReconnect && q.cfg.Mode != ReceiverModeHTTP5xx {
		return false
	}
	elapsed := now.Sub(q.started)
	if elapsed < q.cfg.OutageAfter {
		return false
	}
	if q.cfg.OutageDuration <= 0 {
		return true
	}
	return elapsed < q.cfg.OutageAfter+q.cfg.OutageDuration
}

func (q *QualificationReceiver) dropTransport(w http.ResponseWriter) {
	q.transportDrops.Add(1)
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil && conn != nil {
			_ = conn.Close()
			return
		}
	}
	http.Error(w, "transport unavailable", http.StatusServiceUnavailable)
}

func (q *QualificationReceiver) handle(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if q.cfg.Mode == ReceiverModeOfflineReconnect && q.inOutageWindow(now) {
		q.dropTransport(w)
		return
	}

	body, _ := io.ReadAll(io.LimitReader(r.Body, 2<<20))

	switch {
	case r.URL.Path == "/v1/ingest" && r.Method == http.MethodPost:
		q.handleIngest(w, body)
	case r.URL.Path == "/v1/scan-statuses" && r.Method == http.MethodPost:
		q.handleScanStatuses(w, r, body, now)
	case r.URL.Path == "/v2/scan-status-ranges" && r.Method == http.MethodPost:
		q.handleV2ScanStatusRanges(w, body)
	case r.URL.Path == "/v1/scan-statuses/receipts" && r.Method == http.MethodPost:
		q.handleScanStatusReceipts(w, r, body, now)
	default:
		q.http404.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (q *QualificationReceiver) handleIngest(w http.ResponseWriter, body []byte) {
	var ev events.CanonicalEvent
	if json.Unmarshal(body, &ev) == nil && ev.EventID != "" {
		q.mu.Lock()
		q.ingested[ev.EventID] = struct{}{}
		q.mu.Unlock()
	}
	q.ingestReqs.Add(1)
	q.http202.Add(1)
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("Accepted\n"))
}

func (q *QualificationReceiver) handleScanStatuses(w http.ResponseWriter, r *http.Request, body []byte, now time.Time) {
	q.statusPostReqs.Add(1)

	switch q.cfg.Mode {
	case ReceiverModeHTTP404:
		q.http404.Add(1)
		w.WriteHeader(http.StatusNotFound)
		return
	case ReceiverModeHTTP5xx:
		if q.inOutageWindow(now) {
			q.http5xx.Add(1)
			http.Error(w, "simulated transient central failure", http.StatusServiceUnavailable)
			return
		}
	}

	tenantID := r.URL.Query().Get("tenant_id")
	var req events.ScanStatusBatchRequest
	if err := json.Unmarshal(body, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	q.statusItemsReceived.Add(uint64(len(req.Statuses)))

	if q.cfg.Mode == ReceiverModeHTTP202 {
		q.mu.Lock()
		for _, st := range req.Statuses {
			sid := strings.ToLower(strings.TrimSpace(st.StatusID))
			if sid == "" {
				continue
			}
			sha, err := st.PayloadSHA256()
			if err != nil {
				continue
			}
			if _, exists := q.asyncQueue[sid]; !exists {
				q.asyncQueue[sid] = asyncStatusEntry{payloadSHA: sha, queuedAt: now}
			}
		}
		q.mu.Unlock()

		respBytes, _ := json.Marshal(events.ScanStatusBatchResponse{
			DBCommitted:        false,
			TenantID:           tenantID,
			DeviceID:           req.DeviceID,
			CommittedStatusIDs: []string{},
		})
		q.http202.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write(respBytes)
		return
	}

	// Authoritative HTTP 200 mock confirmation (also recovered state for Modes D/E).
	committed := make([]string, 0, len(req.Statuses))
	for _, st := range req.Statuses {
		sid := strings.ToLower(strings.TrimSpace(st.StatusID))
		if sid != "" {
			committed = append(committed, sid)
		}
	}
	q.statusItemsCommit.Add(uint64(len(committed)))
	respBytes, _ := json.Marshal(events.ScanStatusBatchResponse{
		DBCommitted:        true,
		TenantID:           tenantID,
		DeviceID:           req.DeviceID,
		CommittedStatusIDs: committed,
	})
	q.http200.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(respBytes)
}

func (q *QualificationReceiver) handleScanStatusReceipts(w http.ResponseWriter, r *http.Request, body []byte, now time.Time) {
	q.statusReceiptReqs.Add(1)

	switch q.cfg.Mode {
	case ReceiverModeHTTP404:
		q.http404.Add(1)
		w.WriteHeader(http.StatusNotFound)
		return
	case ReceiverModeHTTP5xx:
		if q.inOutageWindow(now) {
			q.http5xx.Add(1)
			http.Error(w, "simulated transient central receipt failure", http.StatusServiceUnavailable)
			return
		}
	}

	tenantID := r.URL.Query().Get("tenant_id")
	var req events.ScanStatusReceiptRequest
	if err := json.Unmarshal(body, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	committed := make([]string, 0, len(req.Statuses))
	q.mu.Lock()
	for _, item := range req.Statuses {
		sid := strings.ToLower(strings.TrimSpace(item.StatusID))
		sha := strings.ToLower(strings.TrimSpace(item.PayloadSHA256))
		if q.cfg.Mode == ReceiverModeHTTP202 {
			ent, ok := q.asyncQueue[sid]
			if ok && ent.payloadSHA == sha && q.cfg.AsyncCommitDelay > 0 && now.Sub(ent.queuedAt) >= q.cfg.AsyncCommitDelay {
				committed = append(committed, sid)
				delete(q.asyncQueue, sid)
			}
		} else {
			// Mode A/D/E recovered state.
			committed = append(committed, sid)
		}
	}
	q.mu.Unlock()

	if len(committed) > 0 {
		q.statusItemsCommit.Add(uint64(len(committed)))
	}
	respBytes, _ := json.Marshal(events.ScanStatusBatchResponse{
		DBCommitted:        true,
		TenantID:           tenantID,
		DeviceID:           req.DeviceID,
		CommittedStatusIDs: committed,
	})
	q.http200.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(respBytes)
}

func (q *QualificationReceiver) handleV2ScanStatusRanges(w http.ResponseWriter, body []byte) {
	if q.cfg.Mode == "mode_c_http404" {
		q.http404.Add(1)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	var req struct {
		RangeID            string `json:"range_id"`
		TenantID           string `json:"tenant_id"`
		DeviceID           string `json:"device_id"`
		StreamGenerationID string `json:"stream_generation_id"`
		StartSeq           uint64 `json:"start_seq"`
		EndSeq             uint64 `json:"end_seq"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	q.http200.Add(1)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"accepted_ranges": [][2]uint64{{req.StartSeq, req.EndSeq}},
		"pending_ranges":  [][2]uint64{},
	})
}
