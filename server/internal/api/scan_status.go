package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

const maxScanStatusBatchItems = 100

// ScanStatusRepository abstracts post-commit PostgreSQL persistence and receipt lookup.
type ScanStatusRepository interface {
	PersistScanStatusBatch(ctx context.Context, tenantID, deviceID string, statuses []events.DurableScanStatus) (*db.ScanStatusCommitOutcome, error)
	VerifyCommittedScanStatusReceipts(ctx context.Context, tenantID, deviceID string, queries []events.ScanStatusReceiptQuery) (*db.ScanStatusCommitOutcome, error)
}

// ScanStatusPublisher optionally queues validated scan-status batches onto Valkey for async workers.
type ScanStatusPublisher interface {
	PublishScanStatusBatch(ctx context.Context, tenantID string, req events.ScanStatusBatchRequest) error
}

// ScanStatusHandler serves POST /v1/scan-statuses?tenant_id=... cleanly.
// Default synchronous mode returns 200 OK strictly AFTER PostgreSQL tx.Commit().
// Optional async Valkey queue mode returns 202 Accepted with db_committed=false and
// requires the client to confirm durable PostgreSQL commitment via /v1/scan-statuses/receipts.
//
// Security posture: Trusted-network-only until Phase 9 PKI (per-device mTLS via step-ca).
// tenant_id and device_id validation + PostgreSQL filters enforce data scoping only,
// NOT cryptographic client authentication.
type ScanStatusHandler struct {
	repo               ScanStatusRepository
	asyncPublisher     ScanStatusPublisher
	testBeforeResponse func(resp *events.ScanStatusBatchResponse)
}

func NewScanStatusHandler(repo ScanStatusRepository) *ScanStatusHandler {
	return &ScanStatusHandler{repo: repo}
}

func NewAsyncScanStatusHandler(asyncPublisher ScanStatusPublisher) *ScanStatusHandler {
	return &ScanStatusHandler{asyncPublisher: asyncPublisher}
}

func (h *ScanStatusHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	tenantID, errCode, errMsg := resolveAuthorizedTenantID(r)
	if errCode != 0 {
		http.Error(w, errMsg, errCode)
		return
	}
	if tenantID == "" || len(tenantID) > 128 || !tenantIDPattern.MatchString(tenantID) {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	var req events.ScanStatusBatchRequest
	if err := decoder.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Invalid JSON payload", http.StatusBadRequest)
		}
		return
	}
	var trailing interface{}
	if err := decoder.Decode(&trailing); err != io.EOF {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Expected a single JSON object", http.StatusBadRequest)
		}
		return
	}

	req.DeviceID = strings.TrimSpace(req.DeviceID)
	if req.DeviceID == "" || len(req.DeviceID) > 128 {
		http.Error(w, "Bad Request: Missing or invalid device_id", http.StatusBadRequest)
		return
	}
	if len(req.Statuses) == 0 || len(req.Statuses) > maxScanStatusBatchItems {
		http.Error(w, "Bad Request: statuses count must be between 1 and 100", http.StatusBadRequest)
		return
	}

	for i := range req.Statuses {
		if req.Statuses[i].TenantID != tenantID {
			http.Error(w, "Bad Request: status tenant_id mismatch", http.StatusBadRequest)
			return
		}
		if req.Statuses[i].DeviceID != req.DeviceID {
			http.Error(w, "Bad Request: status device_id mismatch", http.StatusBadRequest)
			return
		}
	}

	if h.asyncPublisher != nil {
		queuedIDs := make([]string, 0, len(req.Statuses))
		for i := range req.Statuses {
			if err := req.Statuses[i].Validate(); err != nil {
				http.Error(w, "Bad Request: Invalid scan status item - "+err.Error(), http.StatusBadRequest)
				return
			}
			queuedIDs = append(queuedIDs, req.Statuses[i].StatusID)
		}
		if err := h.asyncPublisher.PublishScanStatusBatch(r.Context(), tenantID, req); err != nil {
			http.Error(w, "Service Unavailable: Failed to queue scan statuses", http.StatusServiceUnavailable)
			return
		}
		resp := events.ScanStatusBatchResponse{
			DBCommitted:        false,
			Queued:             true,
			TenantID:           tenantID,
			DeviceID:           req.DeviceID,
			CommittedStatusIDs: []string{},
			QueuedStatusIDs:    queuedIDs,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	if h.repo == nil {
		http.Error(w, "Service Unavailable: Scan status repository not configured", http.StatusServiceUnavailable)
		return
	}

	outcome, err := h.repo.PersistScanStatusBatch(r.Context(), tenantID, req.DeviceID, req.Statuses)
	if err != nil {
		if errors.Is(err, db.ErrInvalidScanStatus) {
			http.Error(w, "Bad Request: "+err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, "Service Unavailable: Database persistence failed", http.StatusServiceUnavailable)
		return
	}

	resp := events.ScanStatusBatchResponse{
		DBCommitted:        true,
		TenantID:           tenantID,
		DeviceID:           req.DeviceID,
		CommittedStatusIDs: outcome.Committed,
		ConflictedStatuses: outcome.Conflicted,
		RejectedStatuses:   outcome.Rejected,
	}
	if resp.CommittedStatusIDs == nil {
		resp.CommittedStatusIDs = []string{}
	}

	if h.testBeforeResponse != nil {
		h.testBeforeResponse(&resp)
	}

	statusCode := http.StatusOK
	if len(resp.CommittedStatusIDs) == 0 && len(resp.ConflictedStatuses) > 0 && len(resp.RejectedStatuses) == 0 {
		statusCode = http.StatusConflict
	} else if len(resp.CommittedStatusIDs) == 0 && len(resp.RejectedStatuses) > 0 && len(resp.ConflictedStatuses) == 0 {
		statusCode = http.StatusBadRequest
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(resp)
}

// ScanStatusReceiptHandler serves POST /v1/scan-statuses/receipts?tenant_id=...
// returning strictly committed status_ids verified in PostgreSQL for (tenant_id, device_id, payload_sha256).
//
// Security posture: Trusted-network-only until Phase 9 PKI (per-device mTLS). PostgreSQL
// scoping prevents cross-tenant/device data disclosure on queries, NOT spoofing on unauthenticated LANs.
type ScanStatusReceiptHandler struct {
	repo ScanStatusRepository
}

func NewScanStatusReceiptHandler(repo ScanStatusRepository) *ScanStatusReceiptHandler {
	return &ScanStatusReceiptHandler{repo: repo}
}

func (h *ScanStatusReceiptHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	tenantID, errCode, errMsg := resolveAuthorizedTenantID(r)
	if errCode != 0 {
		http.Error(w, errMsg, errCode)
		return
	}
	if tenantID == "" || len(tenantID) > 128 || !tenantIDPattern.MatchString(tenantID) {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	var req events.ScanStatusReceiptRequest
	if err := decoder.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Invalid JSON payload", http.StatusBadRequest)
		}
		return
	}
	var trailing interface{}
	if err := decoder.Decode(&trailing); err != io.EOF {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Expected a single JSON object", http.StatusBadRequest)
		}
		return
	}

	req.DeviceID = strings.TrimSpace(req.DeviceID)
	if req.DeviceID == "" || len(req.DeviceID) > 128 {
		http.Error(w, "Bad Request: Missing or invalid device_id", http.StatusBadRequest)
		return
	}
	if len(req.Statuses) == 0 || len(req.Statuses) > maxScanStatusBatchItems {
		http.Error(w, "Bad Request: receipt query count must be between 1 and 100", http.StatusBadRequest)
		return
	}

	if h.repo == nil {
		http.Error(w, "Service Unavailable: Scan status repository not configured", http.StatusServiceUnavailable)
		return
	}

	outcome, err := h.repo.VerifyCommittedScanStatusReceipts(r.Context(), tenantID, req.DeviceID, req.Statuses)
	if err != nil {
		if errors.Is(err, db.ErrInvalidScanStatus) {
			http.Error(w, "Bad Request: "+err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, "Service Unavailable: Database receipt lookup failed", http.StatusServiceUnavailable)
		return
	}

	resp := events.ScanStatusBatchResponse{
		DBCommitted:        true,
		TenantID:           tenantID,
		DeviceID:           req.DeviceID,
		CommittedStatusIDs: outcome.Committed,
		ConflictedStatuses: outcome.Conflicted,
		RejectedStatuses:   outcome.Rejected,
	}
	if resp.CommittedStatusIDs == nil {
		resp.CommittedStatusIDs = []string{}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}
