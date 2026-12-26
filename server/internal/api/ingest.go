package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

// Keep individual events bounded before parsing or forwarding to the queue.
const maxIngestBodyBytes int64 = 1 << 20

type Publisher interface {
	Publish(ctx context.Context, ev *events.CanonicalEvent) error
}

type InboxAdmitter interface {
	AdmitInboxEvent(ctx context.Context, ev *events.CanonicalEvent) (db.AdmitOutcome, string, error)
}

type IngestHandler struct {
	producer Publisher
	admitter InboxAdmitter
}

func NewIngestHandler(producer Publisher) *IngestHandler {
	return &IngestHandler{
		producer: producer,
	}
}

func NewDurableIngestHandler(admitter InboxAdmitter, producer Publisher) *IngestHandler {
	return &IngestHandler{
		producer: producer,
		admitter: admitter,
	}
}

func (h *IngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	tenantID, errCode, errMsg := resolveAuthorizedTenantID(r)
	if errCode != 0 {
		http.Error(w, errMsg, errCode)
		return
	}
	if tenantID == "" {
		http.Error(w, "Bad Request: Missing tenant_id", http.StatusBadRequest)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	var ev events.CanonicalEvent
	if err := decoder.Decode(&ev); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Invalid JSON payload", http.StatusBadRequest)
		}
		return
	}
	// A single API request may contain exactly one JSON object, never trailing
	// JSON objects or arbitrary extra data.
	var trailing interface{}
	if err := decoder.Decode(&trailing); err != io.EOF {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request: Expected a single JSON event", http.StatusBadRequest)
		}
		return
	}

	if ev.TenantID != tenantID {
		http.Error(w, "Bad Request: tenant_id mismatch", http.StatusBadRequest)
		return
	}

	// Normalize
	ev.ReceivedAt = time.Now().UTC()

	if err := ev.Validate(); err != nil {
		http.Error(w, "Bad Request: Validation failed - "+err.Error(), http.StatusBadRequest)
		return
	}

	if eventContainsNullChar(&ev) {
		http.Error(w, "Bad Request: Null character (U+0000) not allowed", http.StatusBadRequest)
		return
	}

	if h.admitter != nil {
		outcome, hash, err := h.admitter.AdmitInboxEvent(r.Context(), &ev)
		if err != nil {
			http.Error(w, "Service Unavailable: Durable inbox admission failed", http.StatusServiceUnavailable)
			return
		}
		if outcome == db.AdmitDuplicate {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status":       "duplicate_accepted",
				"event_id":     ev.EventID,
				"tenant_id":    ev.TenantID,
				"payload_hash": hash,
			})
			return
		}
		if outcome == db.AdmitConflict {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status":    "conflict",
				"event_id":  ev.EventID,
				"tenant_id": ev.TenantID,
			})
			return
		}
		// Durable PostgreSQL commit succeeded; Valkey notification is best-effort acceleration.
		if h.producer != nil {
			if err := h.producer.Publish(r.Context(), &ev); err != nil {
				log.Printf("WARN: Valkey notification failed after durable inbox commit for event %s: %v", ev.EventID, err)
			}
		}
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte("Accepted\n"))
		return
	}

	// Queue to Valkey (legacy path when durable inbox is not wired)
	if err := h.producer.Publish(r.Context(), &ev); err != nil {
		http.Error(w, "Internal Server Error: Failed to queue event", http.StatusInternalServerError)
		return
	}

	// Successfully queued, ONLY THEN return 202 Accepted
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte("Accepted\n"))
}

func eventContainsNullChar(ev *events.CanonicalEvent) bool {
	fields := []string{
		ev.EventID,
		ev.TenantID,
		ev.SiteID,
		ev.DeviceID,
		ev.AssetID,
		ev.SensorID,
		ev.Source,
		ev.Category,
		ev.Action,
		ev.Severity,
		ev.Protocol,
		ev.Src,
		ev.Dst,
		ev.RuleID,
		ev.RuleVersion,
		ev.StreamGenerationID,
	}
	for _, f := range fields {
		if strings.ContainsRune(f, '\x00') {
			return true
		}
	}
	for _, slice := range [][]string{ev.AttckEnterprise, ev.AttckICS, ev.QualityFlags} {
		for _, item := range slice {
			if strings.ContainsRune(item, '\x00') {
				return true
			}
		}
	}
	return valueContainsNullChar(ev.Metadata)
}

func valueContainsNullChar(v interface{}) bool {
	switch val := v.(type) {
	case string:
		return strings.ContainsRune(val, '\x00')
	case map[string]interface{}:
		for k, item := range val {
			if strings.ContainsRune(k, '\x00') || valueContainsNullChar(item) {
				return true
			}
		}
	case []interface{}:
		for _, item := range val {
			if valueContainsNullChar(item) {
				return true
			}
		}
	}
	return false
}
