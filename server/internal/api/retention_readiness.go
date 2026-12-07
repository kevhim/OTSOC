package api

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"reflect"
	"time"

	"redcyberfox/server/internal/db"
)

const (
	maxRetentionTenantIDLength         = 128
	maxRetentionReadinessRawQueryBytes = 512             // Defensive bound for single-parameter ?tenant_id=...
	maxRetentionReadinessResponseBytes = 1 << 20         // 1 MiB defensive bound
	defaultRetentionReadinessTimeout   = 8 * time.Second // Strictly less than server 15s WriteTimeout
)

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// RetentionReadinessReader exposes strictly the read-only Stage 1 PostgreSQL retention readiness inspection.
type RetentionReadinessReader interface {
	InspectRetentionReadiness(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error)
}

// RetentionReadinessHandler serves GET /v1/retention/readiness?tenant_id=<tenant>.
// It is strictly read-only and never invokes retention, compaction, archival, TTL, or migrations.
//
// Security posture: Trusted-network-only until Phase 9 PKI (per-device/client mTLS).
// tenant_id validation and PostgreSQL filtering provide tenant scoping ONLY, not authentication.
type RetentionReadinessHandler struct {
	repo         RetentionReadinessReader
	queryTimeout time.Duration
}

// NewRetentionReadinessHandler constructs a read-only central retention-readiness HTTP handler.
func NewRetentionReadinessHandler(repo RetentionReadinessReader) *RetentionReadinessHandler {
	return &RetentionReadinessHandler{
		repo:         repo,
		queryTimeout: defaultRetentionReadinessTimeout,
	}
}

func (h *RetentionReadinessHandler) effectiveQueryTimeout() time.Duration {
	if h == nil || h.queryTimeout <= 0 {
		return defaultRetentionReadinessTimeout
	}
	return h.queryTimeout
}

func (h *RetentionReadinessHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if len(r.URL.RawQuery) > maxRetentionReadinessRawQueryBytes {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}
	queryValues, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}
	rawTenants, hasTenant := queryValues["tenant_id"]
	if !hasTenant || len(rawTenants) != 1 {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}
	tenantID := rawTenants[0]
	if tenantID == "" || len(tenantID) > maxRetentionTenantIDLength || !tenantIDPattern.MatchString(tenantID) {
		http.Error(w, "Bad Request: Missing or invalid tenant_id", http.StatusBadRequest)
		return
	}

	if h == nil || isNilValue(h.repo) {
		log.Printf("Retention readiness inspection unavailable: repository not configured (tenant_id=%s)", tenantID)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}

	reqCtx := r.Context()
	if ctxErr := reqCtx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.Canceled) {
			log.Printf("Retention readiness request canceled before inspection (tenant_id=%s): %v", tenantID, ctxErr)
			return
		}
		log.Printf("Retention readiness request context expired before inspection (tenant_id=%s): %v", tenantID, ctxErr)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}

	queryCtx, cancel := context.WithTimeout(reqCtx, h.effectiveQueryTimeout())
	defer cancel()

	report, err := h.repo.InspectRetentionReadiness(queryCtx, tenantID)
	if err != nil {
		if errors.Is(reqCtx.Err(), context.Canceled) {
			log.Printf("Retention readiness request canceled during inspection (tenant_id=%s): %v", tenantID, reqCtx.Err())
			return
		}
		log.Printf("Retention readiness inspection failed (tenant_id=%s): %v", tenantID, err)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}
	if errors.Is(reqCtx.Err(), context.Canceled) {
		log.Printf("Retention readiness request canceled before response write (tenant_id=%s): %v", tenantID, reqCtx.Err())
		return
	}
	if report == nil || report.TenantScope != tenantID {
		log.Printf("Retention readiness scope mismatch (requested_tenant_id=%s, nil_report=%v)", tenantID, report == nil)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}

	payload, err := json.Marshal(report)
	if err != nil {
		log.Printf("Failed to serialize retention readiness response (tenant_id=%s): %v", tenantID, err)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}
	if len(payload) > maxRetentionReadinessResponseBytes {
		log.Printf("Retention readiness response exceeded max bound (%d > %d bytes, tenant_id=%s)",
			len(payload), maxRetentionReadinessResponseBytes, tenantID)
		http.Error(w, "Service Unavailable: Retention readiness unavailable", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}
