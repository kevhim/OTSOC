package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/server/internal/db"
)

type ctxKey string

const readinessTestTraceKey ctxKey = "trace-id"

type mockRetentionReadinessRepo struct {
	mu               sync.Mutex
	calls            int
	writeCalls       int
	requestedTenants []string
	lastTraceVal     string
	sawDeadline      bool
	lastDeadline     time.Time
	reportFn         func(tenantID string) (*db.CentralRetentionReadinessReport, error)
	reportCtxFn      func(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error)
}

func (m *mockRetentionReadinessRepo) InspectRetentionReadiness(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error) {
	m.mu.Lock()
	m.calls++
	m.requestedTenants = append(m.requestedTenants, tenantID)
	if v, ok := ctx.Value(readinessTestTraceKey).(string); ok {
		m.lastTraceVal = v
	}
	if dl, ok := ctx.Deadline(); ok {
		m.sawDeadline = true
		m.lastDeadline = dl
	}
	fn := m.reportFn
	ctxFn := m.reportCtxFn
	m.mu.Unlock()

	if ctxFn != nil {
		return ctxFn(ctx, tenantID)
	}
	if fn != nil {
		return fn(tenantID)
	}
	oldest := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	newest := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	return &db.CentralRetentionReadinessReport{
		TenantScope:               tenantID,
		RetentionPolicyConfigured: false,
		ArchivalActive:            false,
		ConflictTTLActive:         false,
		DryRunOnly:                true,
		LiveMutationsActive:       false,
		PendingGatedDecisions: []string{
			"central_postgresql_evidence_archival",
			"scan_status_conflicts_ttl",
		},
		ScanStatuses: db.CentralScanStatusStats{
			TotalRows:                42,
			EstimatedPayloadBytes:    16384,
			CompleteNoFindingsRows:   30,
			CompleteWithFindingsRows: 8,
			PartialRows:              3,
			FailedRows:               1,
			DistinctTenants:          1,
			DistinctDevices:          2,
			DistinctStreams:          2,
			OldestCommittedAt:        &oldest,
			NewestCommittedAt:        &newest,
			Metadata: db.CentralTableMetadata{
				TableName:              "detection_scan_statuses",
				Exists:                 true,
				Partitioned:            false,
				AvailableColumns:       []string{"committed_at"},
				MissingArchivalColumns: []string{"archived_at", "retention_expires_at"},
			},
		},
		ScanStatusConflicts: db.CentralConflictTableStats{
			TotalRows: 1,
			ByReason:  map[string]int64{"STATUS_ID_PAYLOAD_CONFLICT": 1},
			Metadata: db.CentralTableMetadata{
				TableName: "scan_status_conflicts",
				Exists:    true,
			},
		},
		StreamGenerationConflicts: db.CentralConflictTableStats{
			TotalRows: 0,
			ByReason:  map[string]int64{},
			Metadata: db.CentralTableMetadata{
				TableName: "stream_generation_conflicts",
				Exists:    true,
			},
		},
		QuarantinedConflictEvents: db.CentralQuarantineTableStats{
			TotalRows:     0,
			ByState:       map[string]int64{},
			AES256GCMRows: 0,
			Metadata: db.CentralTableMetadata{
				TableName: "quarantined_conflict_events",
				Exists:    true,
			},
		},
	}, nil
}

// Compile-time guarantee that *db.Repository satisfies strictly read-only RetentionReadinessReader.
var _ RetentionReadinessReader = (*db.Repository)(nil)

func TestRetentionReadinessHandler_SuccessAndExactTenantScoping(t *testing.T) {
	repo := &mockRetentionReadinessRepo{}
	h := NewRetentionReadinessHandler(repo)

	mux := http.NewServeMux()
	mux.Handle("/v1/retention/readiness", h)

	ctx := context.WithValue(context.Background(), readinessTestTraceKey, "req-trace-42")
	req := httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-alpha-1", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control no-store, got %q", cc)
	}

	repo.mu.Lock()
	calls := repo.calls
	writeCalls := repo.writeCalls
	tenants := append([]string(nil), repo.requestedTenants...)
	traceVal := repo.lastTraceVal
	repo.mu.Unlock()

	if calls != 1 || writeCalls != 0 {
		t.Fatalf("expected exactly 1 read call and 0 write calls, got calls=%d writes=%d", calls, writeCalls)
	}
	if len(tenants) != 1 || tenants[0] != "tenant-alpha-1" {
		t.Fatalf("expected exact tenant_id 'tenant-alpha-1' forwarded to repository, got %v", tenants)
	}
	if traceVal != "req-trace-42" {
		t.Fatalf("expected incoming request context propagated to repository, got %q", traceVal)
	}

	var decoded db.CentralRetentionReadinessReport
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("expected valid JSON readiness payload, got err=%v body=%s", err, rec.Body.String())
	}
	if decoded.TenantScope != "tenant-alpha-1" {
		t.Fatalf("expected tenant_scope 'tenant-alpha-1', got %q", decoded.TenantScope)
	}
	if !decoded.DryRunOnly || decoded.LiveMutationsActive || decoded.RetentionPolicyConfigured || decoded.ArchivalActive || decoded.ConflictTTLActive {
		t.Fatalf("expected Stage 1 read-only / non-mutating policy flags, got %+v", decoded)
	}
	if decoded.ScanStatuses.TotalRows != 42 || decoded.ScanStatusConflicts.TotalRows != 1 {
		t.Fatalf("unexpected decoded stats: %+v", decoded)
	}

	// Verify 128-character valid boundary tenant ID succeeds cleanly.
	maxTenant := strings.Repeat("a", 128)
	reqMax := httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id="+maxTenant, nil)
	recMax := httptest.NewRecorder()
	mux.ServeHTTP(recMax, reqMax)
	if recMax.Code != http.StatusOK {
		t.Fatalf("expected 128-char tenant_id to succeed, got %d", recMax.Code)
	}
}

func TestRetentionReadinessHandler_TenantValidationRejectsGlobalFallback(t *testing.T) {
	tooLongTenant := strings.Repeat("a", 129)
	cases := []struct {
		name string
		url  string
	}{
		{name: "missing_tenant_id", url: "/v1/retention/readiness"},
		{name: "empty_tenant_id", url: "/v1/retention/readiness?tenant_id="},
		{name: "whitespace_tenant_id", url: "/v1/retention/readiness?tenant_id=%20"},
		{name: "padded_tenant_id", url: "/v1/retention/readiness?tenant_id=%20tenant-1"},
		{name: "underscore_invalid", url: "/v1/retention/readiness?tenant_id=tenant_1"},
		{name: "wildcard_invalid", url: "/v1/retention/readiness?tenant_id=*"},
		{name: "slash_invalid", url: "/v1/retention/readiness?tenant_id=tenant/1"},
		{name: "backslash_invalid", url: "/v1/retention/readiness?tenant_id=tenant%5C1"},
		{name: "malformed_percent_escape", url: "/v1/retention/readiness?tenant_id=%ZZ"},
		{name: "incomplete_percent_escape", url: "/v1/retention/readiness?tenant_id=abc%2"},
		{name: "semicolon_query_syntax", url: "/v1/retention/readiness?tenant_id=tenant-1;foo=bar"},
		{name: "semicolon_before_tenant", url: "/v1/retention/readiness?foo=bar;tenant_id=tenant-1"},
		{name: "duplicate_tenant_params", url: "/v1/retention/readiness?tenant_id=tenant-1&tenant_id=tenant-2"},
		{name: "exceeds_128_chars", url: "/v1/retention/readiness?tenant_id=" + tooLongTenant},
		{name: "excessive_raw_query", url: "/v1/retention/readiness?tenant_id=tenant-1&extra=" + strings.Repeat("x", maxRetentionReadinessRawQueryBytes)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &mockRetentionReadinessRepo{}
			h := NewRetentionReadinessHandler(repo)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.url, nil))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 Bad Request for %s, got %d (%s)", tc.name, rec.Code, rec.Body.String())
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
				t.Fatalf("expected Cache-Control no-store on 400, got %q", cc)
			}
			repo.mu.Lock()
			calls := repo.calls
			repo.mu.Unlock()
			if calls != 0 {
				t.Fatalf("repository must NOT be called for invalid request %s (calls=%d)", tc.name, calls)
			}
		})
	}
}

func TestRetentionReadinessHandler_UnsupportedMethods(t *testing.T) {
	methods := []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead}
	for _, m := range methods {
		t.Run(m, func(t *testing.T) {
			repo := &mockRetentionReadinessRepo{}
			h := NewRetentionReadinessHandler(repo)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(m, "/v1/retention/readiness?tenant_id=tenant-1", nil))

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("expected 405 Method Not Allowed for %s, got %d", m, rec.Code)
			}
			if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
				t.Fatalf("expected Allow: GET header for %s, got %q", m, allow)
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
				t.Fatalf("expected Cache-Control no-store on 405, got %q", cc)
			}
			repo.mu.Lock()
			calls := repo.calls
			repo.mu.Unlock()
			if calls != 0 {
				t.Fatalf("repository must NOT be called for unsupported method %s", m)
			}
		})
	}
}

func TestRetentionReadinessHandler_RepositoryErrorsAndScopeMismatchDoNotLeakDetails(t *testing.T) {
	secretSQLErr := errors.New(`pq: SELECT * FROM detection_scan_statuses WHERE dsn="postgres://root:supersecret@localhost:5433/redcyberfox" failed at stack frame main.go:42`)
	repoErr := &mockRetentionReadinessRepo{
		reportFn: func(tenantID string) (*db.CentralRetentionReadinessReport, error) {
			return nil, secretSQLErr
		},
	}

	hErr := NewRetentionReadinessHandler(repoErr)
	recErr := httptest.NewRecorder()
	hErr.ServeHTTP(recErr, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))

	if recErr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d", recErr.Code)
	}
	if cc := recErr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control no-store on 503, got %q", cc)
	}
	body := recErr.Body.String()
	for _, forbidden := range []string{"SELECT", "postgres://", "supersecret", "detection_scan_statuses", "5433", "stack frame", "main.go"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("503 response leaked sensitive internal error detail %q in body %q", forbidden, body)
		}
	}

	// Nil repository also fails closed cleanly without leaking details.
	hNil := NewRetentionReadinessHandler(nil)
	recNil := httptest.NewRecorder()
	hNil.ServeHTTP(recNil, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
	if recNil.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for nil repository, got %d", recNil.Code)
	}

	// Global or cross-tenant report returned by buggy backend must fail closed with 503.
	for _, badScope := range []string{"", "tenant-other"} {
		repoMismatch := &mockRetentionReadinessRepo{
			reportFn: func(tenantID string) (*db.CentralRetentionReadinessReport, error) {
				return &db.CentralRetentionReadinessReport{
					TenantScope: badScope,
					DryRunOnly:  true,
				}, nil
			},
		}
		hMis := NewRetentionReadinessHandler(repoMismatch)
		recMis := httptest.NewRecorder()
		hMis.ServeHTTP(recMis, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
		if recMis.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 on mismatched/global TenantScope %q, got %d", badScope, recMis.Code)
		}
	}

	// Repository returning (nil, nil) must fail closed with 503 without panicking or fabricating 200.
	repoNilReport := &mockRetentionReadinessRepo{
		reportFn: func(tenantID string) (*db.CentralRetentionReadinessReport, error) {
			return nil, nil
		},
	}
	hNilReport := NewRetentionReadinessHandler(repoNilReport)
	recNilReport := httptest.NewRecorder()
	hNilReport.ServeHTTP(recNilReport, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
	if recNilReport.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on (nil, nil) repository response, got %d", recNilReport.Code)
	}
	if cc := recNilReport.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control no-store on (nil, nil) 503, got %q", cc)
	}

	// Typed-nil repositories must fail closed with 503 cleanly without panicking.
	var typedNilDBRepo *db.Repository
	hTypedNilDB := NewRetentionReadinessHandler(typedNilDBRepo)
	recTypedNilDB := httptest.NewRecorder()
	hTypedNilDB.ServeHTTP(recTypedNilDB, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
	if recTypedNilDB.Code != http.StatusServiceUnavailable || recTypedNilDB.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected 503 + no-store for typed-nil *db.Repository, got code=%d cc=%q",
			recTypedNilDB.Code, recTypedNilDB.Header().Get("Cache-Control"))
	}

	var typedNilMock *mockRetentionReadinessRepo
	hTypedNilMock := NewRetentionReadinessHandler(typedNilMock)
	recTypedNilMock := httptest.NewRecorder()
	hTypedNilMock.ServeHTTP(recTypedNilMock, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
	if recTypedNilMock.Code != http.StatusServiceUnavailable || recTypedNilMock.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected 503 + no-store for typed-nil mock repo, got code=%d cc=%q",
			recTypedNilMock.Code, recTypedNilMock.Header().Get("Cache-Control"))
	}
}

func TestRetentionReadinessHandler_OversizedResponseFailsClosedWithoutPartialOutput(t *testing.T) {
	hugeReasons := make(map[string]int64, 100)
	pad := strings.Repeat("Z", 12*1024)
	for i := 0; i < 100; i++ {
		hugeReasons[pad+strings.Repeat("A", i+1)] = int64(i + 1)
	}

	repo := &mockRetentionReadinessRepo{
		reportFn: func(tenantID string) (*db.CentralRetentionReadinessReport, error) {
			return &db.CentralRetentionReadinessReport{
				TenantScope: tenantID,
				DryRunOnly:  true,
				ScanStatusConflicts: db.CentralConflictTableStats{
					ByReason: hugeReasons,
				},
			}, nil
		},
	}

	h := NewRetentionReadinessHandler(repo)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=Tenant-Alpha-9", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable for >1 MiB response, got %d", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control no-store on oversize 503, got %q", cc)
	}
	if ct := rec.Header().Get("Content-Type"); ct == "application/json" {
		t.Fatalf("expected non-JSON error response without partial JSON header, got %q", ct)
	}
	body := rec.Body.String()
	if strings.Contains(body, "ZZZZ") || strings.Contains(body, "scan_status_conflicts") {
		t.Fatalf("oversized payload leaked into HTTP body (%d bytes)", len(body))
	}
}

func TestRetentionReadinessHandler_BoundedTimeoutAndCancellation(t *testing.T) {
	// 1. Default handler provides a bounded deadline strictly <= defaultRetentionReadinessTimeout.
	defaultRepo := &mockRetentionReadinessRepo{}
	hDefault := NewRetentionReadinessHandler(defaultRepo)
	before := time.Now()
	recDefault := httptest.NewRecorder()
	hDefault.ServeHTTP(recDefault, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=Tenant-Case-1", nil))
	if recDefault.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", recDefault.Code)
	}
	defaultRepo.mu.Lock()
	sawDL := defaultRepo.sawDeadline
	dl := defaultRepo.lastDeadline
	tenants := append([]string(nil), defaultRepo.requestedTenants...)
	defaultRepo.mu.Unlock()
	if !sawDL {
		t.Fatal("expected handler to attach a context deadline to repository call")
	}
	if dl.After(before.Add(defaultRetentionReadinessTimeout + 2*time.Second)) {
		t.Fatalf("repository deadline %v exceeded configured endpoint timeout bound %v", dl.Sub(before), defaultRetentionReadinessTimeout)
	}
	if len(tenants) != 1 || tenants[0] != "Tenant-Case-1" {
		t.Fatalf("expected exact case-preserved tenant 'Tenant-Case-1', got %v", tenants)
	}

	// 2. Query exceeding handler timeout produces generic 503 + Cache-Control: no-store without leaks.
	slowRepo := &mockRetentionReadinessRepo{
		reportCtxFn: func(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error) {
			<-ctx.Done()
			return nil, errors.New("pq: cancelling statement due to user request on postgres://secret@db:5433/app: " + ctx.Err().Error())
		},
	}
	hShort := &RetentionReadinessHandler{
		repo:         slowRepo,
		queryTimeout: 25 * time.Millisecond,
	}
	recTimeout := httptest.NewRecorder()
	hShort.ServeHTTP(recTimeout, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil))
	if recTimeout.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on query timeout, got %d", recTimeout.Code)
	}
	if cc := recTimeout.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control no-store on timeout 503, got %q", cc)
	}
	if strings.Contains(recTimeout.Body.String(), "postgres://") || strings.Contains(recTimeout.Body.String(), "pq:") {
		t.Fatalf("timeout response leaked internal SQL details: %s", recTimeout.Body.String())
	}

	// 3. Incoming shorter request deadline remains effective over longer handler default.
	var capturedRemaining time.Duration
	shortParentRepo := &mockRetentionReadinessRepo{
		reportCtxFn: func(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error) {
			if d, ok := ctx.Deadline(); ok {
				capturedRemaining = time.Until(d)
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	parentCtx, parentCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer parentCancel()
	recParentDL := httptest.NewRecorder()
	NewRetentionReadinessHandler(shortParentRepo).ServeHTTP(recParentDL, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil).WithContext(parentCtx))
	if recParentDL.Code != http.StatusServiceUnavailable || recParentDL.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected 503 + no-store for expired shorter incoming deadline, got code=%d cc=%q",
			recParentDL.Code, recParentDL.Header().Get("Cache-Control"))
	}
	if capturedRemaining <= 0 || capturedRemaining > 200*time.Millisecond {
		t.Fatalf("expected effective deadline constrained by incoming 30ms context, got remaining=%v", capturedRemaining)
	}

	// 4. Fake repository observes client request cancellation cleanly.
	started := make(chan struct{})
	canceledObserved := make(chan error, 1)
	cancelRepo := &mockRetentionReadinessRepo{
		reportCtxFn: func(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error) {
			close(started)
			<-ctx.Done()
			canceledObserved <- ctx.Err()
			return nil, ctx.Err()
		},
	}
	hCancel := NewRetentionReadinessHandler(cancelRepo)
	reqCtx, reqCancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	recCancel := httptest.NewRecorder()
	go func() {
		defer close(doneCh)
		hCancel.ServeHTTP(recCancel, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-1", nil).WithContext(reqCtx))
	}()
	<-started
	reqCancel()
	select {
	case obsErr := <-canceledObserved:
		if !errors.Is(obsErr, context.Canceled) {
			t.Fatalf("expected context.Canceled inside repository, got %v", obsErr)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for repository to observe request cancellation")
	}
	<-doneCh
	if recCancel.Body.Len() != 0 {
		t.Fatalf("expected no body written after client request cancellation, got %q", recCancel.Body.String())
	}

	// 5. Invalid tenant input never invokes repository even with tight deadline.
	tightCtx, tightCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer tightCancel()
	invRepo := &mockRetentionReadinessRepo{}
	recInv := httptest.NewRecorder()
	NewRetentionReadinessHandler(invRepo).ServeHTTP(recInv, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=bad_tenant", nil).WithContext(tightCtx))
	if recInv.Code != http.StatusBadRequest || invRepo.calls != 0 {
		t.Fatalf("expected 400 and zero repository calls on invalid tenant, got code=%d calls=%d", recInv.Code, invRepo.calls)
	}
}
