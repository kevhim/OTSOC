package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/db"
)

type stubAPIRetentionReadinessReader struct {
	calls      int
	lastTenant string
}

func (s *stubAPIRetentionReadinessReader) InspectRetentionReadiness(ctx context.Context, tenantID string) (*db.CentralRetentionReadinessReport, error) {
	s.calls++
	s.lastTenant = tenantID
	return &db.CentralRetentionReadinessReport{
		TenantScope: tenantID,
		DryRunOnly:  true,
	}, nil
}

func TestNewServerMux_RegistersRetentionReadinessRouteOnlyReadOnly(t *testing.T) {
	stub := &stubAPIRetentionReadinessReader{}
	mux := newServerMux(nil, nil, nil, api.NewRetentionReadinessHandler(stub), nil)

	// Unsupported method must return 405 without reaching repository.
	recPost := httptest.NewRecorder()
	mux.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, "/v1/retention/readiness?tenant_id=tenant-mux", nil))
	if recPost.Code != http.StatusMethodNotAllowed || recPost.Header().Get("Allow") != http.MethodGet || stub.calls != 0 {
		t.Fatalf("expected 405 Allow: GET and 0 repo calls on POST, got code=%d allow=%q calls=%d",
			recPost.Code, recPost.Header().Get("Allow"), stub.calls)
	}

	// Valid GET reaches handler registered on /v1/retention/readiness.
	recGet := httptest.NewRecorder()
	mux.ServeHTTP(recGet, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-mux", nil))
	if recGet.Code != http.StatusOK || recGet.Header().Get("Cache-Control") != "no-store" || stub.calls != 1 || stub.lastTenant != "tenant-mux" {
		t.Fatalf("unexpected GET /v1/retention/readiness mux behavior: code=%d cc=%q calls=%d tenant=%q",
			recGet.Code, recGet.Header().Get("Cache-Control"), stub.calls, stub.lastTenant)
	}

	var rep db.CentralRetentionReadinessReport
	if err := json.Unmarshal(recGet.Body.Bytes(), &rep); err != nil || rep.TenantScope != "tenant-mux" || !rep.DryRunOnly {
		t.Fatalf("unexpected decoded mux readiness body: err=%v rep=%+v", err, rep)
	}

	// /health remains intact and distinct.
	recHealth := httptest.NewRecorder()
	mux.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/health", nil))
	if recHealth.Code != http.StatusOK || recHealth.Body.String() != "OK" {
		t.Fatalf("expected /health 200 OK, got code=%d body=%q", recHealth.Code, recHealth.Body.String())
	}
}

func setupIsolatedAPIPostgresRepo(t *testing.T) (*db.Repository, *pgxpool.Pool) {
	t.Helper()
	pgURL := os.Getenv("DATABASE_URL")
	if pgURL == "" {
		t.Skipf("DATABASE_URL not set; live PostgreSQL HTTP readiness integration test requires disposable CI PostgreSQL")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	adminPool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatalf("connect admin postgres pool: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Fatalf("ping postgres: %v", err)
	}

	schema := fmt.Sprintf("test_api_rr_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %q", schema)); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %q CASCADE", schema))
		adminPool.Close()
	})

	migDir := filepath.Join("..", "..", "migrations")
	entries, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read migrations dir %s: %v", migDir, err)
	}
	var migFiles []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			migFiles = append(migFiles, e.Name())
		}
	}
	sort.Strings(migFiles)

	conn, err := adminPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire migration conn: %v", err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET search_path TO %q", schema)); err != nil {
		conn.Release()
		t.Fatalf("set search_path: %v", err)
	}
	for _, fname := range migFiles {
		sqlBytes, rErr := os.ReadFile(filepath.Join(migDir, fname))
		if rErr != nil {
			conn.Release()
			t.Fatalf("read migration %s: %v", fname, rErr)
		}
		if _, eErr := conn.Exec(ctx, string(sqlBytes)); eErr != nil {
			conn.Release()
			t.Fatalf("apply migration %s: %v", fname, eErr)
		}
	}
	conn.Release()

	cfg, err := pgxpool.ParseConfig(pgURL)
	if err != nil {
		t.Fatalf("parse pg config: %v", err)
	}
	cfg.MaxConns = 8
	cfg.AfterConnect = func(cctx context.Context, c *pgx.Conn) error {
		_, e := c.Exec(cctx, fmt.Sprintf("SET search_path TO %q", schema))
		return e
	}

	testPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create isolated test pool: %v", err)
	}
	t.Cleanup(testPool.Close)

	return db.NewRepository(testPool), testPool
}

func TestNewServerMux_RetentionReadiness_LivePostgresIntegration(t *testing.T) {
	repo, pool := setupIsolatedAPIPostgresRepo(t)
	ctx := context.Background()

	genA := uuid.New().String()
	genB := uuid.New().String()
	evA := uuid.New().String()
	evB := uuid.New().String()

	stA := events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID("tenant-http-alpha", evA),
		TenantID:           "tenant-http-alpha",
		DeviceID:           "dev-http-a",
		StreamGenerationID: genA,
		SourceEventID:      evA,
		SourceSeqNo:        1,
		ScanStatus:         events.ScanStatusCompleteWithFindings,
		TotalRules:         2,
		RulesEvaluated:     2,
		FindingsCount:      1,
		PartialReasons:     []string{},
		Errors:             []string{},
		DurationMS:         4,
	}
	stB := events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID("tenant-http-beta", evB),
		TenantID:           "tenant-http-beta",
		DeviceID:           "dev-http-b",
		StreamGenerationID: genB,
		SourceEventID:      evB,
		SourceSeqNo:        1,
		ScanStatus:         events.ScanStatusCompleteNoFindings,
		TotalRules:         2,
		RulesEvaluated:     2,
		FindingsCount:      0,
		PartialReasons:     []string{},
		Errors:             []string{},
		DurationMS:         3,
	}
	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-http-alpha", "dev-http-a", []events.DurableScanStatus{stA}); err != nil {
		t.Fatalf("seed tenant-http-alpha: %v", err)
	}
	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-http-beta", "dev-http-b", []events.DurableScanStatus{stB}); err != nil {
		t.Fatalf("seed tenant-http-beta: %v", err)
	}

	mux := newServerMux(nil, nil, nil, api.NewRetentionReadinessHandler(repo), nil)

	recAlpha := httptest.NewRecorder()
	mux.ServeHTTP(recAlpha, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-http-alpha", nil))
	if recAlpha.Code != http.StatusOK || recAlpha.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected 200 + no-store for tenant-http-alpha, got %d (%s)", recAlpha.Code, recAlpha.Body.String())
	}
	var alphaRep db.CentralRetentionReadinessReport
	if err := json.Unmarshal(recAlpha.Body.Bytes(), &alphaRep); err != nil {
		t.Fatal(err)
	}
	if alphaRep.TenantScope != "tenant-http-alpha" ||
		alphaRep.ScanStatuses.TotalRows != 1 ||
		alphaRep.ScanStatuses.CompleteWithFindingsRows != 1 ||
		alphaRep.ScanStatuses.Metadata.TotalRelationBytes != 0 ||
		alphaRep.LiveMutationsActive || !alphaRep.DryRunOnly {
		t.Fatalf("unexpected tenant-http-alpha readiness report: %+v", alphaRep)
	}

	// Verify tenant-http-beta sees strictly its own status row.
	recBeta := httptest.NewRecorder()
	mux.ServeHTTP(recBeta, httptest.NewRequest(http.MethodGet, "/v1/retention/readiness?tenant_id=tenant-http-beta", nil))
	if recBeta.Code != http.StatusOK {
		t.Fatalf("expected 200 for tenant-http-beta, got %d", recBeta.Code)
	}
	var betaRep db.CentralRetentionReadinessReport
	if err := json.Unmarshal(recBeta.Body.Bytes(), &betaRep); err != nil {
		t.Fatal(err)
	}
	if betaRep.TenantScope != "tenant-http-beta" ||
		betaRep.ScanStatuses.TotalRows != 1 ||
		betaRep.ScanStatuses.CompleteNoFindingsRows != 1 ||
		betaRep.ScanStatuses.CompleteWithFindingsRows != 0 {
		t.Fatalf("unexpected tenant-http-beta readiness report: %+v", betaRep)
	}

	// Verify read-only execution left PostgreSQL rows untouched.
	var totalRows int64
	if err := pool.QueryRow(ctx, "SELECT COUNT(*)::bigint FROM detection_scan_statuses").Scan(&totalRows); err != nil {
		t.Fatal(err)
	}
	if totalRows != 2 {
		t.Fatalf("expected 2 PostgreSQL scan status rows untouched after HTTP GETs, got %d", totalRows)
	}
}

func TestNewServerMux_RegistersIngestAndScanStatusRoutes(t *testing.T) {
	mux := newServerMux(
		api.NewIngestHandler(nil),
		api.NewScanStatusHandler(nil),
		api.NewScanStatusReceiptHandler(nil),
		api.NewRetentionReadinessHandler(nil),
		nil,
	)

	// Prove /v1/ingest, /v1/scan-statuses, and /v1/scan-statuses/receipts are registered (return 405 on GET, not 404).
	for _, path := range []string{"/v1/ingest", "/v1/scan-statuses", "/v1/scan-statuses/receipts"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected route %s to be registered (405 on GET), got HTTP %d", path, rec.Code)
		}
	}

	// Prove POST /v1/scan-statuses & /v1/scan-statuses/receipts reach handler validation (400 without tenant_id, not 404).
	for _, path := range []string{"/v1/scan-statuses", "/v1/scan-statuses/receipts"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected POST %s to reach handler validation (400), got HTTP %d", path, rec.Code)
		}
	}
}
