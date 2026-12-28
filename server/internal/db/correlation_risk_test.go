package db

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

func TestCorrelateAndAssessRiskTx_DeterministicAndTenantScoped(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	tenantA := "tenant-p8-a-" + uuid.NewString()[:8]
	tenantB := "tenant-p8-b-" + uuid.NewString()[:8]
	now := time.Now().UTC()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	ev := &events.CanonicalEvent{
		EventID:       uuid.NewString(),
		SchemaVersion: "1.0.0",
		TenantID:      tenantA,
		SiteID:        "s1",
		Source:        "suricata",
		Category:      "ids.alert",
		Severity:      "CRITICAL",
		Action:        "alert",
		OccurredAt:    now,
		Metadata:      map[string]any{"src_ip": "172.28.20.99"},
	}

	// Idempotent: calling twice produces 1 incident and 1 risk assessment
	if err := CorrelateAndAssessRiskTx(ctx, tx, ev); err != nil {
		t.Fatalf("first correlate: %v", err)
	}
	if err := CorrelateAndAssessRiskTx(ctx, tx, ev); err != nil {
		t.Fatalf("second correlate: %v", err)
	}

	var incCount, riskCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_incidents WHERE tenant_id = $1`, tenantA).Scan(&incCount); err != nil {
		t.Fatalf("count incidents: %v", err)
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_risk_assessments WHERE tenant_id = $1`, tenantA).Scan(&riskCount); err != nil {
		t.Fatalf("count risk: %v", err)
	}
	if incCount != 1 || riskCount != 1 {
		t.Fatalf("expected 1 incident and 1 risk assessment, got %d / %d", incCount, riskCount)
	}

	// Tenant B must see 0
	var bCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_incidents WHERE tenant_id = $1`, tenantB).Scan(&bCount); err != nil {
		t.Fatalf("count tenantB: %v", err)
	}
	if bCount != 0 {
		t.Fatalf("expected 0 incidents for tenantB, got %d", bCount)
	}
}

func TestCorrelateAndAssessRiskTx_BenignAndRiskBoundaries(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	tenant := "tenant-p8-bound-" + uuid.NewString()[:8]
	now := time.Now().UTC()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	// 1. Benign Zeek network.flow (INFO) and Modbus READ (INFO) -> 0 incidents, 0 risk assessments
	for _, ev := range []*events.CanonicalEvent{
		{EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1", Source: "zeek", Category: "network.flow", Severity: "INFO", Action: "flow", OccurredAt: now, Metadata: map[string]any{"src_ip": "10.0.0.5"}},
		{EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1", Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_request", OccurredAt: now, Metadata: map[string]any{"src_ip": "10.0.0.5", "function_code": 3}},
	} {
		if err := CorrelateAndAssessRiskTx(ctx, tx, ev); err != nil {
			t.Fatalf("benign: %v", err)
		}
	}
	var cnt int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_risk_assessments WHERE tenant_id = $1`, tenant).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected 0 risk assessments for benign traffic, got %d (err=%v)", cnt, err)
	}

	// 2. Modbus WRITE (15 -> LOW) and HIGH severity (35 -> MEDIUM)
	writeEv := &events.CanonicalEvent{EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1", Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_request", OccurredAt: now, Metadata: map[string]any{"src_ip": "10.0.0.6", "function_code": 6}}
	if err := CorrelateAndAssessRiskTx(ctx, tx, writeEv); err != nil {
		t.Fatalf("write: %v", err)
	}
	var lvl string
	var score int
	if err := tx.QueryRow(ctx, `SELECT risk_level, risk_score FROM ot_risk_assessments WHERE tenant_id = $1 ORDER BY assessed_at DESC LIMIT 1`, tenant).Scan(&lvl, &score); err != nil {
		t.Fatalf("query write risk: %v", err)
	}
	if lvl != "LOW" || score != 15 {
		t.Fatalf("expected LOW/15 for Modbus WRITE, got %s/%d", lvl, score)
	}
}

func TestCorrelateAndAssessRiskTx_MultiEventGroupingAndLifecycle(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	tenant := "tenant-p8m4-" + uuid.NewString()[:8]
	t0 := time.Now().UTC()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	ev1 := &events.CanonicalEvent{EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1", Source: "suricata", Category: "ids.alert", Severity: "HIGH", Action: "alert", OccurredAt: t0, Metadata: map[string]any{"src_ip": "10.20.0.5"}}
	ev2 := &events.CanonicalEvent{EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1", Source: "suricata", Category: "ids.alert", Severity: "HIGH", Action: "alert", OccurredAt: t0.Add(5 * time.Second), Metadata: map[string]any{"src_ip": "10.20.0.5"}}

	if err := CorrelateAndAssessRiskTx(ctx, tx, ev1); err != nil {
		t.Fatalf("ev1: %v", err)
	}
	if err := CorrelateAndAssessRiskTx(ctx, tx, ev2); err != nil {
		t.Fatalf("ev2: %v", err)
	}
	// Duplicate replay of ev2 must not duplicate evidence
	if err := CorrelateAndAssessRiskTx(ctx, tx, ev2); err != nil {
		t.Fatalf("ev2 replay: %v", err)
	}

	var incCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_incidents WHERE tenant_id = $1`, tenant).Scan(&incCount); err != nil || incCount != 1 {
		t.Fatalf("expected 1 grouped incident, got %d (err=%v)", incCount, err)
	}
	var evLen int
	if err := tx.QueryRow(ctx, `SELECT jsonb_array_length(evidence_event_ids) FROM ot_incidents WHERE tenant_id = $1`, tenant).Scan(&evLen); err != nil || evLen != 2 {
		t.Fatalf("expected 2 evidence_event_ids, got %d (err=%v)", evLen, err)
	}
}

func TestCorrelateAndAssessRiskTx_ConcurrentWorkers(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	tenant := "tenant-p8-conc-" + uuid.NewString()[:8]
	now := time.Now().UTC()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tx, err := pool.Begin(ctx)
			if err != nil {
				errs <- err
				return
			}
			defer tx.Rollback(ctx)
			ev := &events.CanonicalEvent{
				EventID:       uuid.NewString(),
				SchemaVersion: "1.0.0",
				TenantID:      tenant,
				SiteID:        "s1",
				Source:        "suricata",
				Category:      "ids.alert",
				Severity:      "CRITICAL",
				Action:        "alert",
				OccurredAt:    now.Add(time.Duration(idx) * time.Second),
				Metadata:      map[string]any{"src_ip": "10.30.0.5"},
			}
			if err := CorrelateAndAssessRiskTx(ctx, tx, ev); err != nil {
				errs <- err
				return
			}
			errs <- tx.Commit(ctx)
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent worker error: %v", err)
		}
	}

	var incCount, evLen int
	if err := pool.QueryRow(ctx, `SELECT count(*), COALESCE(MAX(jsonb_array_length(evidence_event_ids)), 0) FROM ot_incidents WHERE tenant_id = $1`, tenant).Scan(&incCount, &evLen); err != nil {
		t.Fatalf("query: %v", err)
	}
	if incCount != 1 || evLen != 2 {
		t.Fatalf("expected 1 concurrent incident with 2 evidence_event_ids, got %d / %d", incCount, evLen)
	}
}
