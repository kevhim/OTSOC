package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

func TestWorkerInboxProcessor_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL worker test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ev := &events.CanonicalEvent{
		SchemaVersion:      "1.0.0",
		EventID:            uuid.New().String(),
		TenantID:           "tenant-worker-test",
		SiteID:             "site-1",
		DeviceID:           uuid.New().String(),
		StreamGenerationID: uuid.New().String(),
		SeqNo:              1,
		OccurredAt:         time.Now().UTC().Truncate(time.Millisecond),
		Source:             "process",
		Category:           "process",
		Action:             "process_start",
		Severity:           "INFO",
		Metadata:           map[string]interface{}{"command_line": `["/bin/echo","ok"]`},
	}

	// 1. Admit directly to inbox (simulating missing Valkey notification)
	if outcome, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil || outcome != db.AdmitAccepted {
		t.Fatalf("AdmitInboxEvent failed: outcome=%v err=%v", outcome, err)
	}

	// 2. Claim via PostgreSQL polling
	items, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-live-1", 5*time.Second, 10)
	if err != nil || len(items) == 0 {
		t.Fatalf("ClaimPendingInboxEvents failed: len=%d err=%v", len(items), err)
	}
	var target *db.InboxItem
	for i := range items {
		if items[i].EventID == ev.EventID {
			target = &items[i]
			break
		}
	}
	if target == nil {
		t.Fatalf("expected to claim %s", ev.EventID)
	}

	// 3. Process atomically -> events + ingestion_inbox.state = 'completed'
	if err := ProcessInboxItem(ctx, pool, *target, "worker-live-1"); err != nil {
		t.Fatalf("ProcessInboxItem failed: %v", err)
	}

	var state, reason string
	if err := pool.QueryRow(ctx, `SELECT state, COALESCE(failure_reason,'') FROM ingestion_inbox WHERE tenant_id=$1 AND event_id=$2`, ev.TenantID, ev.EventID).Scan(&state, &reason); err != nil {
		t.Fatalf("query inbox state failed: %v", err)
	}
	if state != "completed" {
		t.Fatalf("expected inbox state 'completed', got %q (reason: %s)", state, reason)
	}

	// Cleanup
	_, _ = pool.Exec(ctx, `DELETE FROM events WHERE event_id = $1`, ev.EventID)
	_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev.EventID)
}

func TestRunInboxWorker_EndToEnd_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL RunInboxWorker test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ev := &events.CanonicalEvent{
		SchemaVersion:      "1.0.0",
		EventID:            uuid.New().String(),
		TenantID:           "tenant-e2e-worker",
		SiteID:             "site-1",
		DeviceID:           uuid.New().String(),
		StreamGenerationID: uuid.New().String(),
		SeqNo:              1,
		OccurredAt:         time.Now().UTC().Truncate(time.Millisecond),
		Source:             "process",
		Category:           "process",
		Action:             "process_start",
		Severity:           "INFO",
		Metadata:           map[string]interface{}{"command_line": `["/bin/echo","e2e"]`},
	}

	if outcome, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil || outcome != db.AdmitAccepted {
		t.Fatalf("AdmitInboxEvent failed: outcome=%v err=%v", outcome, err)
	}

	workerCtx, stopWorker := context.WithCancel(ctx)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- RunInboxWorker(workerCtx, pool, "worker-e2e-1", 50*time.Millisecond)
	}()

	deadline := time.Now().Add(5 * time.Second)
	var state string
	for time.Now().Before(deadline) {
		_ = pool.QueryRow(ctx, `SELECT state FROM ingestion_inbox WHERE tenant_id=$1 AND event_id=$2`, ev.TenantID, ev.EventID).Scan(&state)
		if state == "completed" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	stopWorker()
	<-doneCh

	if state != "completed" {
		t.Fatalf("expected RunInboxWorker to complete event, got state=%q", state)
	}

	var eventCount int
	var storedMeta string
	if err := pool.QueryRow(ctx, `SELECT COUNT(*), COALESCE(MAX(metadata::text), '') FROM events WHERE tenant_id=$1 AND event_id=$2`, ev.TenantID, ev.EventID).Scan(&eventCount, &storedMeta); err != nil {
		t.Fatalf("query events failed: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("expected exactly 1 persisted event, got %d", eventCount)
	}
	if storedMeta == "" || storedMeta == "{}" {
		t.Fatalf("expected non-empty event metadata, got %q", storedMeta)
	}

	_, _ = pool.Exec(ctx, `DELETE FROM events WHERE event_id = $1`, ev.EventID)
	_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev.EventID)
}

func TestProcessInboxItem_Phase1AlertSeverityMatrix_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ctx := context.Background()
	cases := []struct {
		severity       string
		expectedAlerts int
	}{
		{severity: "INFO", expectedAlerts: 0},
		{severity: "WARNING", expectedAlerts: 0},
		{severity: "CRITICAL", expectedAlerts: 1},
		{severity: "FATAL", expectedAlerts: 1},
	}

	for i, tc := range cases {
		t.Run(tc.severity, func(t *testing.T) {
			tenantID := "tenant-alert-matrix-" + tc.severity
			ev := newTestCanonicalEvent(tenantID, int64(100+i))
			ev.Severity = tc.severity
			if _, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil {
				t.Fatalf("AdmitInboxEvent failed: %v", err)
			}
			defer func() {
				_, _ = pool.Exec(context.Background(), `DELETE FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
				_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
				_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
			}()

			items, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-matrix", 5*time.Second, 20)
			if err != nil {
				t.Fatalf("ClaimPendingInboxEvents failed: %v", err)
			}
			item, ok := findInboxItemByEventID(items, ev.EventID)
			if !ok {
				t.Fatalf("claimed items did not include %s", ev.EventID)
			}

			if err := ProcessInboxItem(ctx, pool, item, "worker-matrix"); err != nil {
				t.Fatalf("ProcessInboxItem failed: %v", err)
			}

			var evCount int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&evCount); err != nil || evCount != 1 {
				t.Fatalf("expected 1 persisted event, got %d (err=%v)", evCount, err)
			}

			var inboxState string
			if err := pool.QueryRow(ctx, `SELECT state FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&inboxState); err != nil || inboxState != "completed" {
				t.Fatalf("expected inbox state completed, got %q (err=%v)", inboxState, err)
			}

			var alertCount int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&alertCount); err != nil || alertCount != tc.expectedAlerts {
				t.Fatalf("expected %d alerts for severity %s, got %d (err=%v)", tc.expectedAlerts, tc.severity, alertCount, err)
			}

			if tc.expectedAlerts == 1 {
				var sev, desc string
				if err := pool.QueryRow(ctx, `SELECT severity, description FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&sev, &desc); err != nil {
					t.Fatalf("query alert failed: %v", err)
				}
				expectedDesc := "Phase-1 Alert triggered by " + tc.severity + " event from " + ev.Source
				if sev != tc.severity || desc != expectedDesc {
					t.Fatalf("unexpected alert (%q, %q), want (%q, %q)", sev, desc, tc.severity, expectedDesc)
				}
			}
		})
	}
}

func TestProcessInboxItem_StaleLeaseRollsBackEventAndAlert_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ctx := context.Background()
	ev := newTestCanonicalEvent("tenant-alert-atomic", 200)
	ev.Severity = "CRITICAL"
	if _, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil {
		t.Fatalf("AdmitInboxEvent failed: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
	}()

	items, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-stale", 5*time.Second, 20)
	if err != nil {
		t.Fatalf("ClaimPendingInboxEvents failed: %v", err)
	}
	item, ok := findInboxItemByEventID(items, ev.EventID)
	if !ok {
		t.Fatalf("claimed items did not include %s", ev.EventID)
	}

	// Simulate lease takeover by another worker before ProcessInboxItem runs.
	if _, err := pool.Exec(ctx, `UPDATE ingestion_inbox SET lease_owner = 'worker-other' WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID); err != nil {
		t.Fatalf("simulate lease takeover failed: %v", err)
	}

	err = ProcessInboxItem(ctx, pool, item, "worker-stale")
	if !errors.Is(err, db.ErrStaleLease) {
		t.Fatalf("expected db.ErrStaleLease, got %v", err)
	}

	var evCount, alertCount int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&evCount)
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&alertCount)
	if evCount != 0 || alertCount != 0 {
		t.Fatalf("expected event and alert rollback on ErrStaleLease, got events=%d alerts=%d", evCount, alertCount)
	}
}

func TestProcessInboxItem_AlertIdempotency_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ctx := context.Background()
	ev := newTestCanonicalEvent("tenant-alert-idemp", 300)
	ev.Severity = "FATAL"
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID)
	}()

	if _, err := pool.Exec(ctx, `
		INSERT INTO events (schema_version, event_id, tenant_id, site_id, seq_no, identity_status, occurred_at, source, category, action, severity, metadata)
		VALUES ($1, $2, $3, $4, $5, 'LEGACY_UNATTRIBUTED', $6, $7, $8, $9, $10, '{}'::jsonb)
	`, ev.SchemaVersion, ev.EventID, ev.TenantID, ev.SiteID, ev.SeqNo, ev.OccurredAt, ev.Source, ev.Category, ev.Action, ev.Severity); err != nil {
		t.Fatalf("insert parent event failed: %v", err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer tx.Rollback(ctx)

	inserted1, err := db.InsertPhase1AlertTx(ctx, tx, ev)
	if err != nil || !inserted1 {
		t.Fatalf("first InsertPhase1AlertTx: inserted=%v err=%v", inserted1, err)
	}
	inserted2, err := db.InsertPhase1AlertTx(ctx, tx, ev)
	if err != nil || inserted2 {
		t.Fatalf("second InsertPhase1AlertTx: inserted=%v err=%v", inserted2, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	var alertCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&alertCount); err != nil || alertCount != 1 {
		t.Fatalf("expected 1 alert after idempotent replay, got %d (err=%v)", alertCount, err)
	}
}
