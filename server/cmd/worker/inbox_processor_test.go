package main

import (
	"context"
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
