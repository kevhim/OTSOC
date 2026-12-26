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

func TestRunWorkers_Orchestration_ValkeyIndependent_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL runWorkers orchestration test")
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
		TenantID:           "tenant-orch-worker",
		SiteID:             "site-1",
		DeviceID:           uuid.New().String(),
		StreamGenerationID: uuid.New().String(),
		SeqNo:              1,
		OccurredAt:         time.Now().UTC().Truncate(time.Millisecond),
		Source:             "process",
		Category:           "process",
		Action:             "process_start",
		Severity:           "INFO",
		Metadata:           map[string]interface{}{"command_line": `["/bin/echo","orch"]`},
	}

	if outcome, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil || outcome != db.AdmitAccepted {
		t.Fatalf("AdmitInboxEvent failed: outcome=%v err=%v", outcome, err)
	}

	orchCtx, stopOrch := context.WithCancel(ctx)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runWorkers(orchCtx, stopOrch, pool, "worker-orch-1", nil)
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
	stopOrch()
	if err := <-doneCh; err != nil {
		t.Fatalf("runWorkers returned unexpected error: %v", err)
	}
	if state != "completed" {
		t.Fatalf("expected runWorkers to complete event, got state=%q", state)
	}

	_, _ = pool.Exec(ctx, `DELETE FROM events WHERE event_id = $1`, ev.EventID)
	_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev.EventID)
}
