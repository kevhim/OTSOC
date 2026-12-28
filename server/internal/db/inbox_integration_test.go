package db

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

func TestDurableInboxAndServerDLQ_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL inbox test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ev := &events.CanonicalEvent{
		EventID:    uuid.New().String(),
		TenantID:   "tenant-inbox-test",
		DeviceID:   "dev-1",
		SeqNo:      1,
		OccurredAt: time.Now().UTC().Truncate(time.Millisecond),
		Source:     "process",
		Category:   "process",
		Action:     "process_start",
		Severity:   "info",
		Metadata:   map[string]interface{}{"command_line": `["/bin/echo","ok"]`},
	}

	// 1. First admission -> Accepted
	outcome, hash1, err := AdmitInboxEvent(ctx, pool, ev)
	if err != nil || outcome != AdmitAccepted {
		t.Fatalf("expected AdmitAccepted, got outcome=%v err=%v", outcome, err)
	}

	// 2. Exact duplicate -> AdmitDuplicate with matching hash
	outcome2, hash2, err := AdmitInboxEvent(ctx, pool, ev)
	if err != nil || outcome2 != AdmitDuplicate || hash2 != hash1 {
		t.Fatalf("expected AdmitDuplicate with matching hash, got outcome=%v err=%v", outcome2, err)
	}

	// 3. Same EventID, different payload -> AdmitConflict
	evModified := *ev
	evModified.Action = "process_exit"
	outcome3, _, err := AdmitInboxEvent(ctx, pool, &evModified)
	if err != nil || outcome3 != AdmitConflict {
		t.Fatalf("expected AdmitConflict for modified payload, got outcome=%v err=%v", outcome3, err)
	}

	// 4. Same EventID, different tenant -> AdmitAccepted (isolated by tenant)
	evOtherTenant := *ev
	evOtherTenant.TenantID = "tenant-inbox-other"
	outcome4, _, err := AdmitInboxEvent(ctx, pool, &evOtherTenant)
	if err != nil || outcome4 != AdmitAccepted {
		t.Fatalf("expected AdmitAccepted for different tenant, got outcome=%v err=%v", outcome4, err)
	}

	// 5. Claim, DeadLetter, and verify
	items, err := ClaimPendingInboxEvents(ctx, pool, "worker-test-1", 5*time.Second, 100)
	if err != nil || len(items) == 0 {
		t.Fatalf("expected claimed items, got len=%d err=%v", len(items), err)
	}
	var target *InboxItem
	for i := range items {
		if items[i].EventID == ev.EventID && items[i].TenantID == ev.TenantID {
			target = &items[i]
			break
		}
	}
	if target == nil {
		t.Fatalf("expected to claim %s", ev.EventID)
	}
	if err := DeadLetterInboxEvent(ctx, pool, *target, "worker-test-1", "permanent_validation", "test poison event"); err != nil {
		t.Fatalf("DeadLetterInboxEvent failed: %v", err)
	}

	// 6. Stale worker fencing test: Worker A claims with 1ms lease, expires, Worker B claims, Worker A rejected
	evLease := *ev
	evLease.EventID = uuid.New().String()
	if _, _, err := AdmitInboxEvent(ctx, pool, &evLease); err != nil {
		t.Fatalf("AdmitInboxEvent lease test failed: %v", err)
	}
	if _, err := ClaimPendingInboxEvents(ctx, pool, "worker-A", 1*time.Millisecond, 10); err != nil {
		t.Fatalf("worker-A claim failed: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	claimedB, err := ClaimPendingInboxEvents(ctx, pool, "worker-B", 5*time.Second, 10)
	if err != nil || len(claimedB) == 0 {
		t.Fatalf("worker-B claim after expiry failed: len=%d err=%v", len(claimedB), err)
	}
	if err := CompleteInboxEvent(ctx, pool, evLease.TenantID, evLease.EventID, "worker-A"); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease for stale worker-A complete, got %v", err)
	}
	if err := CompleteInboxEvent(ctx, pool, evLease.TenantID, evLease.EventID, "worker-B"); err != nil {
		t.Fatalf("expected worker-B complete to succeed, got %v", err)
	}

	// Cleanup test rows
	_, _ = pool.Exec(ctx, `DELETE FROM server_event_dlq WHERE event_id IN ($1, $2)`, ev.EventID, evLease.EventID)
	_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id IN ($1, $2)`, ev.EventID, evLease.EventID)
}
