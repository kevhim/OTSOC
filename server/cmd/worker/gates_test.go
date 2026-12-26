package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

func newTestCanonicalEvent(tenantID string, seq int64) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		SchemaVersion:      "1.0.0",
		EventID:            uuid.New().String(),
		TenantID:           tenantID,
		SiteID:             "site-1",
		DeviceID:           uuid.New().String(),
		StreamGenerationID: uuid.New().String(),
		SeqNo:              seq,
		OccurredAt:         time.Now().UTC().Truncate(time.Millisecond),
		Source:             "process",
		Category:           "process",
		Action:             "process_start",
		Severity:           "INFO",
		Metadata:           map[string]interface{}{"command_line": `["/bin/echo","gate"]`},
	}
}

func TestGateA_LeaseHeartbeatAndRenewalFailure_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping Gate A")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ev := newTestCanonicalEvent("tenant-gate-a", 1)
	if outcome, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil || outcome != db.AdmitAccepted {
		t.Fatalf("AdmitInboxEvent failed: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1`, ev.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev.EventID)
	}()

	// 1. Worker A claims with 500ms lease, renews promptly for 5s; Worker B cannot steal after original expiry.
	var origExpiry time.Time
	itemsA, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-A", 500*time.Millisecond, 10)
	if err != nil {
		t.Fatalf("worker-A claim failed: %v", err)
	}
	itemA, ok := findInboxItemByEventID(itemsA, ev.EventID)
	if !ok {
		t.Fatalf("worker-A claim did not return target event %s (got %d items)", ev.EventID, len(itemsA))
	}
	if err := pool.QueryRow(ctx, `SELECT lease_expires_at FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&origExpiry); err != nil {
		t.Fatalf("query original lease_expires_at failed: %v", err)
	}
	if err := db.RenewInboxLease(ctx, pool, ev.TenantID, ev.EventID, "worker-A", 5*time.Second); err != nil {
		t.Fatalf("RenewInboxLease failed: %v", err)
	}
	waitPastDBClock(ctx, t, pool, origExpiry)
	itemsB, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-B", 1*time.Second, 10)
	if err != nil {
		t.Fatalf("worker-B claim failed: %v", err)
	}
	if _, stolen := findInboxItemByEventID(itemsB, ev.EventID); stolen {
		t.Fatalf("worker-B stole renewed lease from worker-A")
	}
	if err := ProcessInboxItem(ctx, pool, itemA, "worker-A"); err != nil {
		var state, leaseOwner string
		var leaseExpiresAt, dbNow time.Time
		_ = pool.QueryRow(ctx, `SELECT state, COALESCE(lease_owner, ''), lease_expires_at, clock_timestamp() FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev.TenantID, ev.EventID).Scan(&state, &leaseOwner, &leaseExpiresAt, &dbNow)
		t.Fatalf("worker-A ProcessInboxItem failed: %v (row state=%q lease_owner=%q lease_expires_at=%s db_now=%s)", err, state, leaseOwner, leaseExpiresAt.Format(time.RFC3339Nano), dbNow.Format(time.RFC3339Nano))
	}

	// 2. Renewal failure: Worker A's 100ms lease expires, Worker B claims, Worker A's renew & complete fail with ErrStaleLease.
	ev2 := newTestCanonicalEvent("tenant-gate-a", 2)
	if _, _, err := db.AdmitInboxEvent(ctx, pool, ev2); err != nil {
		t.Fatalf("AdmitInboxEvent ev2 failed: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1`, ev2.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev2.EventID)
	}()
	itemsA2, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-A", 100*time.Millisecond, 10)
	if err != nil {
		t.Fatalf("worker-A claim ev2 failed: %v", err)
	}
	if _, ok := findInboxItemByEventID(itemsA2, ev2.EventID); !ok {
		t.Fatalf("worker-A claim ev2 did not return target event %s (got %d items)", ev2.EventID, len(itemsA2))
	}
	var ev2Expiry time.Time
	if err := pool.QueryRow(ctx, `SELECT lease_expires_at FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev2.TenantID, ev2.EventID).Scan(&ev2Expiry); err != nil {
		t.Fatalf("query ev2 lease_expires_at failed: %v", err)
	}
	waitPastDBClock(ctx, t, pool, ev2Expiry)
	itemsB2, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-B", 5*time.Second, 10)
	if err != nil {
		t.Fatalf("worker-B reclaim ev2 failed: %v", err)
	}
	itemB2, ok := findInboxItemByEventID(itemsB2, ev2.EventID)
	if !ok {
		t.Fatalf("worker-B reclaim ev2 did not return target event %s (got %d items)", ev2.EventID, len(itemsB2))
	}
	if err := db.RenewInboxLease(ctx, pool, ev2.TenantID, ev2.EventID, "worker-A", 1*time.Second); !errors.Is(err, db.ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease on stale worker-A renew, got %v", err)
	}
	if err := db.CompleteInboxEvent(ctx, pool, ev2.TenantID, ev2.EventID, "worker-A"); !errors.Is(err, db.ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease on stale worker-A complete, got %v", err)
	}
	if err := ProcessInboxItem(ctx, pool, itemB2, "worker-B"); err != nil {
		var state, leaseOwner string
		var leaseExpiresAt, dbNow time.Time
		_ = pool.QueryRow(ctx, `SELECT state, COALESCE(lease_owner, ''), lease_expires_at, clock_timestamp() FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2`, ev2.TenantID, ev2.EventID).Scan(&state, &leaseOwner, &leaseExpiresAt, &dbNow)
		t.Fatalf("worker-B ProcessInboxItem ev2 failed: %v (row state=%q lease_owner=%q lease_expires_at=%s db_now=%s)", err, state, leaseOwner, leaseExpiresAt.Format(time.RFC3339Nano), dbNow.Format(time.RFC3339Nano))
	}
}

func findInboxItemByEventID(items []db.InboxItem, eventID string) (db.InboxItem, bool) {
	for _, it := range items {
		if it.EventID == eventID {
			return it, true
		}
	}
	return db.InboxItem{}, false
}

func waitPastDBClock(ctx context.Context, t *testing.T, pool *pgxpool.Pool, target time.Time) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var past bool
		if err := pool.QueryRow(ctx, `SELECT clock_timestamp() > $1`, target).Scan(&past); err == nil && past {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for DB clock_timestamp() to pass %s", target.Format(time.RFC3339Nano))
}

func TestGateB_CrashBeforeCompletion_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping Gate B")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	ev := newTestCanonicalEvent("tenant-gate-b", 1)
	if _, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil {
		t.Fatalf("AdmitInboxEvent failed: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1`, ev.EventID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE event_id = $1`, ev.EventID)
	}()

	// Simulate crash after canonical persistence but before inbox completion:
	_, err = pool.Exec(ctx, `
		INSERT INTO events (
			schema_version, event_id, tenant_id, site_id, device_id, stream_generation_id,
			seq_no, identity_status, occurred_at, received_at, source, category, action, severity, metadata
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 'ATTESTED_STREAM', $8, NOW(), $9, $10, $11, $12, '{}'::jsonb)
	`, ev.SchemaVersion, ev.EventID, ev.TenantID, ev.SiteID, ev.DeviceID, ev.StreamGenerationID,
		ev.SeqNo, ev.OccurredAt, ev.Source, ev.Category, ev.Action, ev.Severity)
	if err != nil {
		t.Fatalf("pre-insert events failed: %v", err)
	}

	items, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-B", 5*time.Second, 10)
	if err != nil || len(items) == 0 {
		t.Fatalf("claim failed: %v", err)
	}
	if err := ProcessInboxItem(ctx, pool, items[0], "worker-B"); err != nil {
		t.Fatalf("ProcessInboxItem recovery failed: %v", err)
	}

	var eventCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE tenant_id=$1 AND event_id=$2`, ev.TenantID, ev.EventID).Scan(&eventCount); err != nil || eventCount != 1 {
		t.Fatalf("expected 1 canonical event, got %d (err=%v)", eventCount, err)
	}
}

func TestGateC_MultiWorkerContentionAndConservation_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping Gate C")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	tenant := fmt.Sprintf("tenant-gate-c-%d", time.Now().UnixNano())
	const totalEvents = 20
	for i := 1; i <= totalEvents; i++ {
		ev := newTestCanonicalEvent(tenant, int64(i))
		if _, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil {
			t.Fatalf("AdmitInboxEvent %d failed: %v", i, err)
		}
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE tenant_id = $1`, tenant)
		_, _ = pool.Exec(context.Background(), `DELETE FROM ingestion_inbox WHERE tenant_id = $1`, tenant)
	}()

	workerCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_ = RunInboxWorker(workerCtx, pool, fmt.Sprintf("worker-c-%d", id), 25*time.Millisecond)
		}(w)
	}

	deadline := time.Now().Add(10 * time.Second)
	var completedCount int
	for time.Now().Before(deadline) {
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM ingestion_inbox WHERE tenant_id=$1 AND state='completed'`, tenant).Scan(&completedCount)
		if completedCount == totalEvents {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stopWorkers()
	wg.Wait()

	var eventCount int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE tenant_id=$1`, tenant).Scan(&eventCount)
	if completedCount != totalEvents || eventCount != totalEvents {
		t.Fatalf("conservation mismatch: completed=%d events=%d expected=%d", completedCount, eventCount, totalEvents)
	}
	t.Logf("Populated conservation snapshot: admitted=%d completed=%d events=%d", totalEvents, completedCount, eventCount)
}
