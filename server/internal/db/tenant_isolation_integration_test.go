package db

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

func TestTwoTenantIsolation_LivePostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping live PostgreSQL two-tenant isolation test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	defer pool.Close()

	tenantA := "tenant-iso-a"
	tenantB := "tenant-iso-b"
	evA := &events.CanonicalEvent{
		EventID:            "evt-iso-a-1",
		SchemaVersion:      "1.0",
		TenantID:           tenantA,
		DeviceID:           "dev-iso-a",
		StreamGenerationID: "gen-iso-a",
		SeqNo:              1,
		Category:           "process",
		Severity:           "INFO",
	}

	_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id = $1`, evA.EventID)
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM ingestion_inbox WHERE event_id = $1`, evA.EventID)
	}()

	admitter := NewPGInboxAdmitter(pool)
	res, _, err := admitter.AdmitInboxEvent(ctx, evA)
	if err != nil || res != AdmitAccepted {
		t.Fatalf("Tenant A AdmitInboxEvent failed: res=%+v err=%v", res, err)
	}

	// Verify persisted tenant_id in ingestion_inbox is strictly tenant-iso-a.
	var persistedTenant string
	if err := pool.QueryRow(ctx, `SELECT tenant_id FROM ingestion_inbox WHERE event_id = $1`, evA.EventID).Scan(&persistedTenant); err != nil {
		t.Fatalf("query ingestion_inbox failed: %v", err)
	}
	if persistedTenant != tenantA {
		t.Fatalf("expected persisted tenant %q, got %q", tenantA, persistedTenant)
	}

	// Verify Tenant B cannot overwrite Tenant A's persisted tenant_id in ingestion_inbox.
	evB := *evA
	evB.TenantID = tenantB
	_, _, _ = admitter.AdmitInboxEvent(ctx, &evB)
	var afterTenant string
	if err := pool.QueryRow(ctx, `SELECT tenant_id FROM ingestion_inbox WHERE event_id = $1`, evA.EventID).Scan(&afterTenant); err != nil {
		t.Fatalf("query ingestion_inbox after evB failed: %v", err)
	}
	if afterTenant != tenantA {
		t.Fatalf("cross-tenant overwrite! expected %q, got %q", tenantA, afterTenant)
	}
}
