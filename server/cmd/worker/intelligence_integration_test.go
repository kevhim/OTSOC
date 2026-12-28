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

func TestProcessInboxItem_IntelligenceEnrichment_LivePostgres(t *testing.T) {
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

	tenantA := "tenant-wrk-intel-" + uuid.NewString()[:8]
	indID := "ind-" + uuid.NewString()[:8]
	now := time.Now().UTC()

	if _, err := pool.Exec(ctx, `
		INSERT INTO ot_intelligence_indicators (indicator_id, tenant_id, indicator_value, indicator_type, category, source, explanation, valid_until)
		VALUES ($1, $2, '198.51.100.99', 'ip', 'threat', 'worker-test-feed', 'synthetic worker IOC', $3)
	`, indID, tenantA, now.Add(time.Hour)); err != nil {
		t.Fatalf("seed indicator: %v", err)
	}

	ev := &events.CanonicalEvent{
		EventID:       uuid.NewString(),
		SchemaVersion: "1.0.0",
		TenantID:      tenantA,
		SiteID:        "s1",
		Source:        "suricata",
		Category:      "network.flow",
		Severity:      "INFO",
		Action:        "flow",
		OccurredAt:    now,
		Metadata:      map[string]any{"src_ip": "198.51.100.99"},
	}
	if _, _, err := db.AdmitInboxEvent(ctx, pool, ev); err != nil {
		t.Fatalf("AdmitInboxEvent: %v", err)
	}

	items, err := db.ClaimPendingInboxEvents(ctx, pool, "worker-intel-test", 10, 30)
	if err != nil {
		t.Fatalf("ClaimPendingInboxEvents: %v", err)
	}
	var target *db.InboxItem
	for i := range items {
		if items[i].EventID == ev.EventID && items[i].TenantID == tenantA {
			target = &items[i]
			break
		}
	}
	if target == nil {
		t.Fatalf("claimed items did not include event %s", ev.EventID)
	}

	if err := ProcessInboxItem(ctx, pool, *target, "worker-intel-test"); err != nil {
		t.Fatalf("ProcessInboxItem: %v", err)
	}

	matches, err := db.ListOTIntelligenceMatches(ctx, pool, tenantA, 10, 0)
	if err != nil {
		t.Fatalf("ListOTIntelligenceMatches: %v", err)
	}
	if len(matches) != 1 || matches[0].IndicatorID != indID || matches[0].EventID != ev.EventID {
		t.Fatalf("expected 1 intelligence match for %s/%s, got %+v", indID, ev.EventID, matches)
	}
}
