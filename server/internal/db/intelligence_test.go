package db

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

func TestEnrichIntelligenceTx_MatchExpiryIdempotencyAndIsolation(t *testing.T) {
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

	tenantA := "tenant-p11-a-" + uuid.NewString()[:8]
	tenantB := "tenant-p11-b-" + uuid.NewString()[:8]
	now := time.Now().UTC()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	// Active indicator for tenantA
	if _, err := tx.Exec(ctx, `
		INSERT INTO ot_intelligence_indicators (indicator_id, tenant_id, indicator_value, indicator_type, category, source, explanation, valid_until)
		VALUES ('ind-1', $1, '198.51.100.77', 'ip', 'threat', 'test-feed', 'synthetic test IOC', $2)
	`, tenantA, now.Add(time.Hour)); err != nil {
		t.Fatalf("insert active indicator: %v", err)
	}
	// Expired indicator for tenantA
	if _, err := tx.Exec(ctx, `
		INSERT INTO ot_intelligence_indicators (indicator_id, tenant_id, indicator_value, indicator_type, category, source, explanation, valid_until)
		VALUES ('ind-exp', $1, '198.51.100.88', 'ip', 'threat', 'test-feed', 'expired IOC', $2)
	`, tenantA, now.Add(-time.Hour)); err != nil {
		t.Fatalf("insert expired indicator: %v", err)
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
		Metadata:      map[string]any{"src_ip": "198.51.100.77", "dst_ip": "198.51.100.88"},
	}

	if err := EnrichIntelligenceTx(ctx, tx, ev); err != nil {
		t.Fatalf("first enrich: %v", err)
	}
	// Replay must be idempotent
	if err := EnrichIntelligenceTx(ctx, tx, ev); err != nil {
		t.Fatalf("second enrich: %v", err)
	}

	var cntA, cntB int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_intelligence_matches WHERE tenant_id = $1`, tenantA).Scan(&cntA); err != nil {
		t.Fatalf("count A: %v", err)
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_intelligence_matches WHERE tenant_id = $1`, tenantB).Scan(&cntB); err != nil {
		t.Fatalf("count B: %v", err)
	}
	if cntA != 1 || cntB != 0 {
		t.Fatalf("expected 1 match for tenantA and 0 for tenantB, got %d / %d", cntA, cntB)
	}

	// Empty srcIP and nil Metadata must not abort the transaction
	evEmptyIP := &events.CanonicalEvent{
		EventID:       uuid.NewString(),
		SchemaVersion: "1.0.0",
		TenantID:      tenantA,
		SiteID:        "s1",
		Source:        "suricata",
		Category:      "network.flow",
		Severity:      "INFO",
		Action:        "flow",
		OccurredAt:    now,
		Metadata:      map[string]any{"src_ip": ""},
	}
	if err := EnrichIntelligenceTx(ctx, tx, evEmptyIP); err != nil {
		t.Fatalf("empty src_ip enrich: %v", err)
	}
	evNilMeta := &events.CanonicalEvent{
		EventID:       uuid.NewString(),
		SchemaVersion: "1.0.0",
		TenantID:      tenantA,
		SiteID:        "s1",
		Source:        "suricata",
		Category:      "network.flow",
		Severity:      "INFO",
		Action:        "flow",
		OccurredAt:    now,
	}
	if err := EnrichIntelligenceTx(ctx, tx, evNilMeta); err != nil {
		t.Fatalf("nil metadata enrich: %v", err)
	}
}
