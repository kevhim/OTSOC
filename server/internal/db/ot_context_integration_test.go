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

func TestOTContextEngine_LivePostgres(t *testing.T) {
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

	tenantA := "tenant-ot-p71-a"
	tenantB := "tenant-ot-p71-b"
	evID := uuid.New().String()
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM ot_conduits WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
		_, _ = pool.Exec(ctx, `DELETE FROM ot_zone_assignments WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
		_, _ = pool.Exec(ctx, `DELETE FROM ot_zones WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
		_, _ = pool.Exec(ctx, `DELETE FROM ot_asset_observations WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
		_, _ = pool.Exec(ctx, `DELETE FROM ot_assets WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
		_, _ = pool.Exec(ctx, `DELETE FROM events WHERE tenant_id IN ($1, $2)`, tenantA, tenantB)
	}()

	// Insert parent canonical event for tenantA
	_, err = pool.Exec(ctx, `
		INSERT INTO events (schema_version, event_id, tenant_id, site_id, seq_no, identity_status, occurred_at, source, category, action, severity, metadata)
		VALUES ('1.0.0', $1, $2, 'site-1', 1, 'LEGACY_UNATTRIBUTED', NOW(), 'zeek', 'network.flow', 'conn_SF', 'INFO', '{}'::jsonb)
	`, evID, tenantA)
	if err != nil {
		t.Fatalf("insert parent event: %v", err)
	}

	ev := &events.CanonicalEvent{
		EventID:    evID,
		TenantID:   tenantA,
		Source:     "zeek",
		Category:   "network.flow",
		OccurredAt: time.Now().UTC(),
		Metadata: map[string]any{
			"src_ip": "172.28.20.20",
			"dst_ip": "172.28.20.10",
			"proto":  "tcp",
		},
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := EnrichCanonicalEventOTContextTx(ctx, tx, ev); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("EnrichCanonicalEventOTContextTx: %v", err)
	}
	// Idempotent replay in same tx
	if err := EnrichCanonicalEventOTContextTx(ctx, tx, ev); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("EnrichCanonicalEventOTContextTx replay: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var assetCount, obsCount int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM ot_assets WHERE tenant_id = $1`, tenantA).Scan(&assetCount)
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM ot_asset_observations WHERE tenant_id = $1`, tenantA).Scan(&obsCount)
	if assetCount != 2 || obsCount != 2 {
		t.Fatalf("expected 2 assets and 2 observations, got assets=%d obs=%d", assetCount, obsCount)
	}

	// Cross-tenant isolation: tenantB cannot assign tenantA's asset to tenantB's zone
	_, err = pool.Exec(ctx, `INSERT INTO ot_zones (zone_id, tenant_id, name) VALUES ('z-b', $1, 'Zone B')`, tenantB)
	if err != nil {
		t.Fatalf("insert zone B: %v", err)
	}
	var srcAssetID string
	_ = pool.QueryRow(ctx, `SELECT asset_id FROM ot_assets WHERE tenant_id = $1 LIMIT 1`, tenantA).Scan(&srcAssetID)
	_, err = pool.Exec(ctx, `
		INSERT INTO ot_zone_assignments (tenant_id, asset_id, zone_id, assignment_source, assignment_status, context_version)
		VALUES ($1, $2, 'z-b', 'ADMIN', 'ACTIVE', $3)
	`, tenantB, srcAssetID, DefaultOTContextVersion)
	if err == nil {
		t.Fatalf("expected cross-tenant FK violation when assigning tenantA asset in tenantB")
	}
}

func TestOTModbusTransactionEnrichment_LivePostgres(t *testing.T) {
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

	tenant := "tenant-ot-p72-modbus"
	reqID := uuid.New().String()
	respID := uuid.New().String()
	excID := uuid.New().String()
	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM ot_modbus_transactions WHERE tenant_id = $1`, tenant)
		_, _ = pool.Exec(ctx, `DELETE FROM ot_assets WHERE tenant_id = $1`, tenant)
		_, _ = pool.Exec(ctx, `DELETE FROM events WHERE tenant_id = $1`, tenant)
	}()

	for i, id := range []string{reqID, respID, excID} {
		_, err = pool.Exec(ctx, `
			INSERT INTO events (schema_version, event_id, tenant_id, site_id, seq_no, identity_status, occurred_at, source, category, action, severity, metadata)
			VALUES ('1.0.0', $1, $2, 'site-1', $3, 'LEGACY_UNATTRIBUTED', NOW(), 'passive-ot-sensor', 'ot.modbus', 'modbus_fc_03', 'INFO', '{}'::jsonb)
		`, id, tenant, i+1)
		if err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_ = EnsureOTContextVersionTx(ctx, tx, DefaultOTContextVersion, DefaultOTResolver)
	if err := EnrichModbusTransactionTx(ctx, tx, &events.CanonicalEvent{
		EventID: reqID, TenantID: tenant, Category: "ot.modbus", OccurredAt: time.Now().UTC(),
		Metadata: map[string]any{"src_ip": "172.28.20.20", "dst_ip": "172.28.20.10", "tx_id": 42, "unit_id": 1, "function_code": 3, "direction": "request"},
	}); err != nil {
		t.Fatalf("request enrich: %v", err)
	}
	if err := EnrichModbusTransactionTx(ctx, tx, &events.CanonicalEvent{
		EventID: respID, TenantID: tenant, Category: "ot.modbus", OccurredAt: time.Now().UTC(),
		Metadata: map[string]any{"src_ip": "172.28.20.10", "dst_ip": "172.28.20.20", "tx_id": 42, "unit_id": 1, "function_code": 3, "direction": "response"},
	}); err != nil {
		t.Fatalf("response enrich: %v", err)
	}
	if err := EnrichModbusTransactionTx(ctx, tx, &events.CanonicalEvent{
		EventID: excID, TenantID: tenant, Category: "ot.modbus", OccurredAt: time.Now().UTC(),
		Metadata: map[string]any{"src_ip": "172.28.20.10", "dst_ip": "172.28.20.20", "tx_id": 43, "unit_id": 1, "function_code": 0x83, "direction": "response"},
	}); err != nil {
		t.Fatalf("exception enrich: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	txs, err := ListOTModbusTransactions(ctx, pool, tenant, 10, 0)
	if err != nil || len(txs) != 3 {
		t.Fatalf("expected 3 modbus transactions, got %d (err=%v)", len(txs), err)
	}
}

func TestOTModbus_ConcurrentConnections_NoCrossCorrelation(t *testing.T) {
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

	tenant := "tenant-modbus-conc-" + uuid.NewString()[:8]
	now := time.Now().UTC()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	// Connection A (10.0.0.1:41001 -> 10.0.0.10:5020, uid=C1): REQ only
	reqA := &events.CanonicalEvent{
		EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
		Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_request", OccurredAt: now,
		Metadata: map[string]any{"uid": "C1", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 3, "direction": "request"},
	}
	// Connection B (10.0.0.1:41002 -> 10.0.0.10:5020, uid=C2): RESP only with SAME endpoints, tx_id=7, unit_id=1
	respB := &events.CanonicalEvent{
		EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
		Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_response", OccurredAt: now.Add(time.Millisecond),
		Metadata: map[string]any{"uid": "C2", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 3, "direction": "response"},
	}
	for i, ev := range []*events.CanonicalEvent{reqA, respB} {
		if _, err := tx.Exec(ctx, `INSERT INTO events (event_id, schema_version, tenant_id, site_id, source, category, severity, action, occurred_at, seq_no) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
			ev.EventID, ev.SchemaVersion, ev.TenantID, ev.SiteID, ev.Source, ev.Category, ev.Severity, ev.Action, ev.OccurredAt, i+1); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}
	if err := EnrichModbusTransactionTx(ctx, tx, reqA); err != nil {
		t.Fatalf("reqA: %v", err)
	}
	if err := EnrichModbusTransactionTx(ctx, tx, respB); err != nil {
		t.Fatalf("respB: %v", err)
	}
	var matched int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_modbus_transactions WHERE tenant_id = $1 AND match_status = 'MATCHED'`, tenant).Scan(&matched); err != nil {
		t.Fatalf("query: %v", err)
	}
	if matched != 0 {
		t.Fatalf("expected 0 MATCHED across distinct connections, got %d", matched)
	}
}

func TestOTModbus_ConcurrentConnections_PositiveMatching(t *testing.T) {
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

	tenant := "tenant-modbus-pos-" + uuid.NewString()[:8]
	now := time.Now().UTC()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	// Interleaved REQ A (C1), REQ B (C2), RESP B (C2), RESP A (C1) on SAME endpoints, tx_id=7, unit_id=1
	evs := []*events.CanonicalEvent{
		{
			EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
			Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_request", OccurredAt: now,
			Metadata: map[string]any{"uid": "C1", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 3, "direction": "request"},
		},
		{
			EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
			Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_request", OccurredAt: now.Add(time.Millisecond),
			Metadata: map[string]any{"uid": "C2", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 6, "direction": "request"},
		},
		{
			EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
			Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_response", OccurredAt: now.Add(2 * time.Millisecond),
			Metadata: map[string]any{"uid": "C2", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 6, "direction": "response"},
		},
		{
			EventID: uuid.NewString(), SchemaVersion: "1.0.0", TenantID: tenant, SiteID: "s1",
			Source: "zeek", Category: "ot.modbus", Severity: "INFO", Action: "modbus_response", OccurredAt: now.Add(3 * time.Millisecond),
			Metadata: map[string]any{"uid": "C1", "src_ip": "10.0.0.1", "dst_ip": "10.0.0.10", "tx_id": 7, "unit_id": 1, "function_code": 3, "direction": "response"},
		},
	}
	for i, ev := range evs {
		if _, err := tx.Exec(ctx, `INSERT INTO events (event_id, schema_version, tenant_id, site_id, source, category, severity, action, occurred_at, seq_no) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
			ev.EventID, ev.SchemaVersion, ev.TenantID, ev.SiteID, ev.Source, ev.Category, ev.Severity, ev.Action, ev.OccurredAt, i+1); err != nil {
			t.Fatalf("insert event: %v", err)
		}
		if err := EnrichModbusTransactionTx(ctx, tx, ev); err != nil {
			t.Fatalf("enrich %d: %v", i, err)
		}
	}
	for _, uid := range []string{"C1", "C2"} {
		var cnt int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM ot_modbus_transactions WHERE tenant_id = $1 AND connection_uid = $2 AND match_status = 'MATCHED'`, tenant, uid).Scan(&cnt); err != nil {
			t.Fatalf("query %s: %v", uid, err)
		}
		if cnt != 2 {
			t.Fatalf("expected 2 MATCHED rows for uid=%s, got %d", uid, cnt)
		}
	}
}
