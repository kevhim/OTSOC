package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMigrations(t *testing.T) {
	pgURL := os.Getenv("DATABASE_URL")
	if pgURL == "" {
		t.Skipf("DATABASE_URL not set, migration test requires a real database")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatalf("Failed to connect to database: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("Failed to ping database: %v", err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Failed to acquire connection: %v", err)
	}
	defer conn.Release()

	schema := fmt.Sprintf("test_mig_%d", time.Now().UnixNano())

	// Safe identifier by quoting
	if _, err := conn.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %q", schema)); err != nil {
		t.Fatalf("Failed to create schema: %v", err)
	}
	defer func() {
		conn.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %q CASCADE", schema))
	}()

	if _, err := conn.Exec(ctx, fmt.Sprintf("SET search_path TO %q", schema)); err != nil {
		t.Fatalf("Failed to set search_path: %v", err)
	}

	// Run migrations
	files, err := os.ReadDir("migrations")
	if err != nil {
		files, err = os.ReadDir("server/migrations")
		if err != nil {
			t.Fatalf("Failed to read migrations directory: %v", err)
		}
	}

	for _, f := range files {
		if strings.HasSuffix(f.Name(), ".sql") {
			path := filepath.Join("migrations", f.Name())
			if _, err := os.Stat(path); os.IsNotExist(err) {
				path = filepath.Join("server/migrations", f.Name())
			}

			content, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("Failed to read migration %s: %v", f.Name(), err)
			}

			_, err = conn.Exec(ctx, string(content))
			if err != nil {
				t.Fatalf("Failed to execute migration %s: %v", f.Name(), err)
			}
			t.Logf("Successfully applied migration: %s", f.Name())
		}
	}

	// Verify events table
	var exists bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables 
			WHERE table_schema = $1 AND table_name = 'events'
		)
	`, schema).Scan(&exists)
	if err != nil || !exists {
		t.Fatalf("Events table not found after migrations: %v", err)
	}

	// Verify alerts table
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables 
			WHERE table_schema = $1 AND table_name = 'alerts'
		)
	`, schema).Scan(&exists)
	if err != nil || !exists {
		t.Fatalf("Alerts table not found after migrations: %v", err)
	}

	// Verify alerts constraint (uq_alerts_tenant_event)
	var constraintExists bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.table_constraints
			WHERE table_schema = $1 AND table_name = 'alerts' AND constraint_name = 'uq_alerts_tenant_event'
		)
	`, schema).Scan(&constraintExists)
	if err != nil || !constraintExists {
		t.Fatalf("Constraint uq_alerts_tenant_event not found after migrations: %v", err)
	}

	// Verify events constraint (pk_events)
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.table_constraints
			WHERE table_schema = $1 AND table_name = 'events' AND constraint_name = 'pk_events'
		)
	`, schema).Scan(&constraintExists)
	if err != nil || !constraintExists {
		t.Fatalf("Constraint pk_events not found after migrations: %v", err)
	}

	// Verify events index (idx_events_tenant_site_time)
	var indexExists bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM pg_indexes
			WHERE schemaname = $1 AND tablename = 'events' AND indexname = 'idx_events_tenant_site_time'
		)
	`, schema).Scan(&indexExists)
	if err != nil || !indexExists {
		t.Fatalf("Index idx_events_tenant_site_time not found after migrations: %v", err)
	}

	// Verify alerts index (idx_alerts_tenant_created)
	var alertIndexExists bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM pg_indexes
			WHERE schemaname = $1 AND tablename = 'alerts' AND indexname = 'idx_alerts_tenant_created'
		)
	`, schema).Scan(&alertIndexExists)
	if err != nil || !alertIndexExists {
		t.Fatalf("Index idx_alerts_tenant_created not found after migrations: %v", err)
	}

	// Verify Phase 4 Slice 1 columns, constraints, partial unique index, and quarantine table (003_stream_generation_identity.sql)
	for _, col := range []string{"device_id", "stream_generation_id", "identity_status"} {
		var colExists bool
		if err := conn.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT FROM information_schema.columns
				WHERE table_schema = $1 AND table_name = 'events' AND column_name = $2
			)
		`, schema, col).Scan(&colExists); err != nil || !colExists {
			t.Fatalf("Expected events.%s column after migration 003: %v", col, err)
		}
	}

	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.table_constraints
			WHERE table_schema = $1 AND table_name = 'events' AND constraint_name = 'chk_events_stream_identity'
		)
	`, schema).Scan(&constraintExists); err != nil || !constraintExists {
		t.Fatalf("Constraint chk_events_stream_identity not found after migrations: %v", err)
	}

	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM pg_indexes
			WHERE schemaname = $1 AND tablename = 'events' AND indexname = 'uq_events_device_generation_seq'
		)
	`, schema).Scan(&indexExists); err != nil || !indexExists {
		t.Fatalf("Partial unique index uq_events_device_generation_seq not found after migrations: %v", err)
	}

	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables
			WHERE table_schema = $1 AND table_name = 'stream_generation_conflicts'
		)
	`, schema).Scan(&exists); err != nil || !exists {
		t.Fatalf("Table stream_generation_conflicts not found after migrations: %v", err)
	}

	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.table_constraints
			WHERE table_schema = $1 AND table_name = 'stream_generation_conflicts' AND constraint_name = 'uq_stream_gen_conflicts_tuple'
		)
	`, schema).Scan(&constraintExists); err != nil || !constraintExists {
		t.Fatalf("Constraint uq_stream_gen_conflicts_tuple not found after migrations: %v", err)
	}

	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables
			WHERE table_schema = $1 AND table_name = 'quarantined_conflict_events'
		)
	`, schema).Scan(&exists); err != nil || !exists {
		t.Fatalf("Table quarantined_conflict_events not found after migrations: %v", err)
	}

	for _, cName := range []string{"uq_quarantined_conflict_tuple", "chk_quarantined_payload_protection"} {
		if err := conn.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT FROM information_schema.table_constraints
				WHERE table_schema = $1 AND table_name = 'quarantined_conflict_events' AND constraint_name = $2
			)
		`, schema, cName).Scan(&constraintExists); err != nil || !constraintExists {
			t.Fatalf("Constraint %s on quarantined_conflict_events not found after migrations: %v", cName, err)
		}
	}

	// Verify unique-index enforcement (uq_events_device_generation_seq) and check constraint on fresh schema.
	const testGen = "11111111-1111-4111-8111-111111111111"
	if _, err := conn.Exec(ctx, `
		INSERT INTO events (event_id, tenant_id, site_id, device_id, stream_generation_id, identity_status, occurred_at, seq_no, source, category, severity, schema_version)
		VALUES ('22222222-2222-4222-8222-000000000001', 't-fresh', 's1', 'dev-fresh', $1::uuid, 'ATTESTED_STREAM', NOW(), 1, 'sensor', 'proc', 'INFO', '1.0.0')
	`, testGen); err != nil {
		t.Fatalf("Failed inserting initial attested event on fresh schema: %v", err)
	}
	_, dupErr := conn.Exec(ctx, `
		INSERT INTO events (event_id, tenant_id, site_id, device_id, stream_generation_id, identity_status, occurred_at, seq_no, source, category, severity, schema_version)
		VALUES ('22222222-2222-4222-8222-000000000002', 't-fresh', 's1', 'dev-fresh', $1::uuid, 'ATTESTED_STREAM', NOW(), 1, 'sensor', 'proc', 'INFO', '1.0.0')
	`, testGen)
	var pgErr *pgconn.PgError
	if !errors.As(dupErr, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "uq_events_device_generation_seq" {
		t.Fatalf("Expected unique violation on uq_events_device_generation_seq, got %v", dupErr)
	}

	// Verify legacy rows upgrade cleanly without fabricating generations and 003 re-execution is idempotent.
	legacySchema := fmt.Sprintf("test_mig_legacy_%d", time.Now().UnixNano())
	if _, err := conn.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %q", legacySchema)); err != nil {
		t.Fatalf("Failed to create legacy verification schema: %v", err)
	}
	defer func() {
		conn.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %q CASCADE", legacySchema))
	}()
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET search_path TO %q", legacySchema)); err != nil {
		t.Fatalf("Failed to set search_path on legacy schema: %v", err)
	}
	readMig := func(name string) string {
		p := filepath.Join("migrations", name)
		if _, err := os.Stat(p); os.IsNotExist(err) {
			p = filepath.Join("server/migrations", name)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("Failed reading migration %s: %v", name, err)
		}
		return string(b)
	}
	for _, m := range []string{"001_initial_events.sql", "002_phase_1_1_hardening.sql"} {
		if _, err := conn.Exec(ctx, readMig(m)); err != nil {
			t.Fatalf("Failed pre-003 setup %s: %v", m, err)
		}
	}
	const legacyEventID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	if _, err := conn.Exec(ctx, `
		INSERT INTO events (event_id, tenant_id, site_id, occurred_at, seq_no, source, category, severity, schema_version)
		VALUES ($1, 'legacy-tenant', 'legacy-site', NOW(), 77, 'legacy-sensor', 'telemetry', 'INFO', '1.0.0')
	`, legacyEventID); err != nil {
		t.Fatalf("Failed inserting legacy pre-003 event: %v", err)
	}
	mig003 := readMig("003_stream_generation_identity.sql")
	for attempt := 1; attempt <= 2; attempt++ {
		if _, err := conn.Exec(ctx, mig003); err != nil {
			t.Fatalf("Migration 003 execution #%d failed: %v", attempt, err)
		}
	}
	var gotDev, gotGen *string
	var gotStatus string
	var gotSeq int64
	if err := conn.QueryRow(ctx, `
		SELECT device_id, stream_generation_id::text, identity_status, seq_no
		FROM events WHERE tenant_id = 'legacy-tenant' AND event_id = $1::uuid
	`, legacyEventID).Scan(&gotDev, &gotGen, &gotStatus, &gotSeq); err != nil {
		t.Fatalf("Failed querying upgraded legacy event: %v", err)
	}
	if gotDev != nil || gotGen != nil || gotStatus != "LEGACY_UNATTRIBUTED" || gotSeq != 77 {
		t.Fatalf("Legacy row corrupted or fabricated generation: dev=%v gen=%v status=%q seq=%d", gotDev, gotGen, gotStatus, gotSeq)
	}

	// Second legacy event with same seq_no=77 and NULL device/generation coexists cleanly without shared generation collisions.
	if _, err := conn.Exec(ctx, `
		INSERT INTO events (event_id, tenant_id, site_id, occurred_at, seq_no, source, category, severity, schema_version)
		VALUES ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaab', 'legacy-tenant', 'legacy-site', NOW(), 77, 'legacy-sensor-2', 'telemetry', 'INFO', '1.0.0')
	`); err != nil {
		t.Fatalf("Expected legacy events with NULL stream identity and matching seq_no=77 to remain compatible: %v", err)
	}

	// chk_events_stream_identity must reject half-attributed or nil-UUID rows.
	if _, badErr := conn.Exec(ctx, `
		INSERT INTO events (event_id, tenant_id, site_id, device_id, stream_generation_id, identity_status, occurred_at, seq_no, source, category, severity, schema_version)
		VALUES ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaac', 'legacy-tenant', 'legacy-site', 'dev-bad', '00000000-0000-0000-0000-000000000000'::uuid, 'ATTESTED_STREAM', NOW(), 1, 's', 'c', 'INFO', '1.0.0')
	`); badErr == nil {
		t.Fatalf("Expected chk_events_stream_identity to reject nil stream_generation_id")
	}

	// Verify Phase 4 Slice 4B scan-status tables, constraints, and idempotent re-execution (004_scan_status_transport.sql).
	for _, tbl := range []string{"detection_scan_statuses", "scan_status_conflicts"} {
		if err := conn.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT FROM information_schema.tables
				WHERE table_schema = $1 AND table_name = $2
			)
		`, schema, tbl).Scan(&exists); err != nil || !exists {
			t.Fatalf("Table %s not found after migration 004: %v", tbl, err)
		}
	}
	for _, tc := range []struct {
		table      string
		constraint string
	}{
		{"detection_scan_statuses", "uq_detection_scan_statuses_tenant_source"},
		{"detection_scan_statuses", "chk_detection_scan_status_identity"},
		{"scan_status_conflicts", "uq_scan_status_conflicts_tuple"},
	} {
		if err := conn.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT FROM information_schema.table_constraints
				WHERE table_schema = $1 AND table_name = $2 AND constraint_name = $3
			)
		`, schema, tc.table, tc.constraint).Scan(&constraintExists); err != nil || !constraintExists {
			t.Fatalf("Constraint %s on %s not found after migration 004: %v", tc.constraint, tc.table, err)
		}
	}

	mig004 := readMig("004_scan_status_transport.sql")
	if _, err := conn.Exec(ctx, mig004); err != nil {
		t.Fatalf("Idempotent re-execution of migration 004 failed: %v", err)
	}

	// Invalid scan_status or empty device_id must be rejected by PostgreSQL CHECK constraints.
	if _, badStatusErr := conn.Exec(ctx, `
		INSERT INTO detection_scan_statuses (
			status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, payload_sha256
		) VALUES (
			'bbbbbbbb-bbbb-4bbb-8bbb-000000000001', 'legacy-tenant', '   ', $1::uuid,
			'bbbbbbbb-bbbb-4bbb-8bbb-000000000002', 1,
			'COMPLETE_NO_FINDINGS', 1, 1, 0, 0, 0, '[]'::jsonb, '[]'::jsonb, 1, repeat('a', 64)
		)
	`, testGen); badStatusErr == nil {
		t.Fatalf("Expected chk_detection_scan_status_identity to reject blank device_id")
	}
}
