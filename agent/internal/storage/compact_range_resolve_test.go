package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestCompactRange_ProductionStoreBatchRemoveAndResolve(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "compact_prod.db")
	st := NewSQLiteStorage(dbPath, "t1", 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("st.Init failed: %v", err)
	}
	defer st.Close()
	if err := st.SetGroupWriterEnabled(ctx, true); err != nil {
		t.Fatalf("SetGroupWriterEnabled failed: %v", err)
	}
	st.SetExperimentalCompactSeqRanges(true)

	batch := make([]*events.CanonicalEvent, 0, 5)
	for i := 1; i <= 5; i++ {
		batch = append(batch, makeValidCanonicalEvent(i, "t1", "process", "process/exec", "INFO", map[string]interface{}{"cmd": "test"}))
	}
	errs, batchErr := st.StoreBatch(ctx, batch)
	if batchErr != nil {
		t.Fatalf("StoreBatch failed: %v", batchErr)
	}
	for i, err := range errs {
		if err != nil {
			t.Fatalf("StoreBatch[%d] failed: %v", i, err)
		}
	}

	// Verify production code persisted a coalesced range in detection_sequence_ranges.
	var rangeCount int
	var startSeq, endSeq int64
	var rangeTenant, rangeDisp string
	err := st.db.QueryRowContext(ctx, `
		SELECT COUNT(*), MIN(start_seq), MAX(end_seq), MIN(tenant_id), MIN(disposition)
		FROM detection_sequence_ranges
		WHERE device_id = ? AND stream_generation_id = ?
	`, batch[0].DeviceID, batch[0].StreamGenerationID).Scan(&rangeCount, &startSeq, &endSeq, &rangeTenant, &rangeDisp)
	if err != nil {
		t.Fatalf("query detection_sequence_ranges failed: %v", err)
	}
	if rangeCount != 1 || startSeq != batch[0].SeqNo || endSeq != batch[4].SeqNo || rangeTenant != "t1" || rangeDisp != SequenceDispositionPendingScan {
		t.Fatalf("unexpected persisted range: count=%d [%d,%d] tenant=%q disp=%q", rangeCount, startSeq, endSeq, rangeTenant, rangeDisp)
	}

	// Remove source event before detection persists scan status.
	if err := st.RemoveEventsBatch(ctx, []string{batch[2].EventID}); err != nil {
		t.Fatalf("RemoveEventsBatch failed: %v", err)
	}

	// Valid resolution after source event removal.
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t1",
		SourceEventID:      batch[2].EventID,
		DeviceID:           batch[2].DeviceID,
		StreamGenerationID: batch[2].StreamGenerationID,
		SeqNo:              batch[2].SeqNo,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err != nil {
		t.Fatalf("expected valid StoreScanStatus after RemoveEventsBatch, got %v", err)
	}

	// Invalid: wrong SourceEventID.
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t1",
		SourceEventID:      "evt-wrong-source-id",
		DeviceID:           batch[2].DeviceID,
		StreamGenerationID: batch[2].StreamGenerationID,
		SeqNo:              batch[2].SeqNo,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err == nil {
		t.Fatalf("expected wrong SourceEventID to be rejected")
	}

	// Invalid: out-of-range sequence.
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t1",
		SourceEventID:      "evt-oor",
		DeviceID:           batch[2].DeviceID,
		StreamGenerationID: batch[2].StreamGenerationID,
		SeqNo:              batch[4].SeqNo + 10,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err == nil {
		t.Fatalf("expected out-of-range sequence to be rejected")
	}

	// Invalid: wrong tenant.
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t-wrong",
		SourceEventID:      "evt-wrong-tenant",
		DeviceID:           batch[2].DeviceID,
		StreamGenerationID: batch[2].StreamGenerationID,
		SeqNo:              batch[1].SeqNo,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err == nil {
		t.Fatalf("expected wrong-tenant sequence to be rejected")
	}

	// Invalid: wrong stream generation.
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t1",
		SourceEventID:      "evt-wrong-gen",
		DeviceID:           batch[2].DeviceID,
		StreamGenerationID: "00000000-0000-0000-0000-000000000000",
		SeqNo:              batch[1].SeqNo,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err == nil {
		t.Fatalf("expected wrong-stream-generation sequence to be rejected")
	}

	// Invalid: overlapping/contradictory range metadata must be rejected.
	if err := st.RemoveEventsBatch(ctx, []string{batch[3].EventID}); err != nil {
		t.Fatalf("RemoveEventsBatch(batch[3]) failed: %v", err)
	}
	if _, err := st.db.ExecContext(ctx, `
		INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
		VALUES (?, ?, ?, ?, 't1', ?)
	`, batch[2].DeviceID, batch[2].StreamGenerationID, batch[3].SeqNo, batch[4].SeqNo, SequenceDispositionPendingScan); err != nil {
		t.Fatalf("insert overlapping range failed: %v", err)
	}
	if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		TenantID:           "t1",
		SourceEventID:      batch[3].EventID,
		DeviceID:           batch[3].DeviceID,
		StreamGenerationID: batch[3].StreamGenerationID,
		SeqNo:              batch[3].SeqNo,
		Status:             "COMPLETE_WITH_FINDINGS",
	}); err == nil {
		t.Fatalf("expected overlapping detection_sequence_ranges to be rejected")
	}
}

func TestCompactRange_RollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "compact_rollback.db")
	st := NewSQLiteStorage(dbPath, "t1", 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("st.Init failed: %v", err)
	}
	defer st.Close()
	if err := st.SetGroupWriterEnabled(ctx, true); err != nil {
		t.Fatalf("SetGroupWriterEnabled failed: %v", err)
	}
	st.SetExperimentalCompactSeqRanges(true)

	// Inject a commit fault so StoreBatch rolls back.
	st.testFaultInjectCommit = func() error { return fmt.Errorf("injected commit failure") }
	batch := []*events.CanonicalEvent{makeValidCanonicalEvent(1, "t1", "process", "process/exec", "INFO", map[string]interface{}{"cmd": "test"})}
	errs, batchErr := st.StoreBatch(ctx, batch)
	if batchErr == nil && (len(errs) == 0 || errs[0] == nil) {
		t.Fatalf("expected StoreBatch to fail on injected commit fault")
	}

	var countAfterRollback int
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_sequence_ranges`).Scan(&countAfterRollback); err != nil {
		t.Fatalf("query detection_sequence_ranges failed: %v", err)
	}
	if countAfterRollback != 0 {
		t.Fatalf("expected 0 range rows after rollback, got %d", countAfterRollback)
	}

	// Clear fault and retry StoreBatch.
	st.testFaultInjectCommit = nil
	errs, batchErr = st.StoreBatch(ctx, batch)
	if batchErr != nil || len(errs) == 0 || errs[0] != nil {
		t.Fatalf("retry StoreBatch failed: batchErr=%v errs=%v", batchErr, errs)
	}
	var countAfterRetry int
	if err := st.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM detection_sequence_ranges
		WHERE device_id = ? AND stream_generation_id = ? AND start_seq = ? AND end_seq = ?
	`, batch[0].DeviceID, batch[0].StreamGenerationID, batch[0].SeqNo, batch[0].SeqNo).Scan(&countAfterRetry); err != nil {
		t.Fatalf("query detection_sequence_ranges after retry failed: %v", err)
	}
	if countAfterRetry != 1 {
		t.Fatalf("expected 1 range row after retry, got %d", countAfterRetry)
	}
}

func TestCompactRange_IdentityConflictFailsClosed(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "compact_conflict.db")
	st := NewSQLiteStorage(dbPath, "t1", 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("st.Init failed: %v", err)
	}
	defer st.Close()
	if err := st.SetGroupWriterEnabled(ctx, true); err != nil {
		t.Fatalf("SetGroupWriterEnabled failed: %v", err)
	}
	st.SetExperimentalCompactSeqRanges(true)

	batch := []*events.CanonicalEvent{makeValidCanonicalEvent(1, "t1", "process", "process/exec", "INFO", map[string]interface{}{"cmd": "test"})}
	errs, batchErr := st.StoreBatch(ctx, batch)
	if batchErr != nil || len(errs) == 0 || errs[0] != nil {
		t.Fatalf("StoreBatch failed: batchErr=%v errs=%v", batchErr, errs)
	}

	// Inject a contradictory identity row for the same (device_id, stream_generation_id, seq_no).
	if _, err := st.db.ExecContext(ctx, `
		INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, source_event_id)
		VALUES (?, ?, ?, 'evt-other')
	`, batch[0].DeviceID, batch[0].StreamGenerationID, batch[0].SeqNo); err != nil {
		t.Fatalf("insert conflicting identity failed: %v", err)
	}

	// RemoveEventsBatch must fail closed and NOT delete the source event.
	if err := st.RemoveEventsBatch(ctx, []string{batch[0].EventID}); err == nil {
		t.Fatalf("expected RemoveEventsBatch to fail on contradictory identity conflict")
	}
	var evCount int
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, batch[0].EventID).Scan(&evCount); err != nil {
		t.Fatalf("query events failed: %v", err)
	}
	if evCount != 1 {
		t.Fatalf("expected source event to remain intact after conflict rollback, got count=%d", evCount)
	}
}

func TestCompactRange_MigrationAndSchemaValidation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "compact_migrate.db")
	st := NewSQLiteStorage(dbPath, "t1", 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("st.Init failed: %v", err)
	}
	defer st.Close()

	// Replace detection_sequence_identities with legacy 5-column schema and matching range.
	if _, err := st.db.ExecContext(ctx, `
		DROP TABLE detection_sequence_identities;
		CREATE TABLE detection_sequence_identities (
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL,
			seq_no INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			source_event_id TEXT NOT NULL,
			PRIMARY KEY (device_id, stream_generation_id, seq_no)
		);
		INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
		VALUES ('dev-mig', 'gen-mig', 1, 5, 't1', 'PENDING_SCAN');
		INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
		VALUES ('dev-mig', 'gen-mig', 3, 't1', 'evt-mig-3');
	`); err != nil {
		t.Fatalf("setup legacy schema failed: %v", err)
	}

	if err := st.migrateSequenceLedgerLocked(ctx); err != nil {
		t.Fatalf("migrateSequenceLedgerLocked failed: %v", err)
	}

	// Verify idempotent re-run succeeds and preserves SourceEventID.
	if err := st.migrateSequenceLedgerLocked(ctx); err != nil {
		t.Fatalf("idempotent migrateSequenceLedgerLocked failed: %v", err)
	}
	var srcID string
	if err := st.db.QueryRowContext(ctx, `
		SELECT source_event_id FROM detection_sequence_identities
		WHERE device_id = 'dev-mig' AND stream_generation_id = 'gen-mig' AND seq_no = 3
	`).Scan(&srcID); err != nil || srcID != "evt-mig-3" {
		t.Fatalf("expected evt-mig-3 preserved, got %q err=%v", srcID, err)
	}
}

func TestCompactRange_MigrationNegativeAndRollback(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		setupSQL  string
		fixSQL    string
		wantRetry bool
	}{
		{
			name: "missing_range",
			setupSQL: `
				INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
				VALUES ('dev-neg', 'gen-neg', 3, 't1', 'evt-neg-3');
			`,
			fixSQL: `
				INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
				VALUES ('dev-neg', 'gen-neg', 1, 5, 't1', 'PENDING_SCAN');
			`,
			wantRetry: true,
		},
		{
			name: "overlapping_ranges",
			setupSQL: `
				INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
				VALUES ('dev-neg', 'gen-neg', 1, 5, 't1', 'PENDING_SCAN'),
				       ('dev-neg', 'gen-neg', 3, 7, 't1', 'PENDING_SCAN');
				INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
				VALUES ('dev-neg', 'gen-neg', 3, 't1', 'evt-neg-3');
			`,
		},
		{
			name: "tenant_mismatch",
			setupSQL: `
				INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
				VALUES ('dev-neg', 'gen-neg', 1, 5, 't-other', 'PENDING_SCAN');
				INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
				VALUES ('dev-neg', 'gen-neg', 3, 't1', 'evt-neg-3');
			`,
		},
		{
			name: "invalid_disposition",
			setupSQL: `
				INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
				VALUES ('dev-neg', 'gen-neg', 1, 5, 't1', 'NON_SCANNABLE');
				INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
				VALUES ('dev-neg', 'gen-neg', 3, 't1', 'evt-neg-3');
			`,
		},
		{
			name: "empty_source_event_id",
			setupSQL: `
				INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
				VALUES ('dev-neg', 'gen-neg', 1, 5, 't1', 'PENDING_SCAN');
				INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
				VALUES ('dev-neg', 'gen-neg', 3, 't1', '');
			`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), tc.name+".db")
			st := NewSQLiteStorage(dbPath, "t1", 50*1024*1024)
			if err := st.Init(ctx); err != nil {
				t.Fatalf("st.Init failed: %v", err)
			}
			defer st.Close()

			if _, err := st.db.ExecContext(ctx, `
				DROP TABLE detection_sequence_identities;
				CREATE TABLE detection_sequence_identities (
					device_id TEXT NOT NULL,
					stream_generation_id TEXT NOT NULL,
					seq_no INTEGER NOT NULL,
					tenant_id TEXT NOT NULL,
					source_event_id TEXT NOT NULL,
					PRIMARY KEY (device_id, stream_generation_id, seq_no)
				);
			`+tc.setupSQL); err != nil {
				t.Fatalf("setup legacy db failed: %v", err)
			}

			tx, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx failed: %v", err)
			}
			if err := st.migrateCompactSequenceIdentitiesTx(ctx, tx); err == nil {
				_ = tx.Rollback()
				t.Fatalf("expected migration to fail for %s", tc.name)
			}
			_ = tx.Rollback()

			// Verify 5-column legacy schema and row remain intact, and no _new table remains.
			var newTbl int
			_ = st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name = 'detection_sequence_identities_new'`).Scan(&newTbl)
			if newTbl != 0 {
				t.Fatalf("expected no leftover _new table, got %d", newTbl)
			}
			var rowCount int
			if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_sequence_identities`).Scan(&rowCount); err != nil || rowCount != 1 {
				t.Fatalf("expected original row intact after rollback, got count=%d err=%v", rowCount, err)
			}

			if tc.wantRetry {
				if _, err := st.db.ExecContext(ctx, tc.fixSQL); err != nil {
					t.Fatalf("fixSQL failed: %v", err)
				}
				tx2, err := st.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx retry failed: %v", err)
				}
				if err := st.migrateCompactSequenceIdentitiesTx(ctx, tx2); err != nil {
					_ = tx2.Rollback()
					t.Fatalf("retry migration failed: %v", err)
				}
				if err := tx2.Commit(); err != nil {
					t.Fatalf("Commit retry failed: %v", err)
				}
			}
		})
	}
}

func TestCompactRange_MalformedSchemaAndMidMigrationRollback(t *testing.T) {
	ctx := context.Background()

	// 1. Malformed schemas: wrong PK order, missing WITHOUT ROWID, missing column.
	malformedDDLs := []struct {
		name string
		ddl  string
	}{
		{
			name: "wrong_pk_order",
			ddl: `CREATE TABLE detection_sequence_identities (
				device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_no INTEGER NOT NULL, source_event_id TEXT NOT NULL,
				PRIMARY KEY (seq_no, device_id, stream_generation_id)
			) WITHOUT ROWID`,
		},
		{
			name: "missing_without_rowid",
			ddl: `CREATE TABLE detection_sequence_identities (
				device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_no INTEGER NOT NULL, source_event_id TEXT NOT NULL,
				PRIMARY KEY (device_id, stream_generation_id, seq_no)
			)`,
		},
		{
			name: "missing_column",
			ddl: `CREATE TABLE detection_sequence_identities (
				device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_no INTEGER NOT NULL,
				PRIMARY KEY (device_id, stream_generation_id, seq_no)
			) WITHOUT ROWID`,
		},
	}
	for _, mc := range malformedDDLs {
		t.Run(mc.name, func(t *testing.T) {
			st := NewSQLiteStorage(filepath.Join(t.TempDir(), mc.name+".db"), "t1", 50*1024*1024)
			if err := st.Init(ctx); err != nil {
				t.Fatalf("st.Init failed: %v", err)
			}
			defer st.Close()
			if _, err := st.db.ExecContext(ctx, `DROP TABLE detection_sequence_identities; `+mc.ddl); err != nil {
				t.Fatalf("setup malformed ddl failed: %v", err)
			}
			tx, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx failed: %v", err)
			}
			if err := st.migrateCompactSequenceIdentitiesTx(ctx, tx); err == nil {
				_ = tx.Rollback()
				t.Fatalf("expected malformed schema %s to be rejected", mc.name)
			}
			_ = tx.Rollback()
		})
	}

	// 2. Mid-migration failure and rollback + retry.
	st := NewSQLiteStorage(filepath.Join(t.TempDir(), "mid_rb.db"), "t1", 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("st.Init failed: %v", err)
	}
	defer st.Close()
	if _, err := st.db.ExecContext(ctx, `
		DROP TABLE detection_sequence_identities;
		CREATE TABLE detection_sequence_identities (
			device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_no INTEGER NOT NULL, tenant_id TEXT NOT NULL, source_event_id TEXT NOT NULL,
			PRIMARY KEY (device_id, stream_generation_id, seq_no)
		);
		INSERT INTO detection_sequence_ranges (device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition)
		VALUES ('dev-rb', 'gen-rb', 1, 5, 't1', 'PENDING_SCAN');
		INSERT INTO detection_sequence_identities (device_id, stream_generation_id, seq_no, tenant_id, source_event_id)
		VALUES ('dev-rb', 'gen-rb', 2, 't1', 'evt-rb-2');
		CREATE TABLE detection_sequence_identities_new (x INTEGER);
	`); err != nil {
		t.Fatalf("setup mid-migration failure failed: %v", err)
	}
	tx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if err := st.migrateCompactSequenceIdentitiesTx(ctx, tx); err == nil {
		_ = tx.Rollback()
		t.Fatalf("expected mid-migration failure when _new table already exists")
	}
	_ = tx.Rollback()

	// Clear blocker and retry migration.
	if _, err := st.db.ExecContext(ctx, `DROP TABLE detection_sequence_identities_new`); err != nil {
		t.Fatalf("drop blocker failed: %v", err)
	}
	tx2, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx retry failed: %v", err)
	}
	if err := st.migrateCompactSequenceIdentitiesTx(ctx, tx2); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("retry migration failed: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit retry failed: %v", err)
	}
}
