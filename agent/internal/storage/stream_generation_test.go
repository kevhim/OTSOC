package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

func makeStreamTestEvent(eventID, severity, source string) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:       eventID,
		TenantID:      "tenant-stream",
		SiteID:        "site-01",
		AssetID:       "plc-asset-01",
		OccurredAt:    time.Now().UTC(),
		Source:        source,
		Category:      "process",
		Severity:      severity,
		SchemaVersion: events.CurrentSchemaVersion,
	}
}

// Test 1: New database generates a non-empty, CSPRNG UUIDv4 stream_generation_id
// persisted in agent_state and never derived deterministically from device_id.
func TestStorage_StreamGeneration_NewDBGeneratesValidUUID(t *testing.T) {
	ctx := context.Background()
	sharedDeviceID := "shared-device-identity-001"

	initWithFixedDeviceID := func(dir string) (string, string) {
		dbPath := filepath.Join(dir, "agent.db")
		idPath := filepath.Join(dir, "identity.json")
		if err := os.WriteFile(idPath, []byte(fmt.Sprintf(`{"device_id":%q}`, sharedDeviceID)), 0600); err != nil {
			t.Fatal(err)
		}
		s := NewSQLiteStorage(dbPath, idPath, 10*1024*1024)
		if err := s.Init(ctx); err != nil {
			t.Fatalf("Init failed: %v", err)
		}
		defer s.Close()

		devID := s.GetDeviceID()
		genID := s.GetStreamGenerationID()
		parsed, err := uuid.Parse(genID)
		if err != nil {
			t.Fatalf("expected valid UUID stream_generation_id, got %q: %v", genID, err)
		}
		if parsed == uuid.Nil || parsed.Version() != 4 {
			t.Fatalf("expected non-nil UUIDv4 stream_generation_id, got %q (version=%d)", genID, parsed.Version())
		}

		var dbGen string
		if err := s.db.QueryRowContext(ctx, "SELECT stream_generation_id FROM agent_state WHERE id = 1").Scan(&dbGen); err != nil {
			t.Fatalf("query persisted stream_generation_id: %v", err)
		}
		if dbGen != genID {
			t.Fatalf("persisted stream_generation_id %q != accessor %q", dbGen, genID)
		}
		return devID, genID
	}

	dev1, gen1 := initWithFixedDeviceID(t.TempDir())
	dev2, gen2 := initWithFixedDeviceID(t.TempDir())
	if dev1 != sharedDeviceID || dev2 != sharedDeviceID {
		t.Fatalf("expected preserved device_id semantics, got dev1=%q dev2=%q", dev1, dev2)
	}
	if gen1 == gen2 {
		t.Fatalf("stream_generation_id must not be derived deterministically from device_id (%s == %s)", gen1, gen2)
	}
}

// Test 2: Normal restart and WAL recovery preserve stream_generation_id and sequence continuity.
func TestStorage_StreamGeneration_PreservedAcrossRestartAndWALRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "restart.db")

	s1 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	devID := s1.GetDeviceID()
	gen1 := s1.GetStreamGenerationID()

	ev1 := makeStreamTestEvent(uuid.New().String(), "INFO", "collector-a")
	if err := s1.Store(ctx, ev1); err != nil {
		t.Fatalf("store ev1: %v", err)
	}
	if ev1.DeviceID != devID || ev1.StreamGenerationID != gen1 || ev1.SeqNo != 1 {
		t.Fatalf("unexpected ev1 identity: dev=%q gen=%q seq=%d", ev1.DeviceID, ev1.StreamGenerationID, ev1.SeqNo)
	}

	// Simulate WAL uncommitted frames discarded + restart
	tx, err := s1.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = 999 WHERE id = 1")
	_ = tx.Rollback()
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	s2 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if s2.GetDeviceID() != devID {
		t.Fatalf("device_id changed across restart: want %q got %q", devID, s2.GetDeviceID())
	}
	if s2.GetStreamGenerationID() != gen1 {
		t.Fatalf("stream_generation_id changed across restart: want %q got %q", gen1, s2.GetStreamGenerationID())
	}

	ev2 := makeStreamTestEvent(uuid.New().String(), "INFO", "collector-a")
	if err := s2.Store(ctx, ev2); err != nil {
		t.Fatalf("store ev2 after restart: %v", err)
	}
	if ev2.StreamGenerationID != gen1 || ev2.SeqNo != 2 {
		t.Fatalf("expected continued generation %q and seq_no=2, got gen=%q seq=%d", gen1, ev2.StreamGenerationID, ev2.SeqNo)
	}
}

// Test 3: Existing database migration generates and persists generation once, preserves
// active events/sequences, isolates foreign legacy devices, and leaves counters intact.
func TestStorage_StreamGeneration_ExistingDBMigrationOnceAndPreservesEvents(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_upgrade.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE agent_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			device_id TEXT NOT NULL,
			next_seq_no INTEGER NOT NULL DEFAULT 1,
			schema_version TEXT NOT NULL
		);
		CREATE TABLE events (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			seq_no INTEGER NOT NULL,
			severity TEXT NOT NULL,
			payload TEXT NOT NULL,
			state TEXT NOT NULL,
			attempt_count INTEGER DEFAULT 0,
			next_attempt_at DATETIME,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(device_id, seq_no)
		);
		CREATE TABLE dead_letter_queue (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			seq_no INTEGER NOT NULL,
			payload TEXT NOT NULL,
			failure_type TEXT NOT NULL,
			failure_reason TEXT NOT NULL,
			first_seen DATETIME NOT NULL,
			permanently_failed_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		INSERT INTO agent_state (id, device_id, next_seq_no, schema_version) VALUES (1, 'legacy-active-dev', 15, '1.0.0');
	`)
	if err != nil {
		t.Fatal(err)
	}

	activeEv1 := makeStreamTestEvent("11111111-1111-4111-8111-000000000001", "INFO", "sensor")
	activeEv2 := makeStreamTestEvent("11111111-1111-4111-8111-000000000002", "CRITICAL", "sensor")
	foreignEvA := makeStreamTestEvent("22222222-2222-4222-8222-000000000001", "INFO", "sensor")
	foreignEvB := makeStreamTestEvent("33333333-3333-4333-8333-000000000001", "INFO", "sensor")
	for _, row := range []struct {
		ev  *events.CanonicalEvent
		dev string
		seq int64
	}{
		{activeEv1, "legacy-active-dev", 13},
		{activeEv2, "legacy-active-dev", 14},
		{foreignEvA, "historical-foreign-dev-a", 1},
		{foreignEvB, "historical-foreign-dev-b", 1},
	} {
		raw, _ := row.ev.Serialize()
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, ?, ?, 'PENDING')`,
			row.ev.EventID, row.dev, row.seq, row.ev.Severity, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	rawDLQ, _ := activeEv1.Serialize()
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO dead_letter_queue (event_id, device_id, seq_no, payload, failure_type, failure_reason, first_seen)
		VALUES ('dlq-legacy-1', 'legacy-active-dev', 12, ?, 'http_400', 'legacy err', '2026-11-01 00:00:00')
	`, string(rawDLQ)); err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	s1 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatalf("migrating legacy DB failed: %v", err)
	}
	activeGen := s1.GetStreamGenerationID()
	if _, err := uuid.Parse(activeGen); err != nil || activeGen == uuid.Nil.String() {
		t.Fatalf("expected valid migrated stream_generation_id, got %q (%v)", activeGen, err)
	}

	var nextSeq int64
	_ = s1.db.QueryRowContext(ctx, "SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&nextSeq)
	if nextSeq != 15 {
		t.Fatalf("migration must not reset next_seq_no (want 15, got %d)", nextSeq)
	}

	pending, err := s1.GetPendingEvents(ctx, 20)
	if err != nil {
		t.Fatalf("GetPendingEvents after migration: %v", err)
	}
	if len(pending) != 4 {
		t.Fatalf("expected all 4 events preserved, got %d", len(pending))
	}

	byID := make(map[string]*events.CanonicalEvent, len(pending))
	for _, ev := range pending {
		byID[ev.EventID] = ev
	}
	if byID[activeEv1.EventID].StreamGenerationID != activeGen || byID[activeEv1.EventID].DeviceID != "legacy-active-dev" || byID[activeEv1.EventID].SeqNo != 13 {
		t.Fatalf("activeEv1 wrong migrated identity: %+v", byID[activeEv1.EventID])
	}
	if byID[activeEv2.EventID].StreamGenerationID != activeGen || byID[activeEv2.EventID].SeqNo != 14 {
		t.Fatalf("activeEv2 wrong migrated identity: %+v", byID[activeEv2.EventID])
	}
	// Legacy foreign devices must NOT share the active generation OR a single global legacy generation.
	foreignGenA := byID[foreignEvA.EventID].StreamGenerationID
	foreignGenB := byID[foreignEvB.EventID].StreamGenerationID
	if foreignGenA == "" || foreignGenB == "" || foreignGenA == activeGen || foreignGenB == activeGen || foreignGenA == foreignGenB {
		t.Fatalf("legacy foreign devices improperly shared generations: active=%q foreignA=%q foreignB=%q", activeGen, foreignGenA, foreignGenB)
	}

	var dlqGen string
	_ = s1.db.QueryRowContext(ctx, "SELECT stream_generation_id FROM dead_letter_queue WHERE event_id = 'dlq-legacy-1'").Scan(&dlqGen)
	if dlqGen != activeGen {
		t.Fatalf("expected migrated DLQ generation %q, got %q", activeGen, dlqGen)
	}
	_ = s1.Close()

	// Re-open twice: generation & existing rows stay unchanged.
	for i := 0; i < 2; i++ {
		sRepeat := NewSQLiteStorage(dbPath, "", 10*1024*1024)
		if err := sRepeat.Init(ctx); err != nil {
			t.Fatalf("repeat init #%d failed: %v", i+1, err)
		}
		if sRepeat.GetStreamGenerationID() != activeGen {
			t.Fatalf("repeat init #%d mutated generation from %q to %q", i+1, activeGen, sRepeat.GetStreamGenerationID())
		}
		_ = sRepeat.Close()
	}
}

// Test 4: Interrupted and repeated migrations remain idempotent without corrupting events or mutating generation.
func TestStorage_StreamGeneration_InterruptedAndRepeatedMigrationSafe(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "interrupted_migration.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ev1 := makeStreamTestEvent("44444444-4444-4444-8444-000000000001", "INFO", "sensor")
	b1, _ := ev1.Serialize()
	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1, schema_version TEXT NOT NULL);
		CREATE TABLE events (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, attempt_count INTEGER DEFAULT 0, next_attempt_at DATETIME, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(device_id, seq_no));
		CREATE TABLE events_v2 (event_id TEXT PRIMARY KEY); -- stale leftover from an interrupted table rebuild
		INSERT INTO agent_state (id, device_id, next_seq_no, schema_version) VALUES (1, 'dev-interrupt', 2, '1.0.0');
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'dev-interrupt', 1, 'INFO', ?, 'PENDING');
	`, ev1.EventID, string(b1))
	if err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// Interrupt initIdentity commit before completing generation backfill -> must roll back cleanly.
	sFail := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	sFail.testFaultInjectIdentityCommit = func() error {
		return errors.New("simulated power drop during migration")
	}
	if err := sFail.Init(ctx); err == nil {
		t.Fatal("expected injected identity migration fault")
	}

	// Retry Init normally -> recovers from leftover events_v2 and interrupted tx cleanly once.
	sOk := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := sOk.Init(ctx); err != nil {
		t.Fatalf("recovery Init failed: %v", err)
	}
	gen := sOk.GetStreamGenerationID()
	pending, err := sOk.GetPendingEvents(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].EventID != ev1.EventID || pending[0].StreamGenerationID != gen || pending[0].SeqNo != 1 {
		t.Fatalf("unexpected pending state after interrupted migration recovery: err=%v pending=%+v", err, pending)
	}
	// Verify leftover events_v2 staging table was removed and constraint upgraded.
	var stagingCount int
	_ = sOk.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE name = 'events_v2'").Scan(&stagingCount)
	if stagingCount != 0 {
		t.Fatalf("expected events_v2 cleanup, found %d", stagingCount)
	}
	_ = sOk.Close()

	// Idempotent retry on same untouched DB keeps exact same generation and event.
	sAgain := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := sAgain.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sAgain.Close()
	if sAgain.GetStreamGenerationID() != gen {
		t.Fatalf("repeated Init altered generation: want %q got %q", gen, sAgain.GetStreamGenerationID())
	}

	// Verify idempotent Store() retry against migrated legacy event whose payload JSON lacked device/gen fields.
	retryLegacy := makeStreamTestEvent(ev1.EventID, "INFO", "sensor")
	retryLegacy.OccurredAt = ev1.OccurredAt
	if err := sAgain.Store(ctx, retryLegacy); err != nil {
		t.Fatalf("idempotent Store() for migrated legacy event failed: %v", err)
	}
	if retryLegacy.DeviceID != "dev-interrupt" || retryLegacy.StreamGenerationID != gen || retryLegacy.SeqNo != 1 {
		t.Fatalf("idempotent Store() did not preserve migrated stream identity: %+v", retryLegacy)
	}
}

// Test 6: Explicit sequence reset atomically mints a new generation, resets next_seq_no=1,
// preserves existing queued events under their old generation, and rolls back cleanly on commit failure.
func TestStorage_StreamGeneration_ExplicitResetAtomicAndRollbackSafe(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "reset.db")

	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	devID := s.GetDeviceID()
	gen1 := s.GetStreamGenerationID()

	ev1 := makeStreamTestEvent(uuid.New().String(), "INFO", "sensor")
	ev2 := makeStreamTestEvent(uuid.New().String(), "CRITICAL", "sensor")
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	if ev1.SeqNo != 1 || ev2.SeqNo != 2 {
		t.Fatalf("expected seq 1 and 2, got %d and %d", ev1.SeqNo, ev2.SeqNo)
	}

	// 1. Rollback fault must leave old generation and next_seq_no untouched.
	s.testFaultInjectResetCommit = func() error {
		return errors.New("simulated reset commit failure")
	}
	if _, _, err := s.ResetStreamGeneration(ctx, "fault_test"); err == nil {
		t.Fatal("expected ResetStreamGeneration to fail on injected fault")
	}
	s.testFaultInjectResetCommit = nil
	if s.GetStreamGenerationID() != gen1 {
		t.Fatalf("rollback leaked in-memory generation change: got %q want %q", s.GetStreamGenerationID(), gen1)
	}

	// 2. Successful atomic reset rotates generation and resets next_seq_no=1.
	oldGen, gen2, err := s.ResetStreamGeneration(ctx, "operator_clone_recovery")
	if err != nil {
		t.Fatalf("ResetStreamGeneration failed: %v", err)
	}
	if oldGen != gen1 || gen2 == "" || gen2 == gen1 {
		t.Fatalf("invalid generation transition: old=%q (want %q) new=%q", oldGen, gen1, gen2)
	}
	if s.GetStreamGenerationID() != gen2 {
		t.Fatalf("GetStreamGenerationID mismatch: want %q got %q", gen2, s.GetStreamGenerationID())
	}

	var resetCount int64
	var nextSeq int64
	_ = s.db.QueryRowContext(ctx, "SELECT stream_generation_reset_count, next_seq_no FROM agent_state WHERE id = 1").Scan(&resetCount, &nextSeq)
	if resetCount != 1 || nextSeq != 1 {
		t.Fatalf("expected reset_count=1 and next_seq_no=1, got resetCount=%d nextSeq=%d", resetCount, nextSeq)
	}

	// 3. New event commits cleanly at seq_no=1 under gen2 WITHOUT colliding with (devID, gen1, seq_no=1).
	ev3 := makeStreamTestEvent(uuid.New().String(), "INFO", "sensor")
	if err := s.Store(ctx, ev3); err != nil {
		t.Fatalf("store post-reset event failed: %v", err)
	}
	if ev3.DeviceID != devID || ev3.StreamGenerationID != gen2 || ev3.SeqNo != 1 {
		t.Fatalf("post-reset event has wrong identity: dev=%q gen=%q seq=%d", ev3.DeviceID, ev3.StreamGenerationID, ev3.SeqNo)
	}

	// 4. Existing queued events (ev1, ev2) retain gen1 alongside new event ev3 (gen2) in FIFO order.
	pending, err := s.GetPendingEvents(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 3 {
		t.Fatalf("expected 3 pending events across generations, got %d", len(pending))
	}
	if pending[0].EventID != ev1.EventID || pending[0].StreamGenerationID != gen1 || pending[0].SeqNo != 1 ||
		pending[1].EventID != ev2.EventID || pending[1].StreamGenerationID != gen1 || pending[1].SeqNo != 2 ||
		pending[2].EventID != ev3.EventID || pending[2].StreamGenerationID != gen2 || pending[2].SeqNo != 1 {
		t.Fatalf("queued generation identities or ordering altered across reset: %+v", pending)
	}

	// 5. Idempotent Store() retry for pre-reset queued event ev1 still succeeds and keeps gen1.
	retryEv1 := makeStreamTestEvent(ev1.EventID, ev1.Severity, ev1.Source)
	retryEv1.OccurredAt = ev1.OccurredAt
	if err := s.Store(ctx, retryEv1); err != nil {
		t.Fatalf("idempotent retry of pre-reset event after generation reset failed: %v", err)
	}
	if retryEv1.StreamGenerationID != gen1 || retryEv1.SeqNo != 1 {
		t.Fatalf("idempotent retry altered pre-reset generation: got gen=%q seq=%d want gen=%q seq=1",
			retryEv1.StreamGenerationID, retryEv1.SeqNo, gen1)
	}

	// 6. Moving a pre-reset queued event (ev2) to DLQ must record gen1, NOT active gen2.
	if err := s.MoveToDLQ(ctx, pending[1], "http_400", "test rejection"); err != nil {
		t.Fatalf("MoveToDLQ for pre-reset event failed: %v", err)
	}
	var dlqGen string
	_ = s.db.QueryRowContext(ctx, "SELECT stream_generation_id FROM dead_letter_queue WHERE event_id = ?", ev2.EventID).Scan(&dlqGen)
	if dlqGen != gen1 {
		t.Fatalf("expected DLQ entry to preserve original generation %q, got %q", gen1, dlqGen)
	}
}

// Recreating SQLite DB while keeping identical identity.json device_id must establish a fresh generation.
func TestStorage_StreamGeneration_RecreatedDBWithSameIdentityGetsNewGeneration(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "agent.db")
	idPath := filepath.Join(tmpDir, "identity.json")
	fixedDev := "reprovisioned-edge-01"

	_ = os.WriteFile(idPath, []byte(fmt.Sprintf(`{"device_id":%q}`, fixedDev)), 0600)
	s1 := NewSQLiteStorage(dbPath, idPath, 10*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	gen1 := s1.GetStreamGenerationID()
	ev := makeStreamTestEvent(uuid.New().String(), "INFO", "sensor")
	if err := s1.Store(ctx, ev); err != nil {
		t.Fatal(err)
	}
	_ = s1.Close()

	// Wipe agent.db (or simulate degradeStorage DB recreation) and reprovision with identical identity.json.
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	_ = os.WriteFile(idPath, []byte(fmt.Sprintf(`{"device_id":%q}`, fixedDev)), 0600)

	s2 := NewSQLiteStorage(dbPath, idPath, 10*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if s2.GetDeviceID() != fixedDev {
		t.Fatalf("expected reused device_id %q, got %q", fixedDev, s2.GetDeviceID())
	}
	gen2 := s2.GetStreamGenerationID()
	if gen2 == "" || gen2 == gen1 {
		t.Fatalf("recreated DB reusing device_id must establish a fresh stream_generation_id (old=%q new=%q)", gen1, gen2)
	}
	if !strings.EqualFold(s2.GetDeviceID(), fixedDev) {
		t.Fatal("unexpected device mismatch")
	}
}
