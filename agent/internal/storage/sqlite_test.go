package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/pkg/events"
)

func TestStorage_InitAndMigration(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	identityPath := filepath.Join(tmpDir, "identity.json")

	// Write mock identity.json
	os.WriteFile(identityPath, []byte(`{"device_id":"migrated-id"}`), 0600)

	s := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	err := s.Init(context.Background())
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	if s.GetDeviceID() != "migrated-id" {
		t.Errorf("Expected migrated-id, got %s", s.GetDeviceID())
	}

	// Ensure identity file deleted
	if _, err := os.Stat(identityPath); !os.IsNotExist(err) {
		t.Errorf("identity file should be deleted")
	}
}

func TestStorage_StoreIdempotency(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", int64(1024*1024*10))
	s.Init(context.Background())
	defer s.Close()

	ev := &events.CanonicalEvent{
		EventID:  "idempotent-id-1",
		Severity: "INFO",
		Source:   "test1",
	}

	err := s.Store(context.Background(), ev)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if ev.EventID != "idempotent-id-1" {
		t.Errorf("EventID should be preserved")
	}
	if ev.SeqNo != 1 {
		t.Errorf("SeqNo should be 1, got %d", ev.SeqNo)
	}

	// Try inserting same event_id
	err = s.Store(context.Background(), ev)
	if err != nil {
		t.Fatalf("Idempotent store failed: %v", err)
	}

	// Verify seq_no didn't increment
	var nextSeq int
	if err := s.db.QueryRow("SELECT next_seq_no FROM agent_state WHERE id=1").Scan(&nextSeq); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if nextSeq != 2 {
		t.Errorf("SeqNo should not have incremented, is %d", nextSeq)
	}
}

func TestStorage_DiskQuotaEnforcement(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	// Small quota to trigger prune quickly
	s := NewSQLiteStorage(dbPath, "", int64(50000))
	s.Init(context.Background())
	defer s.Close()

	for i := 0; i < 100; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("debug-%d", i),
			Severity: "DEBUG",
			Source:   "large payload to trigger quota 0000000000000000000000000000000",
		}
		s.Store(context.Background(), ev)
	}

	critEv := &events.CanonicalEvent{
		EventID:  "critical-1",
		Severity: "CRITICAL",
		Source:   "critical event",
	}
	err := s.Store(context.Background(), critEv)
	if err != nil {
		t.Fatalf("Critical store failed: %v", err)
	}

	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE severity = 'CRITICAL'").Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 1 {
		t.Errorf("Critical event missing")
	}

	var debugCount int
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE severity = 'DEBUG'").Scan(&debugCount); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if debugCount == 100 {
		t.Errorf("Debug events should have been pruned")
	}
}

func TestStorage_CorruptDB(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")

	// Create corrupt DB
	os.WriteFile(dbPath, []byte("NOT A SQLITE DB FILE"), 0600)

	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	err := s.Init(context.Background())
	if err == nil {
		t.Fatalf("Init should fail on corrupt DB")
	}

	if err.Error()[:16] != "DEGRADED_STORAGE" {
		t.Errorf("Expected DEGRADED_STORAGE error, got: %v", err)
	}

	matches, _ := filepath.Glob(dbPath + ".corrupt.*")
	if len(matches) == 0 {
		t.Errorf("Corrupt DB should be backed up")
	}
}

func TestStorage_DLQIdempotency(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	ev := &events.CanonicalEvent{
		EventID:  "test-id",
		SeqNo:    1,
		Severity: "INFO",
	}
	s.Store(context.Background(), ev)

	err := s.MoveToDLQ(context.Background(), ev, "http_400", "bad request")
	if err != nil {
		t.Fatalf("MoveToDLQ failed: %v", err)
	}

	err = s.MoveToDLQ(context.Background(), ev, "http_400", "bad request")
	if err != nil {
		t.Fatalf("Idempotent MoveToDLQ failed: %v", err)
	}

	// Verify exactly 1 DLQ row
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM dead_letter_queue WHERE event_id = ?", ev.EventID).Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected 1 DLQ row, got %d", count)
	}

	// Verify events table has no row
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE event_id = ?", ev.EventID).Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 0 {
		t.Errorf("Expected 0 events row, got %d", count)
	}

	// Try DLQ with different payload
	evDiff := &events.CanonicalEvent{
		EventID:  ev.EventID,
		SeqNo:    ev.SeqNo,
		Severity: "CRITICAL",
	}
	err = s.MoveToDLQ(context.Background(), evDiff, "http_400", "bad request")
	if err == nil {
		t.Fatalf("MoveToDLQ with different payload should fail with integrity error")
	}
}

func TestStorage_MaintenanceLifecycle(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	err := s.Init(context.Background())
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	// Close should stop the maintenance goroutine cleanly
	err = s.Close()
	if err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Give it a moment to panic if there was a WaitGroup issue
}

func TestStorage_CorruptPayloadDLQMove(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	// Insert raw corrupt payload directly into events
	_, err := s.db.Exec(`
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state)
		VALUES ('corrupt-1', 'dev-1', 1, 'INFO', '{invalid-json', 'PENDING')
	`)
	if err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	// Calling GetPendingEvents should detect deserialization error and move it to DLQ
	_, err = s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}

	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM dead_letter_queue WHERE event_id = 'corrupt-1'").Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected 1 DLQ row for corrupt payload, got %d", count)
	}

	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE event_id = 'corrupt-1'").Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 0 {
		t.Errorf("Expected 0 events row after DLQ move, got %d", count)
	}
}

func TestStorage_CorruptPayloadDLQMoveError(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	// Insert raw corrupt payload directly into events
	_, err := s.db.Exec(`
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state)
		VALUES ('corrupt-1', 'dev-1', 1, 'INFO', '{invalid-json', 'PENDING')
	`)
	if err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	// Drop DLQ table to force moveRawToDLQLocked to fail
	_, err = s.db.Exec(`DROP TABLE dead_letter_queue`)
	if err != nil {
		t.Fatalf("Drop failed: %v", err)
	}

	// Calling GetPendingEvents should fail and return error
	_, err = s.GetPendingEvents(context.Background(), 10)
	if err == nil {
		t.Fatalf("GetPendingEvents should fail when DLQ move fails")
	}

	// Event should remain in events table
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM events WHERE event_id = 'corrupt-1'").Scan(&count); err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected 1 events row to remain, got %d", count)
	}
}

func TestStorage_LegacyIdentityCleanupFailureIgnored(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	identityPath := filepath.Join(tmpDir, "identity.json")

	// Write valid legacy identity
	os.WriteFile(identityPath, []byte(`{"device_id":"legacy-dev-1"}`), 0600)

	s1 := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	err := s1.Init(context.Background())
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Recreate the identity file to simulate failure to delete
	os.WriteFile(identityPath, []byte(`{"device_id":"legacy-dev-1"}`), 0600)

	// Close and recreate DB
	s1.Close()

	s2 := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	err = s2.Init(context.Background())
	if err != nil {
		t.Fatalf("Init 2 failed: %v", err)
	}
	defer s2.Close()

	if s2.GetDeviceID() != "legacy-dev-1" {
		t.Errorf("Expected device ID 'legacy-dev-1', got '%s'", s2.GetDeviceID())
	}
}

func TestStorage_IdentityCorruption(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	identityPath := filepath.Join(tmpDir, "identity.json")

	// Write corrupt identity.json
	os.WriteFile(identityPath, []byte(`{corrupt_json`), 0600)

	s := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	err := s.Init(context.Background())
	if err == nil {
		t.Fatalf("Init should fail on corrupt identity.json")
	}
}

func TestStorage_IntegrityAndSequenceRollback(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	ev1 := &events.CanonicalEvent{
		EventID:  "shared-id",
		Severity: "INFO",
		Source:   "payload1",
	}

	err := s.Store(context.Background(), ev1)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if ev1.SeqNo != 1 {
		t.Errorf("Expected SeqNo 1, got %d", ev1.SeqNo)
	}

	// Try to insert same ID but different payload
	ev2 := &events.CanonicalEvent{
		EventID:  "shared-id",
		Severity: "INFO",
		Source:   "payload2",
	}
	err = s.Store(context.Background(), ev2)
	if err == nil {
		t.Fatalf("Store should fail with integrity error")
	}

	// Next event should get SeqNo 2 (no sequence leak)
	ev3 := &events.CanonicalEvent{
		EventID:  "unique-id-3",
		Severity: "INFO",
		Source:   "payload3",
	}
	err = s.Store(context.Background(), ev3)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if ev3.SeqNo != 2 {
		t.Errorf("Expected SeqNo 2, got %d", ev3.SeqNo)
	}
}

func TestStorage_EventIDOwnership(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	// 1. Missing EventID fails
	evEmpty := &events.CanonicalEvent{
		Severity: "INFO",
		Source:   "test1",
	}
	err := s.Store(context.Background(), evEmpty)
	if err == nil {
		t.Fatalf("Store should fail if EventID is empty")
	}
	if !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Errorf("Expected ErrStoreFailedBeforeCommit for missing EventID, got %v", err)
	}

	// 2. Existing EventID survives unchanged
	originalID := "fixed-event-id-1234"
	evWithID := &events.CanonicalEvent{
		EventID:  originalID,
		Severity: "INFO",
		Source:   "test2",
	}
	err = s.Store(context.Background(), evWithID)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if evWithID.EventID != originalID {
		t.Errorf("EventID mutated during Store. Expected %s, got %s", originalID, evWithID.EventID)
	}

	// 3. Retry preserves EventID (Idempotency)
	err = s.Store(context.Background(), evWithID)
	if err != nil {
		t.Fatalf("Idempotent Store failed: %v", err)
	}
	if evWithID.EventID != originalID {
		t.Errorf("EventID mutated during idempotent Store")
	}
}

func TestStore_UncertainOutcome(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	ev := &events.CanonicalEvent{
		EventID:  "uncertain-test-1",
		Severity: "INFO",
		Source:   "uncertain",
	}

	// Inject fault to simulate uncertain commit outcome
	faultCount := 0
	s.testFaultInjectCommit = func() error {
		faultCount++
		if faultCount == 1 {
			// Fail the first commit to simulate ambiguity
			return errors.New("simulated I/O error during commit")
		}
		// Second attempt succeeds
		return nil
	}

	// 1st attempt should fail with ErrStoreUncertain
	err := s.Store(context.Background(), ev)
	if err == nil {
		t.Fatalf("Expected Store to fail due to injected fault")
	}
	if !errors.Is(err, ErrStoreUncertain) {
		t.Errorf("Expected ErrStoreUncertain, got %v", err)
	}

	// 2nd attempt (Retry) should succeed
	err = s.Store(context.Background(), ev)
	if err != nil {
		t.Fatalf("Expected retry to succeed, got %v", err)
	}

	if faultCount != 2 {
		t.Errorf("Expected test fault hook to be called twice, got %d", faultCount)
	}

	// Verify exactly one durable record was created despite the uncertain outcome and retry
	var count int
	s.db.QueryRow("SELECT count(*) FROM events WHERE event_id = ?", ev.EventID).Scan(&count)
	if count != 1 {
		t.Errorf("Expected exactly 1 durable event, got %d", count)
	}
}

func TestStore_EventIDPreservation(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	originalID := "exact-preservation-123"
	ev := &events.CanonicalEvent{
		EventID:  originalID,
		Severity: "INFO",
		Source:   "preservation",
	}

	err := s.Store(context.Background(), ev)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}

	retrieved, err := s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}
	if len(retrieved) != 1 {
		t.Fatalf("Expected 1 pending event, got %d", len(retrieved))
	}
	if retrieved[0].EventID != originalID {
		t.Errorf("EventID modified during retrieval. Expected %s, got %s", originalID, retrieved[0].EventID)
	}
}

func TestStore_ErrorWrapping_PreservesUnderlyingCause(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	s.Init(context.Background())
	defer s.Close()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	ev := &events.CanonicalEvent{
		EventID:  "canceled-test-1",
		Severity: "INFO",
		Source:   "cancellation",
	}

	err := s.Store(canceledCtx, ev)
	if err == nil {
		t.Fatalf("Expected Store to fail on canceled context")
	}

	// Invariant from Section 4:
	// errors.Is(err, ErrStoreFailedBeforeCommit) must be true
	// AND errors.Is(err, context.Canceled) must also be true
	if !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Errorf("Expected errors.Is(err, ErrStoreFailedBeforeCommit) to be true, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Expected errors.Is(err, context.Canceled) to be true, got %v", err)
	}
}

func TestStorage_RetryTimestamp_UTCAndMigration(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	// 1. Store a test event
	ev := &events.CanonicalEvent{
		EventID:  "retry-ev-1",
		Severity: "INFO",
		Source:   "test-retry",
	}
	if err := s.Store(context.Background(), ev); err != nil {
		t.Fatalf("Store failed: %v", err)
	}

	// 2. Simulate legacy timestamp writes:
	// 2a. Legacy timestamp with positive offset (+0530) and monotonic suffix
	legacyTS := "2026-09-07 00:26:53.3862089 +0530 IST m=+10.022039201"
	_, err := s.db.Exec("UPDATE events SET next_attempt_at = ? WHERE event_id = ?", legacyTS, ev.EventID)
	if err != nil {
		t.Fatalf("Failed to write legacy timestamp: %v", err)
	}

	// 2b. Legacy timestamp with negative offset (-0400)
	evNeg := &events.CanonicalEvent{
		EventID:  "retry-ev-neg",
		Severity: "INFO",
		Source:   "test-retry-neg",
	}
	if err := s.Store(context.Background(), evNeg); err != nil {
		t.Fatalf("Store evNeg failed: %v", err)
	}
	legacyNegTS := "2026-09-06 14:56:53 -0400 EDT m=+5.123"
	if _, err := s.db.Exec("UPDATE events SET next_attempt_at = ? WHERE event_id = ?", legacyNegTS, evNeg.EventID); err != nil {
		t.Fatalf("Failed to write legacy negative offset: %v", err)
	}

	// 2c. Malformed unparseable timestamp
	evBad := &events.CanonicalEvent{
		EventID:  "retry-ev-bad",
		Severity: "INFO",
		Source:   "test-retry-bad",
	}
	if err := s.Store(context.Background(), evBad); err != nil {
		t.Fatalf("Store evBad failed: %v", err)
	}
	if _, err := s.db.Exec("UPDATE events SET next_attempt_at = 'garbage-unparseable-date' WHERE event_id = ?", evBad.EventID); err != nil {
		t.Fatalf("Failed to write malformed timestamp: %v", err)
	}

	// 3. Run migration
	if err := s.migrateRetryTimestamps(context.Background()); err != nil {
		t.Fatalf("migrateRetryTimestamps failed: %v", err)
	}

	// 3a. Verify +0530 migrated correctly
	var migratedTS string
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", ev.EventID).Scan(&migratedTS); err != nil {
		t.Fatalf("Failed to read migrated timestamp: %v", err)
	}

	tParsed, ok := parseRetryTimestamp(migratedTS)
	if !ok {
		t.Fatalf("Failed to parse migrated timestamp '%s'", migratedTS)
	}
	expectedInstant := time.Date(2026, 9, 6, 18, 56, 53, 0, time.UTC)
	if !tParsed.Equal(expectedInstant) {
		t.Errorf("Expected migrated instant %v, got %v", expectedInstant, tParsed)
	}

	// 3b. Verify -0400 migrated to exact same instant
	var migratedNegTS string
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", evNeg.EventID).Scan(&migratedNegTS); err != nil {
		t.Fatalf("Failed to read migrated negative timestamp: %v", err)
	}
	tNegParsed, ok := parseRetryTimestamp(migratedNegTS)
	if !ok || !tNegParsed.Equal(expectedInstant) {
		t.Errorf("Expected negative offset migrated to %v, got %v (raw: %s)", expectedInstant, tNegParsed, migratedNegTS)
	}

	// 3c. Verify malformed row was migrated to immediate eligibility (in past)
	var migratedBadTS string
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", evBad.EventID).Scan(&migratedBadTS); err != nil {
		t.Fatalf("Failed to read migrated malformed timestamp: %v", err)
	}
	tBadParsed, ok := parseRetryTimestamp(migratedBadTS)
	if !ok || !tBadParsed.Before(time.Now().UTC()) {
		t.Errorf("Expected malformed timestamp to be migrated to past time, got %v", tBadParsed)
	}

	// 3d. Verify idempotency of migration: running migration again produces no errors and leaves rows valid
	if err := s.migrateRetryTimestamps(context.Background()); err != nil {
		t.Fatalf("Second run of migrateRetryTimestamps failed: %v", err)
	}

	// Verify all 3 events are now eligible in GetPendingEvents
	pending, err := s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}
	if len(pending) != 3 {
		t.Errorf("Expected 3 immediately eligible events after migration, found %d", len(pending))
	}

	// 4. Test MarkFailed produces canonical UTC timestamp
	ev2 := &events.CanonicalEvent{
		EventID:  "retry-ev-2",
		Severity: "INFO",
		Source:   "test-retry-2",
	}
	if err := s.Store(context.Background(), ev2); err != nil {
		t.Fatalf("Store ev2 failed: %v", err)
	}

	if err := s.MarkFailed(context.Background(), ev2.EventID, 60, errors.New("temporary error")); err != nil {
		t.Fatalf("MarkFailed failed: %v", err)
	}

	var markedTS string
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", ev2.EventID).Scan(&markedTS); err != nil {
		t.Fatalf("Failed to read marked timestamp: %v", err)
	}

	tMarked, ok := parseRetryTimestamp(markedTS)
	if !ok {
		t.Fatalf("Failed to parse marked timestamp '%s'", markedTS)
	}
	// Marked time must be approx 60 seconds in the future
	if time.Until(tMarked) < 30*time.Second || time.Until(tMarked) > 90*time.Second {
		t.Errorf("Marked timestamp %v is not approximately 60s in the future", tMarked)
	}
}

func TestStorage_RetryArithmetic_BoundedOverflow(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	ev := &events.CanonicalEvent{
		EventID:  "overflow-retry-1",
		Severity: "INFO",
		Source:   "overflow-test",
	}
	if err := s.Store(context.Background(), ev); err != nil {
		t.Fatalf("Store failed: %v", err)
	}

	// Set extreme attempt_count that would overflow 1 << attemptCount (e.g. 65)
	_, err := s.db.Exec("UPDATE events SET attempt_count = 65 WHERE event_id = ?", ev.EventID)
	if err != nil {
		t.Fatalf("Setup attempt_count failed: %v", err)
	}

	// Must not panic or produce negative/overflow duration
	if err := s.MarkFailed(context.Background(), ev.EventID, 0, errors.New("timeout")); err != nil {
		t.Fatalf("MarkFailed failed on high attemptCount: %v", err)
	}

	var attemptCount int
	var nextAttemptAt string
	if err := s.db.QueryRow("SELECT attempt_count, next_attempt_at FROM events WHERE event_id = ?", ev.EventID).Scan(&attemptCount, &nextAttemptAt); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if attemptCount != 66 {
		t.Errorf("Expected attempt_count 66, got %d", attemptCount)
	}
	tNext, ok := parseRetryTimestamp(nextAttemptAt)
	if !ok {
		t.Fatalf("Expected valid timestamp, got '%s'", nextAttemptAt)
	}
	// For saturated backoff (3600s + max 10s jitter), delay should be bounded around 1 hour
	delay := time.Until(tNext)
	if delay < 3500*time.Second || delay > 3700*time.Second {
		t.Errorf("Expected delay near 3600s, got %v", delay)
	}

	// Test extreme retryAfter (e.g. 999999999 seconds); bounded to maxRetryAfterSeconds (86400s)
	if err := s.MarkFailed(context.Background(), ev.EventID, 999999999, errors.New("server retry-after")); err != nil {
		t.Fatalf("MarkFailed failed on extreme retryAfter: %v", err)
	}
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", ev.EventID).Scan(&nextAttemptAt); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	tAfter, _ := parseRetryTimestamp(nextAttemptAt)
	afterDelay := time.Until(tAfter)
	if afterDelay > 86500*time.Second || afterDelay < 86300*time.Second {
		t.Errorf("Expected retryAfter bounded near 86400s, got %v", afterDelay)
	}
}

func TestStorage_IdempotencyBeforeQuotaPruning(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	// Sizable initial quota for setup
	s := NewSQLiteStorage(dbPath, "", 500*1024)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	// 1. Store a low-priority DEBUG event
	debugEv := &events.CanonicalEvent{
		EventID:  "debug-ev-1",
		Severity: "DEBUG",
		Source:   "debug-source",
		Metadata: map[string]interface{}{"data": "important diagnostic data"},
	}
	if err := s.Store(context.Background(), debugEv); err != nil {
		t.Fatalf("Store debugEv failed: %v", err)
	}

	// 2. Store a high-priority event
	critEv := &events.CanonicalEvent{
		EventID:  "crit-ev-1",
		Severity: "CRITICAL",
		Source:   "crit-source",
		Metadata: map[string]interface{}{"alert": "something critical"},
	}
	if err := s.Store(context.Background(), critEv); err != nil {
		t.Fatalf("Store critEv failed: %v", err)
	}

	// Artificially restrict quota to trigger extreme pressure for any new writes
	s.quotaBytes = 1000

	// 3. Retry storing critEv (idempotent duplicate) under high storage pressure
	// Under F05 fix: idempotency check must succeed immediately without triggering
	// enforceQuota or deleting the debug event.
	if err := s.Store(context.Background(), critEv); err != nil {
		t.Fatalf("Idempotent Store failed: %v", err)
	}

	// Assert debug event was NOT pruned!
	var debugCount int
	s.db.QueryRow("SELECT COUNT(*) FROM events WHERE event_id = 'debug-ev-1'").Scan(&debugCount)
	if debugCount != 1 {
		t.Errorf("DEBUG event was pruned during an idempotent retry! Expected 1, got %d", debugCount)
	}
}

func TestStorage_IdentityStabilityAcrossRestarts(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	identityPath := filepath.Join(tmpDir, "identity.json")

	// 1. Initial run: legacy bootstrap file exists
	initialUUID := "original-device-uuid-1111"
	if err := os.WriteFile(identityPath, []byte(fmt.Sprintf(`{"device_id":"%s"}`, initialUUID)), 0600); err != nil {
		t.Fatalf("Failed to create mock identity file: %v", err)
	}

	// First initialization
	s1 := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	if err := s1.Init(context.Background()); err != nil {
		t.Fatalf("s1.Init failed: %v", err)
	}
	id1 := s1.GetDeviceID()
	if id1 != initialUUID {
		t.Fatalf("Expected s1 device ID '%s', got '%s'", initialUUID, id1)
	}
	s1.Close()

	// Verify identity.json was unlinked after migration
	if _, err := os.Stat(identityPath); !os.IsNotExist(err) {
		t.Fatalf("Expected identity.json to be removed after migration")
	}

	// 2. Second run (restart): identity.json does NOT exist
	s2 := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	if err := s2.Init(context.Background()); err != nil {
		t.Fatalf("s2.Init failed on restart: %v", err)
	}
	id2 := s2.GetDeviceID()
	if id2 != initialUUID {
		t.Fatalf("Identity drifted on restart! Expected '%s', got '%s'", initialUUID, id2)
	}
	s2.Close()

	// 3. Third run (repeated restart)
	s3 := NewSQLiteStorage(dbPath, identityPath, 1024*1024*10)
	if err := s3.Init(context.Background()); err != nil {
		t.Fatalf("s3.Init failed on 3rd start: %v", err)
	}
	id3 := s3.GetDeviceID()
	if id3 != initialUUID {
		t.Fatalf("Identity drifted on 3rd run! Expected '%s', got '%s'", initialUUID, id3)
	}
	s3.Close()
}

func TestStorage_RetryEligibility_DeterministicClock(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	// 1. Establish simulated clock seam at 23:59:30 UTC (near UTC midnight boundary)
	var mu sync.Mutex
	simTime := time.Date(2026, 11, 1, 23, 59, 30, 0, time.UTC)
	s.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return simTime
	})

	ev := &events.CanonicalEvent{
		EventID:  "retry-clock-1",
		Severity: "INFO",
		Source:   "clock-test",
	}
	if err := s.Store(context.Background(), ev); err != nil {
		t.Fatalf("Store failed: %v", err)
	}

	// 2. Mark failed with 45s Retry-After -> deadline is 2026-11-02 00:00:15 UTC (crosses midnight)
	if err := s.MarkFailed(context.Background(), ev.EventID, 45, errors.New("rate-limited")); err != nil {
		t.Fatalf("MarkFailed failed: %v", err)
	}

	// Verify formatted string in SQLite crossed date boundary to 2026-11-02
	var rawDeadline string
	if err := s.db.QueryRow("SELECT next_attempt_at FROM events WHERE event_id = ?", ev.EventID).Scan(&rawDeadline); err != nil {
		t.Fatalf("Failed to scan next_attempt_at: %v", err)
	}
	tDead, ok := parseRetryTimestamp(rawDeadline)
	if !ok || tDead.UTC().Format("2006-01-02 15:04:05") != "2026-11-02 00:00:15" {
		t.Fatalf("Expected parsed next_attempt_at '2026-11-02 00:00:15', got raw '%s'", rawDeadline)
	}

	// 3. Ineligible before deadline: at 23:59:30, 0 pending events returned
	pending, err := s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("Expected 0 pending events before deadline, got %d", len(pending))
	}

	// Advance time to 2026-11-02 00:00:10 UTC (still before deadline by 5s)
	mu.Lock()
	simTime = time.Date(2026, 11, 2, 0, 0, 10, 0, time.UTC)
	mu.Unlock()

	pending, err = s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("Expected 0 pending events at T-5s before deadline, got %d", len(pending))
	}

	// 4. Eligible at/after deadline: advance clock to exactly 2026-11-02 00:00:15 UTC
	mu.Lock()
	simTime = time.Date(2026, 11, 2, 0, 0, 15, 0, time.UTC)
	mu.Unlock()

	pending, err = s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed: %v", err)
	}
	if len(pending) != 1 || pending[0].EventID != ev.EventID {
		t.Fatalf("Expected 1 pending event eligible at deadline, got %d", len(pending))
	}

	// 5. Non-UTC timezone behavior: clock in non-UTC timezone (+05:30)
	// 2026-11-02 05:30:15 IST == 2026-11-02 00:00:15 UTC
	istZone := time.FixedZone("IST", 5*3600+1800)
	mu.Lock()
	simTime = time.Date(2026, 11, 2, 5, 30, 15, 0, istZone)
	mu.Unlock()

	pending, err = s.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents failed with non-UTC clock: %v", err)
	}
	if len(pending) != 1 {
		t.Fatalf("Expected event eligible when clock is in non-UTC timezone representing >= deadline, got %d", len(pending))
	}

	// 6. Database reopen preserves scheduling
	s.Close()

	sReopened := NewSQLiteStorage(dbPath, "", 1024*1024*10)
	if err := sReopened.Init(context.Background()); err != nil {
		t.Fatalf("Reopen init failed: %v", err)
	}
	defer sReopened.Close()

	// Before deadline on reopened DB -> 0
	sReopened.SetClock(func() time.Time {
		return time.Date(2026, 11, 2, 0, 0, 14, 0, time.UTC)
	})
	pending, err = sReopened.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents on reopen failed: %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("Reopened DB should not return event before deadline, got %d", len(pending))
	}

	// After deadline on reopened DB -> 1
	sReopened.SetClock(func() time.Time {
		return time.Date(2026, 11, 2, 0, 0, 16, 0, time.UTC)
	})
	pending, err = sReopened.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents on reopen failed: %v", err)
	}
	if len(pending) != 1 {
		t.Errorf("Reopened DB should return event after deadline, got %d", len(pending))
	}
}

func TestStorage_IdempotencyDLQ_IntegrityAndPressureContract(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	s := NewSQLiteStorage(dbPath, "", 500*1024)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	// 1. Store a diagnostic event that should be preserved
	diagEv := &events.CanonicalEvent{
		EventID:  "diag-ev-preserve",
		Severity: "DEBUG",
		Source:   "diag",
		Metadata: map[string]interface{}{"note": "must not be pruned"},
	}
	if err := s.Store(context.Background(), diagEv); err != nil {
		t.Fatalf("Store diagEv failed: %v", err)
	}

	// 2. Store event that will be moved to DLQ
	dlqEv := &events.CanonicalEvent{
		EventID:  "dlq-ev-1",
		Severity: "CRITICAL",
		Source:   "test-source",
		Metadata: map[string]interface{}{"payload": "original-dlq-payload"},
	}
	if err := s.Store(context.Background(), dlqEv); err != nil {
		t.Fatalf("Store dlqEv failed: %v", err)
	}
	dlqSeq := dlqEv.SeqNo

	// Move dlqEv to DLQ
	if err := s.MoveToDLQ(context.Background(), dlqEv, "POISON_PILL", "serialization error"); err != nil {
		t.Fatalf("MoveToDLQ failed: %v", err)
	}

	// Verify dlqEv is in dead_letter_queue
	var dlqCount int
	s.db.QueryRow("SELECT COUNT(*) FROM dead_letter_queue WHERE event_id = ?", dlqEv.EventID).Scan(&dlqCount)
	if dlqCount != 1 {
		t.Fatalf("Expected 1 entry in dead_letter_queue, got %d", dlqCount)
	}

	// 3. Artificially restrict quota to trigger extreme pressure for any new writes
	s.quotaBytes = 1000

	// 4. Retry storing dlqEv with IDENTICAL payload
	// Must succeed without pruning, counter changes, or sequence allocation
	var seqBefore int64
	s.db.QueryRow("SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&seqBefore)

	retryIdentical := &events.CanonicalEvent{
		EventID:  "dlq-ev-1",
		Severity: "CRITICAL",
		Source:   "test-source",
		Metadata: map[string]interface{}{"payload": "original-dlq-payload"},
	}
	if err := s.Store(context.Background(), retryIdentical); err != nil {
		t.Fatalf("Idempotent Store for DLQ event failed: %v", err)
	}
	if retryIdentical.SeqNo != dlqSeq {
		t.Errorf("Expected SeqNo to match original %d, got %d", dlqSeq, retryIdentical.SeqNo)
	}

	var seqAfter int64
	s.db.QueryRow("SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&seqAfter)
	if seqAfter != seqBefore {
		t.Errorf("next_seq_no incremented during idempotent DLQ retry: before=%d, after=%d", seqBefore, seqAfter)
	}

	// Diagnostic event must NOT be pruned
	var diagCount int
	s.db.QueryRow("SELECT COUNT(*) FROM events WHERE event_id = 'diag-ev-preserve'").Scan(&diagCount)
	if diagCount != 1 {
		t.Errorf("Diagnostic event was pruned during idempotent DLQ retry!")
	}

	// 5. Retry storing dlqEv with CONFLICTING payload
	// Must return integrity error without deleting DLQ evidence or pruning
	retryConflicting := &events.CanonicalEvent{
		EventID:  "dlq-ev-1",
		Severity: "CRITICAL",
		Source:   "test-source",
		Metadata: map[string]interface{}{"payload": "TAMPERED-payload"},
	}
	err := s.Store(context.Background(), retryConflicting)
	if err == nil {
		t.Fatalf("Expected integrity error on conflicting DLQ retry, got nil")
	}

	// DLQ evidence must remain intact
	var dlqPayload string
	if err := s.db.QueryRow("SELECT payload FROM dead_letter_queue WHERE event_id = ?", dlqEv.EventID).Scan(&dlqPayload); err != nil {
		t.Fatalf("DLQ evidence missing after conflicting retry: %v", err)
	}
	origPayload, _ := dlqEv.Serialize()
	if dlqPayload != string(origPayload) {
		t.Errorf("DLQ payload was altered! Expected '%s', got '%s'", string(origPayload), dlqPayload)
	}
}

func TestStorage_ScanStatus_CountsTowardTotalSizeAndSurvivesEventPruningAndRemoval(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "scan_status_quota.db")
	// 1 MiB soft quota (safely above baseline WAL overhead on Windows/Linux)
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	ctx := context.Background()
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer s.Close()

	// 1. Insert 20 INFO events so quota pruning has candidates
	for i := 0; i < 20; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("ev-info-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": strings.Repeat("x", 1500)},
		}
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("Store INFO event %d failed: %v", i, err)
		}
	}

	// Remove first event as if forwarded; verify its scan status survives RemoveEvent
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, scan_status,
			total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms
		) VALUES ('st-000', 'ev-info-000', 'tenant-1', 'COMPLETE_NO_FINDINGS', 1, 1, 0, 0, 0, '[]', '[]', 2);
	`)
	if err != nil {
		t.Fatalf("failed to insert initial scan status row: %v", err)
	}
	if err := s.RemoveEvent(ctx, "ev-info-000"); err != nil {
		t.Fatalf("RemoveEvent failed: %v", err)
	}
	var stCountAfterRemove int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM detection_scan_status WHERE source_event_id = 'ev-info-000'").Scan(&stCountAfterRemove); err != nil {
		t.Fatal(err)
	}
	if stCountAfterRemove != 1 {
		t.Fatalf("expected scan status row to survive RemoveEvent, got %d", stCountAfterRemove)
	}

	// 2. Populate detection_scan_status directly (bypassing Store/enforceQuota) until total size exceeds 1 MiB
	const extraStatusRows = 1200
	errBlob := fmt.Sprintf(`["%s"]`, strings.Repeat("E", 1024))
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, scan_status,
			total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms
		) VALUES (?, ?, 'tenant-1', 'FAILED', 64, 1, 63, 0, 0, '[]', ?, 5);
	`)
	if err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	for i := 1; i <= extraStatusRows; i++ {
		if _, err := stmt.ExecContext(ctx, fmt.Sprintf("st-%04d", i), fmt.Sprintf("ev-src-%04d", i), errBlob); err != nil {
			stmt.Close()
			tx.Rollback()
			t.Fatalf("insert status %d failed: %v", i, err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	totalAfterStatuses, err := s.getTotalSize()
	if err != nil {
		t.Fatalf("getTotalSize failed: %v", err)
	}
	if totalAfterStatuses < s.quotaBytes {
		t.Fatalf("expected combined DB+WAL size (%d) >= quota (%d) after status growth", totalAfterStatuses, s.quotaBytes)
	}

	// 3. New INFO event triggers enforceQuota() -> prunes events, cannot reclaim scan status,
	// and hits STORAGE_EMERGENCY once prunable events are exhausted.
	overflowEv := &events.CanonicalEvent{
		EventID:  "ev-overflow-info",
		Severity: "INFO",
		Source:   "fs",
		Metadata: map[string]interface{}{"note": "triggers quota check"},
	}
	storeErr := s.Store(ctx, overflowEv)
	if storeErr == nil || !strings.Contains(storeErr.Error(), "STORAGE_EMERGENCY") {
		t.Fatalf("expected STORAGE_EMERGENCY once unreclaimable status rows consume quota, got: %v", storeErr)
	}

	var statusTotal, eventTotal int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM detection_scan_status").Scan(&statusTotal)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events").Scan(&eventTotal)
	if statusTotal != extraStatusRows+1 {
		t.Errorf("expected all %d scan status rows untouched by enforceQuota, got %d", extraStatusRows+1, statusTotal)
	}
	if eventTotal != 0 {
		t.Errorf("expected all 19 remaining prunable INFO events pruned (0 left), got %d", eventTotal)
	}
}

func TestStorage_DeleteFreesPages_WithoutShrinkingFile_WithoutAutoVacuum(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "no_autovacuum.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()

	for _, q := range []string{
		"PRAGMA auto_vacuum = NONE;",
		"PRAGMA journal_mode = WAL;",
		"CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
	} {
		if _, err := rawDB.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	tx, err := rawDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("Z", 1024)
	for i := 0; i < 600; i++ {
		if _, err := tx.ExecContext(ctx, "INSERT INTO items(body) VALUES (?)", pad); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_, _ = rawDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	beforeStat, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var freeBefore, pagesBefore int64
	_ = rawDB.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freeBefore)
	_ = rawDB.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pagesBefore)

	if _, err := rawDB.ExecContext(ctx, "DELETE FROM items WHERE id <= 500"); err != nil {
		t.Fatal(err)
	}
	_, _ = rawDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	afterStat, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var freeAfter, pagesAfter int64
	_ = rawDB.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freeAfter)
	_ = rawDB.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pagesAfter)

	t.Logf("auto_vacuum=NONE DELETE: size before=%d after=%d | page_count=%d->%d | freelist=%d->%d",
		beforeStat.Size(), afterStat.Size(), pagesBefore, pagesAfter, freeBefore, freeAfter)

	if freeAfter <= freeBefore {
		t.Fatalf("expected DELETE to increase freelist_count, got %d -> %d", freeBefore, freeAfter)
	}
	if afterStat.Size() < beforeStat.Size() {
		t.Fatalf("expected auto_vacuum=NONE file size not to shrink after DELETE without VACUUM (%d -> %d)", beforeStat.Size(), afterStat.Size())
	}
}

func TestStorage_SubsequentInsertsReuseFreelistPages(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "reuse_freelist.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()

	for _, q := range []string{
		"PRAGMA auto_vacuum = NONE;",
		"PRAGMA journal_mode = WAL;",
		"CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
	} {
		if _, err := rawDB.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	pad := strings.Repeat("R", 1024)
	tx, _ := rawDB.BeginTx(ctx, nil)
	for i := 0; i < 400; i++ {
		_, _ = tx.ExecContext(ctx, "INSERT INTO items(body) VALUES (?)", pad)
	}
	_ = tx.Commit()
	_, _ = rawDB.ExecContext(ctx, "DELETE FROM items WHERE id <= 300")
	_, _ = rawDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	var pagesBefore, freeBefore int64
	_ = rawDB.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pagesBefore)
	_ = rawDB.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freeBefore)
	statBefore, _ := os.Stat(dbPath)
	if freeBefore == 0 {
		t.Fatalf("expected non-zero freelist pages before reuse insert")
	}

	// Re-insert smaller count than freed -> must consume freelist pages without expanding page_count or DB file
	tx, _ = rawDB.BeginTx(ctx, nil)
	for i := 0; i < 200; i++ {
		_, _ = tx.ExecContext(ctx, "INSERT INTO items(body) VALUES (?)", pad)
	}
	_ = tx.Commit()
	_, _ = rawDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	var pagesAfter, freeAfter int64
	_ = rawDB.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pagesAfter)
	_ = rawDB.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freeAfter)
	statAfter, _ := os.Stat(dbPath)

	t.Logf("Freelist reuse: freelist %d -> %d | page_count %d -> %d | dbSize %d -> %d",
		freeBefore, freeAfter, pagesBefore, pagesAfter, statBefore.Size(), statAfter.Size())

	if freeAfter >= freeBefore {
		t.Fatalf("expected subsequent inserts to consume freelist pages (%d -> %d)", freeBefore, freeAfter)
	}
	if pagesAfter != pagesBefore || statAfter.Size() != statBefore.Size() {
		t.Fatalf("expected reused pages to avoid growing page_count (%d->%d) or DB file (%d->%d)",
			pagesBefore, pagesAfter, statBefore.Size(), statAfter.Size())
	}
}

func TestStorage_WALGrowthAndCheckpointBehavior(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "wal_ckpt.db")
	s := NewSQLiteStorage(dbPath, "", 20*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for i := 0; i < 200; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("wal-ev-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": strings.Repeat("W", 512)},
		}
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	_, _, walBefore, shmBefore, err := s.statSQLiteSizes()
	if err != nil {
		t.Fatal(err)
	}
	if walBefore <= 0 || shmBefore <= 0 {
		t.Fatalf("expected non-zero WAL and SHM growth after writes, got wal=%d shm=%d", walBefore, shmBefore)
	}

	var busy, logF, ckpt int
	if err := s.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE);").Scan(&busy, &logF, &ckpt); err != nil {
		t.Fatal(err)
	}
	_, _, walPassive, _, _ := s.statSQLiteSizes()
	if walPassive == 0 {
		t.Fatalf("expected PASSIVE checkpoint not to truncate WAL file size to zero")
	}

	if err := s.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logF, &ckpt); err != nil {
		t.Fatal(err)
	}
	_, _, walTrunc, _, _ := s.statSQLiteSizes()
	t.Logf("WAL behavior: before=%d | after PASSIVE (busy=%d log=%d ckpt=%d)=%d | after TRUNCATE=%d",
		walBefore, busy, logF, ckpt, walPassive, walTrunc)
	if busy != 0 || walTrunc != 0 {
		t.Fatalf("expected TRUNCATE checkpoint with no active readers to reset WAL to 0 (busy=%d wal=%d)", busy, walTrunc)
	}
}

func TestStorage_LegacyDB_MigratesToIncrementalAutoVacuum(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_v0.db")

	// Simulate an existing pre-remediation database created with default auto_vacuum = 0 (NONE).
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	legacySetup := `
PRAGMA auto_vacuum = NONE;
PRAGMA journal_mode = WAL;
CREATE TABLE agent_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    device_id TEXT NOT NULL,
    next_seq_no INTEGER NOT NULL DEFAULT 1,
    schema_version TEXT NOT NULL,
    initialized_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    dropped_total INTEGER NOT NULL DEFAULT 0,
    dropped_debug INTEGER NOT NULL DEFAULT 0,
    dropped_info INTEGER NOT NULL DEFAULT 0,
    dropped_warning INTEGER NOT NULL DEFAULT 0,
    storage_pressure_state TEXT,
    last_pressure_at DATETIME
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
CREATE TABLE detection_scan_status (
    status_id TEXT PRIMARY KEY,
    source_event_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    scan_status TEXT NOT NULL,
    total_rules INTEGER NOT NULL,
    rules_evaluated INTEGER NOT NULL,
    rules_skipped INTEGER NOT NULL,
    rules_timed_out INTEGER NOT NULL,
    findings_count INTEGER NOT NULL,
    partial_reasons TEXT NOT NULL,
    errors TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tenant_id, source_event_id)
);
INSERT INTO agent_state (id, device_id, next_seq_no, schema_version) VALUES (1, 'legacy-dev-001', 3, '1.0.0');
INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES
    ('legacy-ev-1', 'legacy-dev-001', 1, 'INFO', '{"event_id":"legacy-ev-1","severity":"INFO"}', 'PENDING'),
    ('legacy-ev-2', 'legacy-dev-001', 2, 'CRITICAL', '{"event_id":"legacy-ev-2","severity":"CRITICAL"}', 'PENDING');
INSERT INTO dead_letter_queue (event_id, device_id, seq_no, payload, failure_type, failure_reason, first_seen) VALUES
    ('legacy-dlq-1', 'legacy-dev-001', 0, '{}', 'test', 'legacy reason', '2026-11-01 00:00:00');
INSERT INTO detection_scan_status (status_id, source_event_id, tenant_id, scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out, findings_count, partial_reasons, errors, duration_ms) VALUES
    ('legacy-st-1', 'legacy-ev-1', 't-legacy', 'COMPLETE_WITH_FINDINGS', 1, 1, 0, 0, 1, '[]', '[]', 4);
`
	if _, err := rawDB.ExecContext(ctx, legacySetup); err != nil {
		t.Fatal(err)
	}
	var legacyMode int64
	_ = rawDB.QueryRowContext(ctx, "PRAGMA auto_vacuum;").Scan(&legacyMode)
	if legacyMode != 0 {
		t.Fatalf("expected legacy test DB to start in auto_vacuum=0, got %d", legacyMode)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Init migration on legacy DB failed: %v", err)
	}
	defer s.Close()

	fp, err := s.measureFootprintLocked(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fp.autoVacuum != 2 {
		t.Fatalf("expected legacy DB migrated to auto_vacuum=2 (INCREMENTAL), got %d", fp.autoVacuum)
	}
	if s.GetDeviceID() != "legacy-dev-001" {
		t.Errorf("expected preserved device_id legacy-dev-001, got %s", s.GetDeviceID())
	}

	var evCnt, dlqCnt, stCnt int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events").Scan(&evCnt)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM dead_letter_queue").Scan(&dlqCnt)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM detection_scan_status").Scan(&stCnt)
	if evCnt != 2 || dlqCnt != 1 || stCnt != 1 {
		t.Errorf("legacy data lost during migration: events=%d dlq=%d status=%d", evCnt, dlqCnt, stCnt)
	}
}

func TestStorage_QuotaEnforcement_StalledPhysicalSizeDoesNotWipeHistory(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "stalled_quota.db")
	// 1 MiB quota
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Populate 500 INFO events + force legacy auto_vacuum=0 via whitebox VACUUM to simulate an unshrinkable DB
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("S", 1800)
	for i := 1; i <= 550; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("stall-ev-%04d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		raw, _ := ev.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = 551 WHERE id = 1")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Explicitly disable auto_vacuum on DB so DELETE frees pages internally without shrinking os.Stat(dbPath)
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	_, _ = s.db.ExecContext(ctx, "PRAGMA auto_vacuum = NONE;")
	_, _ = s.db.ExecContext(ctx, "VACUUM;")
	_, _ = s.db.ExecContext(ctx, "PRAGMA journal_mode = WAL;")

	fpBefore, err := s.measureFootprintLocked(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fpBefore.physicalTotal < s.quotaBytes {
		t.Fatalf("expected setup physical size (%d) >= quota (%d)", fpBefore.physicalTotal, s.quotaBytes)
	}

	err = s.Store(ctx, &events.CanonicalEvent{
		EventID:  "stall-overflow-ev",
		Severity: "INFO",
		Source:   "fs",
		Metadata: map[string]interface{}{"note": "triggers quota"},
	})
	if err == nil || !strings.Contains(err.Error(), "STORAGE_EMERGENCY") {
		t.Fatalf("expected explicit STORAGE_EMERGENCY when physical DB cannot shrink, got: %v", err)
	}

	fpAfter, _ := s.measureFootprintLocked(ctx)
	var remainingInfo int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'INFO'").Scan(&remainingInfo)
	t.Logf("Stalled auto_vacuum=0 guard: remainingINFO=%d/550 | physical=%d->%d | freelist=%d->%d",
		remainingInfo, fpBefore.physicalTotal, fpAfter.physicalTotal, fpBefore.freelistCount, fpAfter.freelistCount)

	// Stall guard stops after <= 3 non-shrinking batches (<= 150 rows), preserving >= 400 recent INFO events
	if remainingInfo < 400 {
		t.Fatalf("quota loop deleted excessive buffered INFO events on non-shrinking DB: remaining=%d/550", remainingInfo)
	}
}

func TestStorage_QuotaEnforcement_BusyCheckpointPreservesBufferedEvents(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "busy_wal.db")
	// 512 KiB quota so buffered events + WAL exceed quota once WAL is pinned
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed 120 INFO events cleanly below quota (~250 KiB)
	tx, _ := s.db.BeginTx(ctx, nil)
	pad := strings.Repeat("B", 1600)
	for i := 1; i <= 120; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("busy-seed-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		raw, _ := ev.Serialize()
		_, _ = tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, i, string(raw))
	}
	_, _ = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = 121 WHERE id = 1")
	_ = tx.Commit()
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	// Open an independent external reader pinning an older WAL snapshot
	readerDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer readerDB.Close()
	readerTx, err := readerDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var snapCount int
	if err := readerTx.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&snapCount); err != nil {
		t.Fatal(err)
	}

	// Write enough subsequent events while WAL cannot truncate until physicalTotal >= 512 KiB
	var hitEmergency error
	var beforeEmergencyCount int
	for i := 121; i <= 500; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("busy-grow-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		if err := s.Store(ctx, ev); err != nil {
			hitEmergency = err
			_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'INFO'").Scan(&beforeEmergencyCount)
			break
		}
	}

	if hitEmergency == nil || !strings.Contains(hitEmergency.Error(), "STORAGE_EMERGENCY") {
		_ = readerTx.Rollback()
		t.Fatalf("expected STORAGE_EMERGENCY when WAL checkpoint blocked by active reader, got: %v", hitEmergency)
	}

	var droppedInfo int64
	var stateStr sql.NullString
	_ = s.db.QueryRow("SELECT dropped_info, storage_pressure_state FROM agent_state WHERE id = 1").Scan(&droppedInfo, &stateStr)
	t.Logf("Busy WAL emergency: preservedINFO=%d | droppedInfo=%d | state=%s | err=%v",
		beforeEmergencyCount, droppedInfo, stateStr.String, hitEmergency)

	// Zero buffered INFO events should have been deleted while checkpoint truncation was blocked
	if droppedInfo != 0 || beforeEmergencyCount < 120 {
		_ = readerTx.Rollback()
		t.Fatalf("expected 0 pruned rows when WAL checkpoint was blocked, got droppedInfo=%d remaining=%d", droppedInfo, beforeEmergencyCount)
	}
	if stateStr.String != "EMERGENCY" {
		_ = readerTx.Rollback()
		t.Fatalf("expected EMERGENCY pressure state, got %s", stateStr.String)
	}

	// Release active reader snapshot -> subsequent compaction recovers cleanly below quota
	if err := readerTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	_ = readerDB.Close()

	fpComp, busyAfterClose, compErr := s.compactLocked(ctx)
	if compErr != nil {
		t.Fatal(compErr)
	}
	t.Logf("After active reader released: ckptBusy=%d physical=%d wal=%d", busyAfterClose, fpComp.physicalTotal, fpComp.walBytes)
	if busyAfterClose != 0 || fpComp.walBytes != 0 {
		t.Fatalf("expected WAL truncation recovery once active reader exited (busy=%d wal=%d)", busyAfterClose, fpComp.walBytes)
	}
}

func TestStorage_QuotaEnforcement_FindingsAndScanStatusConsistent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "consistent_findings.db")
	// 1 MiB quota
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed 450 INFO events (~900 KiB), 5 CRITICAL findings, and 50 detection_scan_status rows
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("F", 1700)
	seq := int64(1)
	for i := 1; i <= 450; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("cons-info-%04d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		raw, _ := ev.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, seq, string(raw)); err != nil {
			t.Fatal(err)
		}
		seq++
	}
	for i := 1; i <= 5; i++ {
		f := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("cons-finding-%02d", i),
			Severity: "CRITICAL",
			Source:   "local_detection",
			Category: "detection/finding",
			Metadata: map[string]interface{}{"rule_id": "YARA-CONS", "evidence_event_ids": []string{"cons-info-0001"}},
		}
		raw, _ := f.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'CRITICAL', ?, 'PENDING')`,
			f.EventID, s.deviceID, seq, string(raw)); err != nil {
			t.Fatal(err)
		}
		seq++
	}
	for i := 1; i <= 50; i++ {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO detection_scan_status (
				status_id, source_event_id, tenant_id, scan_status,
				total_rules, rules_evaluated, rules_skipped, rules_timed_out,
				findings_count, partial_reasons, errors, duration_ms
			) VALUES (?, ?, 't1', 'COMPLETE_WITH_FINDINGS', 1, 1, 0, 0, 1, '[]', '[]', 2)
		`, fmt.Sprintf("cons-st-%02d", i), fmt.Sprintf("cons-info-%04d", i)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = ? WHERE id = 1", seq)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")

	// Cross 1 MiB threshold gradually with new INFO events so compaction + bounded pruning activates
	var triggeredPrune bool
	for i := 1; i <= 80; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("cons-extra-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("unexpected Store error when INFO pruning should succeed at iter %d: %v", i, err)
		}
		var dropped int64
		_ = s.db.QueryRow("SELECT dropped_info FROM agent_state WHERE id = 1").Scan(&dropped)
		if dropped > 0 {
			triggeredPrune = true
			break
		}
	}
	if !triggeredPrune {
		t.Fatalf("expected 1 MiB quota threshold to trigger bounded INFO pruning")
	}

	var findingCount, statusCount, infoCount int
	var droppedInfo int64
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'CRITICAL'").Scan(&findingCount)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM detection_scan_status").Scan(&statusCount)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'INFO'").Scan(&infoCount)
	_ = s.db.QueryRow("SELECT dropped_info FROM agent_state WHERE id = 1").Scan(&droppedInfo)
	fpAfter, _ := s.measureFootprintLocked(ctx)

	t.Logf("Consistent pruning under 1 MiB: remainingINFO=%d prunedINFO=%d CRITICALfindings=%d statuses=%d physical=%d wal=%d freelist=%d",
		infoCount, droppedInfo, findingCount, statusCount, fpAfter.physicalTotal, fpAfter.walBytes, fpAfter.freelistCount)

	if findingCount != 5 || statusCount != 50 {
		t.Fatalf("CRITICAL findings (%d!=5) or scan statuses (%d!=50) lost during quota pruning", findingCount, statusCount)
	}
	if infoCount == 0 {
		t.Fatalf("expected recent INFO events to be retained after bounded pruning, got 0")
	}
	if fpAfter.physicalTotal >= s.quotaBytes {
		t.Fatalf("expected physical size (%d) shrunk below 1 MiB quota (%d)", fpAfter.physicalTotal, s.quotaBytes)
	}
}

func TestStorage_50MiB_20EPS_QuotaCompactionAndRetention(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "quota_50mib_repro.db")
	const quota50MiB = int64(50 * 1024 * 1024)
	s := NewSQLiteStorage(dbPath, "", quota50MiB)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Verify new DB initialized with auto_vacuum = INCREMENTAL (2)
	fpInit, err := s.measureFootprintLocked(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fpInit.autoVacuum != 2 {
		t.Fatalf("expected new DB auto_vacuum=2 (INCREMENTAL), got %d", fpInit.autoVacuum)
	}

	// Seed 54,500 realistic 20 eps payload events + matching scan statuses right below
	// the 50 MiB threshold so real s.Store() pushes cleanly across 50 MiB under -race without
	// executing 10,000+ redundant pre-threshold sync commits in CI.
	const seedCount = 54500
	baseTime := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmtEv, err := tx.PrepareContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`)
	if err != nil {
		t.Fatal(err)
	}
	stmtSt, err := tx.PrepareContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, scan_status,
			total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms
		) VALUES (?, ?, 'tenant-ot-site-01', 'COMPLETE_NO_FINDINGS', 64, 64, 0, 0, 0, '[]', '[]', 2)
	`)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("a", 120)
	for i := 1; i <= seedCount; i++ {
		evID := fmt.Sprintf("repro-50m-%06d", i)
		ev := &events.CanonicalEvent{
			EventID:       evID,
			TenantID:      "tenant-ot-site-01",
			SiteID:        "site-rural-sub-01",
			AssetID:       "asset-hmi-01",
			SensorID:      "sensor-proc-01",
			SeqNo:         int64(i),
			OccurredAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			ReceivedAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			Source:        "process_collector",
			Category:      "process",
			Severity:      "INFO",
			Metadata:      map[string]interface{}{"executable_path": "/usr/bin/plc_poller", "pid": i, "pad": pad},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		raw, _ := ev.Serialize()
		if _, err := stmtEv.ExecContext(ctx, evID, s.deviceID, i, string(raw)); err != nil {
			t.Fatal(err)
		}
		if _, err := stmtSt.ExecContext(ctx, fmt.Sprintf("repro-st-%06d", i), evID); err != nil {
			t.Fatal(err)
		}
	}
	stmtEv.Close()
	stmtSt.Close()
	if _, err := tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = ? WHERE id = 1", seedCount+1); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Drive real s.Store() calls until quota threshold (50 MiB) is crossed and bounded pruning triggers
	var beforePruneFP storageFootprint
	var afterPruneFP storageFootprint
	var prunedEvents int64
	for i := seedCount + 1; i <= seedCount+15000; i++ {
		evID := fmt.Sprintf("repro-50m-%06d", i)
		ev := &events.CanonicalEvent{
			EventID:       evID,
			TenantID:      "tenant-ot-site-01",
			SiteID:        "site-rural-sub-01",
			AssetID:       "asset-hmi-01",
			SensorID:      "sensor-proc-01",
			OccurredAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			ReceivedAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			Source:        "process_collector",
			Category:      "process",
			Severity:      "INFO",
			Metadata:      map[string]interface{}{"executable_path": "/usr/bin/plc_poller", "pid": i, "pad": pad},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		beforeFP, _ := s.measureFootprintLocked(ctx)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("unexpected Store error at iter %d under 50 MiB quota when INFO events are prunable: %v", i, err)
		}
		var dropped int64
		_ = s.db.QueryRow("SELECT dropped_info FROM agent_state WHERE id = 1").Scan(&dropped)
		if dropped > 0 {
			beforePruneFP = beforeFP
			afterPruneFP, _ = s.measureFootprintLocked(ctx)
			prunedEvents = dropped
			break
		}
	}
	if prunedEvents == 0 {
		t.Fatalf("expected 50 MiB threshold to be crossed and bounded pruning executed")
	}

	var retainedEvents, retainedStatuses int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events").Scan(&retainedEvents)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM detection_scan_status").Scan(&retainedStatuses)

	t.Logf("50 MiB / 20 eps POST-FIX: retainedEvents=%d prunedEvents=%d retainedStatuses=%d",
		retainedEvents, prunedEvents, retainedStatuses)
	t.Logf("  BEFORE prune trigger: physical=%d (db=%d wal=%d shm=%d) pages=%d freelist=%d",
		beforePruneFP.physicalTotal, beforePruneFP.dbBytes, beforePruneFP.walBytes, beforePruneFP.shmBytes, beforePruneFP.pageCount, beforePruneFP.freelistCount)
	t.Logf("  AFTER  prune+compact: physical=%d (db=%d wal=%d shm=%d) pages=%d freelist=%d",
		afterPruneFP.physicalTotal, afterPruneFP.dbBytes, afterPruneFP.walBytes, afterPruneFP.shmBytes, afterPruneFP.pageCount, afterPruneFP.freelistCount)

	if retainedEvents < 25000 {
		t.Fatalf("expected vast majority of buffered INFO events retained after bounded compaction, got only %d (pruned=%d)",
			retainedEvents, prunedEvents)
	}
	if afterPruneFP.physicalTotal >= int64(float64(quota50MiB)*0.91) {
		t.Fatalf("expected physical size compacted near 0.9*50MiB target (%d), got %d",
			int64(float64(quota50MiB)*0.9), afterPruneFP.physicalTotal)
	}
	if retainedStatuses != seedCount {
		t.Errorf("expected all %d scan statuses intact, got %d", seedCount, retainedStatuses)
	}
}

func TestStorage_QuotaEnforcement_EmergencyOnUnreclaimableSpace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "emergency_critical.db")
	// 512 KiB quota filled with non-prunable CRITICAL findings
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("C", 1800)
	for i := 1; i <= 350; i++ {
		f := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("emerg-crit-%04d", i),
			Severity: "CRITICAL",
			Source:   "local_detection",
			Category: "detection/finding",
			Metadata: map[string]interface{}{"pad": pad},
		}
		raw, _ := f.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'CRITICAL', ?, 'PENDING')`,
			f.EventID, s.deviceID, i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = 351 WHERE id = 1")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Non-critical INFO insert must fail explicitly with ErrStoreFailedBeforeCommit + STORAGE_EMERGENCY
	err = s.Store(ctx, &events.CanonicalEvent{
		EventID:  "emerg-info-rejected",
		Severity: "INFO",
		Source:   "fs",
		Metadata: map[string]interface{}{"msg": "must be rejected explicitly"},
	})
	if err == nil || !errors.Is(err, ErrStoreFailedBeforeCommit) || !strings.Contains(err.Error(), "STORAGE_EMERGENCY") {
		t.Fatalf("expected ErrStoreFailedBeforeCommit with STORAGE_EMERGENCY, got: %v", err)
	}

	var state sql.NullString
	var critCount int
	_ = s.db.QueryRow("SELECT storage_pressure_state FROM agent_state WHERE id = 1").Scan(&state)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'CRITICAL'").Scan(&critCount)
	if state.String != "EMERGENCY" || critCount != 350 {
		t.Fatalf("expected EMERGENCY state and all 350 CRITICAL events preserved, got state=%q critCount=%d", state.String, critCount)
	}

	// CRITICAL telemetry must still be attempted even under EMERGENCY pressure
	if err := s.Store(ctx, &events.CanonicalEvent{
		EventID:  "emerg-crit-admitted",
		Severity: "CRITICAL",
		Source:   "local_detection",
		Metadata: map[string]interface{}{"msg": "critical finding"},
	}); err != nil {
		t.Fatalf("expected CRITICAL event to be attempted during EMERGENCY, got: %v", err)
	}
}

func TestStorage_QuotaEnforcement_MaxOvershootBoundedUnderRepeatedWrites(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "quota_overshoot_bounded.db")
	const quotaBytes = int64(1 * 1024 * 1024) // 1 MiB quota exercised across repeated live Store() cycles
	s := NewSQLiteStorage(dbPath, "", quotaBytes)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	baseTime := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	pad := strings.Repeat("B", 900)

	// Drive 1,800 sequential live Store() calls (~2.2 MiB cumulative raw telemetry, >2.1x quota)
	// with zero bulk preloading, verifying physical footprint stays bounded across multiple WAL/prune cycles.
	const totalWrites = 1800
	var maxPhysical, prevPhys int64
	var prevDropped int64
	pruneCycles := 0

	for i := 1; i <= totalWrites; i++ {
		sev := "INFO"
		cat := "process"
		if i%300 == 0 {
			sev = "CRITICAL"
			cat = "detection/finding"
		}
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("live-bound-%05d", i),
			TenantID:      "tenant-ot-site-01",
			SiteID:        "site-rural-sub-01",
			AssetID:       "asset-hmi-01",
			SensorID:      "sensor-proc-01",
			OccurredAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			ReceivedAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			Source:        "process_collector",
			Category:      cat,
			Severity:      sev,
			Metadata:      map[string]interface{}{"executable_path": "/usr/bin/plc_poller", "pid": i, "pad": pad},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("unexpected Store error during bounded live writes at iter %d: %v", i, err)
		}

		// Periodically exercise realistic WAL read queries concurrently with writes (closed promptly)
		if i%200 == 0 {
			var cnt int
			if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE state = 'PENDING'").Scan(&cnt); err != nil {
				t.Fatalf("WAL read query failed at iter %d: %v", i, err)
			}
		}

		physTotal, _, _, _, err := s.statSQLiteSizes()
		if err != nil {
			t.Fatal(err)
		}
		if physTotal > maxPhysical {
			maxPhysical = physTotal
		}
		if physTotal < prevPhys || i == totalWrites {
			var droppedNow int64
			_ = s.db.QueryRow("SELECT dropped_total FROM agent_state WHERE id = 1").Scan(&droppedNow)
			if droppedNow > prevDropped {
				pruneCycles++
				prevDropped = droppedNow
			}
		}
		prevPhys = physTotal
	}

	const maxAllowedOvershoot = int64(128 * 1024) // 1 single event + page/WAL commit headroom
	overshoot := maxPhysical - quotaBytes
	fpEnd, err := s.measureFootprintLocked(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var retainedInfo, retainedCritical int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'INFO'").Scan(&retainedInfo)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE severity = 'CRITICAL'").Scan(&retainedCritical)

	t.Logf("Bounded live writes (%d events over %d B quota): maxPhysical=%d overshoot=%d B pruneCycles=%d dropped=%d retainedINFO=%d retainedCRITICAL=%d endPhysical=%d endWAL=%d endPages=%d endFreelist=%d",
		totalWrites, quotaBytes, maxPhysical, overshoot, pruneCycles, prevDropped, retainedInfo, retainedCritical, fpEnd.physicalTotal, fpEnd.walBytes, fpEnd.pageCount, fpEnd.freelistCount)

	if pruneCycles < 2 {
		t.Fatalf("expected multiple quota reclaim cycles over %d live writes, got %d", totalWrites, pruneCycles)
	}
	if overshoot > maxAllowedOvershoot {
		t.Fatalf("max physical overshoot %d B exceeded bound %d B (maxPhysical=%d quota=%d)",
			overshoot, maxAllowedOvershoot, maxPhysical, quotaBytes)
	}
	if retainedCritical != totalWrites/300 {
		t.Fatalf("expected all %d CRITICAL findings preserved, got %d", totalWrites/300, retainedCritical)
	}
	if retainedInfo == 0 {
		t.Fatalf("expected recent buffered INFO events preserved, got 0")
	}
	if prevDropped == 0 {
		t.Fatalf("expected dropped_total counter > 0 after exceeding 1 MiB quota")
	}
}

func TestStorage_QuotaPruning_TransactionalCounterConsistency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "tx_pruning_atomic.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed 200 PENDING INFO rows and 1 non-PENDING sentinel row so we can verify:
	// (1) only PENDING events are eligible for quota pruning, and
	// (2) DELETE + UPDATE agent_state execute inside a single SQL transaction that rolls back atomically on failure.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("T", 1200)
	for i := 1; i <= 200; i++ {
		ev := &events.CanonicalEvent{
			EventID:  fmt.Sprintf("tx-pending-%03d", i),
			Severity: "INFO",
			Source:   "fs",
			Metadata: map[string]interface{}{"pad": pad},
		}
		raw, _ := ev.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES ('tx-acked-sentinel', ?, 201, 'INFO', '{"event_id":"tx-acked-sentinel"}', 'ACKED')`,
		s.deviceID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = 202 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Install temporary trigger failing UPDATE agent_state to verify DELETE rolls back in the same tx.
	if _, err := s.db.ExecContext(ctx, `
		CREATE TRIGGER fail_agent_state_update BEFORE UPDATE ON agent_state
		BEGIN
			SELECT RAISE(ABORT, 'simulated agent_state failure');
		END;
	`); err != nil {
		t.Fatal(err)
	}

	if _, err := s.pruneQuotaBatchLocked(ctx, "INFO", 50); err == nil {
		t.Fatalf("expected pruneQuotaBatchLocked to fail when agent_state update aborts")
	}

	var countAfterRollback int
	var droppedAfterRollback int64
	var rangesAfterRollback int
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE state = 'PENDING'").Scan(&countAfterRollback)
	_ = s.db.QueryRow("SELECT dropped_total FROM agent_state WHERE id = 1").Scan(&droppedAfterRollback)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM telemetry_loss_ranges").Scan(&rangesAfterRollback)
	if countAfterRollback != 200 || droppedAfterRollback != 0 || rangesAfterRollback != 0 {
		t.Fatalf("expected atomic rollback preserving 200 events, 0 dropped_total, 0 loss ranges, got events=%d dropped=%d ranges=%d",
			countAfterRollback, droppedAfterRollback, rangesAfterRollback)
	}

	if _, err := s.db.ExecContext(ctx, `DROP TRIGGER fail_agent_state_update;`); err != nil {
		t.Fatal(err)
	}

	// Prune repeatedly with batchSize=50: all 200 PENDING INFO rows must prune, non-PENDING sentinel must remain intact,
	// and dropped_total/dropped_info/telemetry_loss_ranges sum must equal exact pruned count (200).
	var totalPruned int64
	for {
		n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 50)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		totalPruned += n
	}

	var remainingPending, remainingSentinel int
	var droppedTotal, droppedInfo, rangeEventSum int64
	var rangeRowCount int
	var pressureState sql.NullString
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE state = 'PENDING'").Scan(&remainingPending)
	_ = s.db.QueryRow("SELECT COUNT(*) FROM events WHERE event_id = 'tx-acked-sentinel'").Scan(&remainingSentinel)
	_ = s.db.QueryRow("SELECT dropped_total, dropped_info, storage_pressure_state FROM agent_state WHERE id = 1").Scan(&droppedTotal, &droppedInfo, &pressureState)
	_ = s.db.QueryRow("SELECT COUNT(*), COALESCE(SUM(event_count), 0) FROM telemetry_loss_ranges").Scan(&rangeRowCount, &rangeEventSum)

	if totalPruned != 200 || remainingPending != 0 || remainingSentinel != 1 || droppedTotal != 200 || droppedInfo != 200 || pressureState.String != "PRUNING" || rangeRowCount == 0 || rangeEventSum != 200 {
		t.Fatalf("unexpected transactional pruning result: totalPruned=%d remainingPending=%d sentinel=%d droppedTotal=%d droppedInfo=%d state=%q rangeRows=%d rangeSum=%d",
			totalPruned, remainingPending, remainingSentinel, droppedTotal, droppedInfo, pressureState.String, rangeRowCount, rangeEventSum)
	}
}
