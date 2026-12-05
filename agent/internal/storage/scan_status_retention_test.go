package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestSlice4_ScanStatus_StreamIdentityAndSeparateAckLifecycle(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4_ack_lifecycle.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev := makeValidCanonicalEvent(4001, "tenant-alpha", "proc", "process", "CRITICAL", map[string]interface{}{
		"cmd": "whoami",
	})
	if err := s.Store(ctx, ev); err != nil {
		t.Fatal(err)
	}

	// Store scan status (even if caller omits explicit DeviceID/StreamGenerationID/SeqNo, storage binds proven coordinates).
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:         "FAILED",
		SourceEventID:  ev.EventID,
		TenantID:       ev.TenantID,
		TotalRules:     4,
		RulesEvaluated: 2,
		Errors:         []string{"rule evaluation failed"},
		DurationMS:     15,
	}); err != nil {
		t.Fatal(err)
	}

	expectedStatusID := deterministicScanStatusID(ev.TenantID, ev.EventID)
	rec, err := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if rec.StatusID != expectedStatusID || rec.DeviceID != ev.DeviceID || rec.StreamGenerationID != ev.StreamGenerationID || rec.SeqNo != ev.SeqNo || rec.StatusAcked {
		t.Fatalf("unexpected persisted scan status identity/ACK state: %+v (want statusID=%q dev=%q gen=%q seq=%d unacked)",
			rec, expectedStatusID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo)
	}

	// Compactability must be false prior to status transport ACK.
	compactableBefore, err := s.IsScanStatusCompactable(ctx, ev.TenantID, ev.EventID)
	if err != nil || compactableBefore {
		t.Fatalf("expected compactable=false before status ACK, got %v err=%v", compactableBefore, err)
	}

	// HTTP 202 RemoveEvent(source_event_id) MUST NEVER acknowledge or delete detection_scan_status!
	if err := s.RemoveEvent(ctx, ev.EventID); err != nil {
		t.Fatal(err)
	}
	afterRemove, err := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if err != nil || afterRemove.Status != "FAILED" || afterRemove.StatusAcked || afterRemove.StatusAckedAt != "" {
		t.Fatalf("RemoveEvent improperly modified or ACKed scan status: rec=%+v err=%v", afterRemove, err)
	}
	compactableAfterRemove, err := s.IsScanStatusCompactable(ctx, ev.TenantID, ev.EventID)
	if err != nil || compactableAfterRemove {
		t.Fatalf("RemoveEvent must not make scan status eligible for ACK compaction: %v err=%v", compactableAfterRemove, err)
	}

	// Attempting AckScanStatus with raw source_event_id (instead of status_id) or unknown ID MUST fail cleanly.
	if err := s.AckScanStatus(ctx, ev.EventID); !errors.Is(err, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound when ACKing by source_event_id instead of status_id, got %v", err)
	}
	if err := s.AckScanStatus(ctx, makeValidUUID(4999)); !errors.Is(err, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound for unknown status_id, got %v", err)
	}

	// Fault injection inside AckScanStatus rolls back atomically.
	s.testFaultInjectAckStatusCommit = func() error { return errors.New("simulated ACK crash") }
	if err := s.AckScanStatus(ctx, expectedStatusID); err == nil {
		t.Fatal("expected injected AckScanStatus failure")
	}
	s.testFaultInjectAckStatusCommit = nil
	if ok, _ := s.IsScanStatusCompactable(ctx, ev.TenantID, ev.EventID); ok {
		t.Fatal("rolled-back AckScanStatus leaked compactable=true")
	}

	// Explicit transport ACK on status_id marks status_acked = 1 and records status_acked_at.
	if err := s.AckScanStatus(ctx, expectedStatusID); err != nil {
		t.Fatalf("AckScanStatus failed: %v", err)
	}
	ackedRec, err := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if err != nil || !ackedRec.StatusAcked || ackedRec.StatusAckedAt == "" {
		t.Fatalf("expected StatusAcked=true with timestamp after AckScanStatus, got %+v err=%v", ackedRec, err)
	}
	compactableAfterAck, err := s.IsScanStatusCompactable(ctx, ev.TenantID, ev.EventID)
	if err != nil || !compactableAfterAck {
		t.Fatalf("expected compactable=true after AckScanStatus, got %v err=%v", compactableAfterAck, err)
	}

	// Idempotent re-ACK succeeds without resetting timestamp or altering state.
	if err := s.AckScanStatus(ctx, expectedStatusID); err != nil {
		t.Fatalf("idempotent AckScanStatus failed: %v", err)
	}
	reackedRec, err := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if err != nil || !reackedRec.StatusAcked || reackedRec.StatusAckedAt != ackedRec.StatusAckedAt {
		t.Fatalf("idempotent AckScanStatus altered ACK timestamp: before=%q after=%q", ackedRec.StatusAckedAt, reackedRec.StatusAckedAt)
	}

	// Re-storing identical scan status preserves status_acked=1.
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:             "FAILED",
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         4,
		RulesEvaluated:     2,
		Errors:             []string{"rule evaluation failed"},
		DurationMS:         15,
	}); err != nil {
		t.Fatal(err)
	}
	afterReplay, _ := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if !afterReplay.StatusAcked {
		t.Fatal("idempotent StoreScanStatus replay lost existing status_acked=1")
	}

	// Re-evaluating with a genuinely different outcome MUST reset status_acked=0 until the new status is ACKed.
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:             "COMPLETE_WITH_FINDINGS",
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         4,
		RulesEvaluated:     4,
		FindingsCount:      1,
		DurationMS:         22,
	}); err != nil {
		t.Fatal(err)
	}
	afterUpdated, _ := s.GetScanStatusRecord(ctx, ev.TenantID, ev.EventID)
	if afterUpdated.Status != "COMPLETE_WITH_FINDINGS" || afterUpdated.StatusAcked || afterUpdated.StatusAckedAt != "" {
		t.Fatalf("changed scan status must reset status_acked=0, got %+v", afterUpdated)
	}

	// Compaction policy remains strictly disabled/gated by default (no silent eviction occurs).
	retSum, err := s.InspectProtectedStatusRetention(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if retSum.PolicyConfigured || retSum.CompactionActive || retSum.TotalRows != 1 || retSum.UnackedRows != 1 || len(retSum.PendingGatedDecisions) == 0 {
		t.Fatalf("unexpected retention summary before owner approval: %+v", retSum)
	}
}

func TestSlice4_ScanStatus_LegacyMigrationAndSafeIdentityBackfill(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4_legacy_upgrade.db")

	// Seed a pre-Slice-4 SQLite database lacking device_id/stream_generation_id/source_seq_no/status_acked columns.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	evMatched := makeValidCanonicalEvent(4101, "tenant-mig", "proc", "process", "CRITICAL", nil)
	rawMatched, _ := evMatched.Serialize()
	orphanID := makeValidUUID(4199)
	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1, schema_version TEXT NOT NULL);
		CREATE TABLE events (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, attempt_count INTEGER DEFAULT 0, next_attempt_at DATETIME, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(device_id, seq_no));
		CREATE TABLE dead_letter_queue (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, payload TEXT NOT NULL, failure_type TEXT NOT NULL, failure_reason TEXT NOT NULL, first_seen DATETIME NOT NULL, permanently_failed_at DATETIME DEFAULT CURRENT_TIMESTAMP);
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
		INSERT INTO agent_state (id, device_id, next_seq_no, schema_version) VALUES (1, 'legacy-s4-dev', 2, '1.0.0');
	`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy-s4-dev', 1, 'CRITICAL', ?, 'PENDING');
	`, evMatched.EventID, string(rawMatched)); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO detection_scan_status (status_id, source_event_id, tenant_id, scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out, findings_count, partial_reasons, errors, duration_ms)
		VALUES (?, ?, 'tenant-mig', 'COMPLETE_WITH_FINDINGS', 3, 3, 0, 0, 1, '[]', '[]', 7),
		       (?, ?, 'tenant-mig', 'FAILED', 3, 1, 0, 0, 0, '[]', '["err"]', 5);
	`, deterministicScanStatusID("tenant-mig", evMatched.EventID), evMatched.EventID,
		deterministicScanStatusID("tenant-mig", orphanID), orphanID); err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Slice 4 Init upgrade failed: %v", err)
	}
	defer s.Close()

	// Matched legacy status row recovers exact device_id, stream_generation_id, seq_no, with status_acked=0.
	gotMatched, err := s.GetScanStatusRecord(ctx, "tenant-mig", evMatched.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if gotMatched.DeviceID != "legacy-s4-dev" || gotMatched.StreamGenerationID != s.GetStreamGenerationID() || gotMatched.SeqNo != 1 || gotMatched.StatusAcked {
		t.Fatalf("matched legacy row backfill mismatch: %+v (want dev=legacy-s4-dev gen=%q seq=1 unacked)",
			gotMatched, s.GetStreamGenerationID())
	}

	// Orphan legacy status row without surviving source event keeps empty stream coordinates rather than fabricating one.
	gotOrphan, err := s.GetScanStatusRecord(ctx, "tenant-mig", orphanID)
	if err != nil {
		t.Fatal(err)
	}
	if gotOrphan.DeviceID != "" || gotOrphan.StreamGenerationID != "" || gotOrphan.SeqNo != 0 || gotOrphan.StatusAcked {
		t.Fatalf("orphan legacy row must not fabricate stream identity: %+v", gotOrphan)
	}

	retSum, err := s.InspectProtectedStatusRetention(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if retSum.TotalRows != 2 || retSum.UnattributedStreamRows != 1 || retSum.AckedRows != 0 {
		t.Fatalf("unexpected retention stats after legacy upgrade: %+v", retSum)
	}
}

func TestSlice4_ScanStatus_DistinguishableOutcomesWithoutGuessing(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4_outcomes.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Never-recorded UUID when zero retirement/compaction has occurred -> NOT_FOUND cleanly.
	unseenID := makeValidUUID(4299)
	lkUnseen, err := s.LookupScanStatus(ctx, "tenant-a", unseenID)
	if err != nil || lkUnseen.Outcome != interfaces.ScanStatusOutcomeNotFound {
		t.Fatalf("expected NOT_FOUND for unseen UUID before any retirement, got %+v err=%v", lkUnseen, err)
	}
	_, errGetUnseen := s.GetScanStatusRecord(ctx, "tenant-a", unseenID)
	if !errors.Is(errGetUnseen, interfaces.ErrScanStatusNotFound) || errors.Is(errGetUnseen, interfaces.ErrScanStatusMissingOrInterrupted) {
		t.Fatalf("expected pure ErrScanStatusNotFound for unseen UUID, got %v", errGetUnseen)
	}

	// Seed:
	// seq=1 CRITICAL PENDING_SCAN (blocks watermark at W=0 so later sequences stay inspectable individually)
	// seq=2 CRITICAL SCANNED (live detection_scan_status row)
	// seq=3 DEBUG PRUNED_UNSCANNED (quota pruned before scan)
	// seq=4 CRITICAL NON_SCANNABLE (detection/finding)
	// seq=5 INFO NON_SCANNABLE (detection/scan_status)
	evPending := makeValidCanonicalEvent(4201, "tenant-a", "proc", "process", "CRITICAL", nil)
	evScanned := makeValidCanonicalEvent(4202, "tenant-a", "proc", "process", "CRITICAL", nil)
	evPruned := makeValidCanonicalEvent(4203, "tenant-a", "fs", "filesystem", "DEBUG", map[string]interface{}{"pad": strings.Repeat("Q", 1024)})
	evFinding := makeLedgerTestFinding(4204, "tenant-a", evScanned.EventID, "CRITICAL")
	evStatusEv := makeLedgerTestScanStatusEvent(4205, "tenant-a", evScanned.EventID)

	for _, ev := range []*events.CanonicalEvent{evPending, evScanned, evPruned, evFinding, evStatusEv} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evScanned, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}

	// Prune DEBUG evPruned while seq=1 still blocks W=0.
	s.mu.Lock()
	prunedN, pErr := s.pruneQuotaBatchLocked(ctx, "DEBUG", 10)
	s.mu.Unlock()
	if pErr != nil || prunedN != 1 {
		t.Fatalf("expected 1 DEBUG row pruned, got n=%d err=%v", prunedN, pErr)
	}

	// Outcome checks BEFORE watermark advances:
	lkFound, err := s.LookupScanStatus(ctx, "tenant-a", evScanned.EventID)
	if err != nil || lkFound.Outcome != interfaces.ScanStatusOutcomeFound || lkFound.Record == nil || lkFound.Record.Status != "COMPLETE_WITH_FINDINGS" {
		t.Fatalf("expected FOUND COMPLETE_WITH_FINDINGS, got %+v err=%v", lkFound, err)
	}

	lkPending, err := s.LookupScanStatus(ctx, "tenant-a", evPending.EventID)
	if err != nil || lkPending.Outcome != interfaces.ScanStatusOutcomePendingScan || lkPending.SeqNo != 1 {
		t.Fatalf("expected PENDING_SCAN seq=1, got %+v err=%v", lkPending, err)
	}
	_, errGetPending := s.GetScanStatusRecord(ctx, "tenant-a", evPending.EventID)
	if !errors.Is(errGetPending, interfaces.ErrScanStatusMissingOrInterrupted) || !errors.Is(errGetPending, interfaces.ErrScanStatusPendingScan) {
		t.Fatalf("expected ErrScanStatusMissingOrInterrupted + ErrScanStatusPendingScan, got %v", errGetPending)
	}

	lkPruned, err := s.LookupScanStatus(ctx, "tenant-a", evPruned.EventID)
	if err != nil || lkPruned.Outcome != interfaces.ScanStatusOutcomePrunedUnscanned || lkPruned.SeqNo != 3 {
		t.Fatalf("expected PRUNED_UNSCANNED seq=3, got %+v err=%v", lkPruned, err)
	}
	_, errGetPruned := s.GetScanStatusRecord(ctx, "tenant-a", evPruned.EventID)
	if !errors.Is(errGetPruned, interfaces.ErrScanStatusMissingOrInterrupted) || !errors.Is(errGetPruned, interfaces.ErrScanStatusPrunedUnscanned) {
		t.Fatalf("expected ErrScanStatusMissingOrInterrupted + ErrScanStatusPrunedUnscanned, got %v", errGetPruned)
	}

	for _, nsEv := range []*events.CanonicalEvent{evFinding, evStatusEv} {
		lkNS, err := s.LookupScanStatus(ctx, "tenant-a", nsEv.EventID)
		if err != nil || lkNS.Outcome != interfaces.ScanStatusOutcomeNonScannable {
			t.Fatalf("expected NON_SCANNABLE for %s, got %+v err=%v", nsEv.Category, lkNS, err)
		}
		_, errGetNS := s.GetScanStatusRecord(ctx, "tenant-a", nsEv.EventID)
		if !errors.Is(errGetNS, interfaces.ErrScanStatusNonScannable) {
			t.Fatalf("expected ErrScanStatusNonScannable for %s, got %v", nsEv.Category, errGetNS)
		}
	}

	// Cross-tenant lookup must never leak tenant-a's event existence or outcome.
	lkCross, err := s.LookupScanStatus(ctx, "tenant-other", evPending.EventID)
	if err != nil || lkCross.Outcome != interfaces.ScanStatusOutcomeNotFound {
		t.Fatalf("expected tenant isolation NOT_FOUND for cross-tenant lookup, got %+v err=%v", lkCross, err)
	}

	// Unblock seq=1 -> watermark advances across W=5, retiring seq 3 (PRUNED_UNSCANNED) and seq 4..5 (NON_SCANNABLE)
	// out of detection_sequence_states! Absent lookups must now return UNAVAILABLE_OR_COMPACTED rather than NOT_FOUND or COMPLETE_NO_FINDINGS!
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evPending, "FAILED")); err != nil {
		t.Fatal(err)
	}
	lkRetiredPruned, err := s.LookupScanStatus(ctx, "tenant-a", evPruned.EventID)
	if err != nil || lkRetiredPruned.Outcome != interfaces.ScanStatusOutcomeUnavailableOrCompacted {
		t.Fatalf("expected UNAVAILABLE_OR_COMPACTED after pruned row retired into watermark, got %+v err=%v", lkRetiredPruned, err)
	}
	_, errGetRetired := s.GetScanStatusRecord(ctx, "tenant-a", evPruned.EventID)
	if !errors.Is(errGetRetired, interfaces.ErrScanStatusUnavailableOrCompacted) || errors.Is(errGetRetired, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("retired lookup must return ErrScanStatusUnavailableOrCompacted without ErrScanStatusNotFound, got %v", errGetRetired)
	}
}

func TestSlice4_ScanStatus_MultiGenerationRestartAckAndLegacyGapOutcome(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4_multigen_restart.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	evGen1 := makeValidCanonicalEvent(4301, "tenant-m", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evGen1); err != nil {
		t.Fatal(err)
	}
	gen1 := evGen1.StreamGenerationID
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evGen1, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID("tenant-m", evGen1.EventID)); err != nil {
		t.Fatal(err)
	}

	// Rotate stream generation cleanly (same device_id, new stream_generation_id, seq_no resets to 1).
	prevGen, newGen, err := s.ResetStreamGeneration(ctx, "slice4_test_rotation")
	if err != nil || prevGen != gen1 {
		t.Fatalf("unexpected generation rotation result: prev=%q want=%q new=%q err=%v", prevGen, gen1, newGen, err)
	}
	evGen2 := makeValidCanonicalEvent(4302, "tenant-m", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evGen2); err != nil {
		t.Fatal(err)
	}
	if evGen2.SeqNo != 1 || evGen2.StreamGenerationID != newGen || newGen == gen1 {
		t.Fatalf("unexpected generation rotation state: gen1=%q gen2=%q seq=%d", gen1, evGen2.StreamGenerationID, evGen2.SeqNo)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evGen2, "FAILED")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	// Reopen across restart and verify generation-scoped scan-status records and ACK flags survive intact.
	s2 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	r1, err := s2.GetScanStatusRecord(ctx, "tenant-m", evGen1.EventID)
	if err != nil || r1.StreamGenerationID != gen1 || r1.SeqNo != 1 || !r1.StatusAcked {
		t.Fatalf("gen1 acked scan status did not survive rotation+restart: %+v err=%v", r1, err)
	}
	r2, err := s2.GetScanStatusRecord(ctx, "tenant-m", evGen2.EventID)
	if err != nil || r2.StreamGenerationID != newGen || r2.SeqNo != 1 || r2.StatusAcked {
		t.Fatalf("gen2 unacked scan status mismatch after restart: %+v err=%v", r2, err)
	}

	// Also verify LEGACY_UNRESOLVED row in detection_sequence_states reports LEGACY_UNRESOLVED cleanly.
	legacyID := makeValidUUID(4388)
	if _, err := s2.db.ExecContext(ctx, `
		INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status)
		VALUES (?, ?, 99, 'tenant-m', ?, 'LEGACY_UNRESOLVED', '')
	`, s2.GetDeviceID(), newGen, legacyID); err != nil {
		t.Fatal(err)
	}
	lkLeg, err := s2.LookupScanStatus(ctx, "tenant-m", legacyID)
	if err != nil || lkLeg.Outcome != interfaces.ScanStatusOutcomeLegacyUnresolved {
		t.Fatalf("expected LEGACY_UNRESOLVED outcome, got %+v err=%v", lkLeg, err)
	}
	_, errGetLeg := s2.GetScanStatusRecord(ctx, "tenant-m", legacyID)
	if !errors.Is(errGetLeg, interfaces.ErrScanStatusMissingOrInterrupted) || !errors.Is(errGetLeg, interfaces.ErrScanStatusLegacyUnresolved) {
		t.Fatalf("expected ErrScanStatusMissingOrInterrupted + ErrScanStatusLegacyUnresolved, got %v", errGetLeg)
	}
}
