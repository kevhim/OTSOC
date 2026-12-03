package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func scanStatusRecordForEvent(ev *events.CanonicalEvent, status string) *interfaces.ScanStatusRecord {
	findingsCount := 0
	if status == "COMPLETE_WITH_FINDINGS" {
		findingsCount = 1
	}
	var errs []string
	if status == "FAILED" {
		errs = []string{"rule error"}
	}
	return &interfaces.ScanStatusRecord{
		Status:             status,
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         4,
		RulesEvaluated:     4,
		FindingsCount:      findingsCount,
		DurationMS:         3,
		Errors:             errs,
	}
}

func makeLedgerTestFinding(idNum int, tenant, sourceEventID, severity string) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:       makeValidUUID(idNum),
		TenantID:      tenant,
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionFinding,
		Severity:      severity,
		Metadata:      map[string]interface{}{"evidence_event_ids": []string{sourceEventID}},
		SchemaVersion: events.CurrentSchemaVersion,
	}
}

func makeLedgerTestScanStatusEvent(idNum int, tenant, sourceEventID string) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:       makeValidUUID(idNum),
		TenantID:      tenant,
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionScanStatus,
		Severity:      "INFO",
		Metadata:      map[string]interface{}{"source_event_id": sourceEventID},
		SchemaVersion: events.CurrentSchemaVersion,
	}
}

// Test 1: New stream sequence allocation creates a corresponding ledger entry and enforces DB constraints.
func TestSequenceLedger_01_AllocationCreatesLedgerEntryAndConstraints(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_01.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(101, "tenant-a", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	ev2 := makeLedgerTestFinding(102, "tenant-a", ev1.EventID, "CRITICAL")
	if err := s.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	ev3 := makeLedgerTestScanStatusEvent(103, "tenant-a", ev1.EventID)
	if err := s.Store(ctx, ev3); err != nil {
		t.Fatal(err)
	}

	d1, st1, err := s.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, ev1.SeqNo)
	if err != nil || d1 != SequenceDispositionPendingScan || st1 != "" {
		t.Fatalf("expected seq=1 PENDING_SCAN, got disp=%q st=%q err=%v", d1, st1, err)
	}
	d2, _, err := s.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, ev2.SeqNo)
	if err != nil || d2 != SequenceDispositionNonScannable {
		t.Fatalf("expected seq=2 NON_SCANNABLE (finding), got disp=%q err=%v", d2, err)
	}
	d3, _, err := s.GetSequenceDisposition(ctx, ev3.DeviceID, ev3.StreamGenerationID, ev3.SeqNo)
	if err != nil || d3 != SequenceDispositionNonScannable {
		t.Fatalf("expected seq=3 NON_SCANNABLE (scan_status), got disp=%q err=%v", d3, err)
	}

	// Verify DB constraints reject malformed dispositions, identities, and SCANNED rows missing scan_status.
	invalidInserts := []string{
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('d', 'g', 9, 't', 'e9', 'BOGUS')`,
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('', 'g', 9, 't', 'e9', 'PENDING_SCAN')`,
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('d', '', 9, 't', 'e9', 'PENDING_SCAN')`,
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('d', 'g', 0, 't', 'e9', 'PENDING_SCAN')`,
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('d', 'g', 9, 't', '', 'PENDING_SCAN')`,
		`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status) VALUES ('d', 'g', 9, 't', 'e9', 'SCANNED', '')`,
	}
	for i, q := range invalidInserts {
		if _, err := s.db.ExecContext(ctx, q); err == nil {
			t.Fatalf("constraint check #%d succeeded unexpectedly: %s", i+1, q)
		}
	}
}

// Test 2: Normal restart preserves watermark, rolled-up counts, out-of-prefix ledger state, and startup health signals.
func TestSequenceLedger_02_NormalRestartPreservesWatermarkAndLedger(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_02.db")

	s1 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}

	ev1 := makeValidCanonicalEvent(201, "tenant-a", "proc", "process", "INFO", nil)
	ev2 := makeValidCanonicalEvent(202, "tenant-a", "proc", "process", "INFO", nil)
	if err := s1.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	if err := s1.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	ev3 := makeLedgerTestFinding(203, "tenant-a", ev1.EventID, "CRITICAL")
	if err := s1.Store(ctx, ev3); err != nil {
		t.Fatal(err)
	}

	if err := s1.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}

	devID, genID := s1.GetDeviceID(), s1.GetStreamGenerationID()
	sum1, err := s1.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum1.Watermarks) != 1 || sum1.Watermarks[0].ContiguousPrefixSeq != 1 || sum1.Watermarks[0].ScannedTotal != 1 || !sum1.Blocked {
		t.Fatalf("unexpected pre-restart ledger summary: %+v", sum1)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen cleanly and attach health notifier before Init to observe persisted startup blockage signal.
	s2 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	spy := &mockSignalRecorder{}
	s2.SetHealthNotifier(spy)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if s2.GetDeviceID() != devID || s2.GetStreamGenerationID() != genID {
		t.Fatalf("identity changed across restart")
	}
	sum2, err := s2.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum2.Watermarks) != 1 || sum2.Watermarks[0].ContiguousPrefixSeq != 1 || sum2.Watermarks[0].ScannedTotal != 1 {
		t.Fatalf("watermark did not survive restart cleanly: %+v", sum2.Watermarks)
	}
	if len(sum2.Gaps) != 0 || len(sum2.States) != 2 {
		t.Fatalf("expected 0 gaps and 2 active ledger rows across restart, got gaps=%d states=%d", len(sum2.Gaps), len(sum2.States))
	}
	if spy.countState(health.StorageStatePrefixBlocked) != 1 {
		t.Fatalf("expected startup SEQUENCE_PREFIX_BLOCKED signal across restart, got %+v", spy.snapshot())
	}

	d2, _, _ := s2.GetSequenceDisposition(ctx, devID, genID, 2)
	d3, _, _ := s2.GetSequenceDisposition(ctx, devID, genID, 3)
	if d2 != SequenceDispositionPendingScan || d3 != SequenceDispositionNonScannable {
		t.Fatalf("dispositions mutated on restart: seq2=%q seq3=%q", d2, d3)
	}
}

// Test 3: Multiple devices and multiple stream generations remain strictly isolated.
func TestSequenceLedger_03_MultiDeviceAndMultiGenerationIsolation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_03.db")

	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Gen 1: seq=1 PENDING_SCAN, seq=2 SCANNED -> W1 = 0
	evG1_1 := makeValidCanonicalEvent(301, "tenant-1", "fs", "filesystem", "INFO", nil)
	evG1_2 := makeValidCanonicalEvent(302, "tenant-1", "fs", "filesystem", "INFO", nil)
	_ = s.Store(ctx, evG1_1)
	_ = s.Store(ctx, evG1_2)
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evG1_2, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	gen1 := s.GetStreamGenerationID()

	// Rotate to Gen 2: seq=1, seq=2 SCANNED -> W2 advances to 2 without disturbing Gen 1!
	_, gen2, err := s.ResetStreamGeneration(ctx, "isolation_test")
	if err != nil {
		t.Fatal(err)
	}
	evG2_1 := makeValidCanonicalEvent(303, "tenant-1", "fs", "filesystem", "INFO", nil)
	evG2_2 := makeValidCanonicalEvent(304, "tenant-1", "fs", "filesystem", "INFO", nil)
	_ = s.Store(ctx, evG2_1)
	_ = s.Store(ctx, evG2_2)
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evG2_1, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evG2_2, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}

	// Second independent device + generation tracked simultaneously in SQLite.
	otherDev, otherGen := "device-remote-b", uuid.New().String()
	otherEv1 := makeValidCanonicalEvent(305, "tenant-2", "net", "network", "INFO", nil)
	rawOther, _ := otherEv1.Serialize()
	for _, stmt := range []struct {
		q    string
		args []interface{}
	}{
		{
			`INSERT INTO events (event_id, device_id, stream_generation_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 1, 'INFO', ?, 'PENDING')`,
			[]interface{}{otherEv1.EventID, otherDev, otherGen, string(rawOther)},
		},
		{
			`INSERT INTO detection_status_watermarks (device_id, stream_generation_id, contiguous_prefix_seq, scanned_total) VALUES (?, ?, 0, 0)`,
			[]interface{}{otherDev, otherGen},
		},
		{
			`INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status) VALUES (?, ?, 1, 'tenant-2', ?, 'PENDING_SCAN', '')`,
			[]interface{}{otherDev, otherGen, otherEv1.EventID},
		},
	} {
		if _, err = s.db.ExecContext(ctx, stmt.q, stmt.args...); err != nil {
			t.Fatal(err)
		}
	}
	otherRec := &interfaces.ScanStatusRecord{
		Status:             "COMPLETE_NO_FINDINGS",
		SourceEventID:      otherEv1.EventID,
		TenantID:           "tenant-2",
		DeviceID:           otherDev,
		StreamGenerationID: otherGen,
		SeqNo:              1,
		TotalRules:         2,
		RulesEvaluated:     2,
	}
	if err := s.StoreScanStatus(ctx, otherRec); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byStream := make(map[string]StreamWatermarkRecord)
	for _, w := range sum.Watermarks {
		byStream[w.DeviceID+"|"+w.StreamGenerationID] = w
	}
	wGen1 := byStream[s.GetDeviceID()+"|"+gen1]
	wGen2 := byStream[s.GetDeviceID()+"|"+gen2]
	wOther := byStream[otherDev+"|"+otherGen]

	if wGen1.ContiguousPrefixSeq != 0 || wGen1.ScannedTotal != 0 || wGen1.PendingScanRows != 1 || wGen1.OutOfPrefixTerminalRows != 1 {
		t.Fatalf("gen1 state polluted: %+v", wGen1)
	}
	if wGen2.ContiguousPrefixSeq != 2 || wGen2.ScannedTotal != 2 || wGen2.OutOfPrefixRows != 0 {
		t.Fatalf("gen2 state incorrect: %+v", wGen2)
	}
	if wOther.ContiguousPrefixSeq != 1 || wOther.ScannedTotal != 1 || wOther.OutOfPrefixRows != 0 {
		t.Fatalf("other device state incorrect: %+v", wOther)
	}
}

// Test 4: Scan completion transitions PENDING_SCAN to SCANNED transactionally.
func TestSequenceLedger_04_ScanCompletionTransitionsPendingToScanned(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_04.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(401, "tenant-a", "proc", "process", "INFO", nil)
	ev2 := makeValidCanonicalEvent(402, "tenant-a", "proc", "process", "INFO", nil)
	_ = s.Store(ctx, ev1)
	_ = s.Store(ctx, ev2)

	// Scan ev2 first while ev1 is still PENDING_SCAN so SCANNED is directly observable in ledger row.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, "PARTIAL_SCAN_RULE_TIMEOUT")); err != nil {
		t.Fatal(err)
	}
	d2, st2, err := s.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, 2)
	if err != nil || d2 != SequenceDispositionScanned || st2 != "PARTIAL_SCAN_RULE_TIMEOUT" {
		t.Fatalf("expected seq=2 SCANNED(PARTIAL_SCAN_RULE_TIMEOUT), got disp=%q st=%q err=%v", d2, st2, err)
	}

	// Scan ev1 -> now both seq=1 and seq=2 retire cleanly into watermark=2, scanned_total=2.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	d1After, _, _ := s.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, 1)
	d2After, _, _ := s.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, 2)
	if d1After != "WATERMARK_RETIRED" || d2After != "WATERMARK_RETIRED" {
		t.Fatalf("expected WATERMARK_RETIRED for seq 1 & 2, got %q / %q", d1After, d2After)
	}
}

// Test 5: Failed scan-status persistence (validation mismatch, tx failure, quota emergency)
// never transitions disposition to SCANNED and never advances watermark.
func TestSequenceLedger_05_FailedScanStatusDoesNotAdvanceWatermark(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_05.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(501, "tenant-a", "proc", "process", "INFO", nil)
	evFinding := makeLedgerTestFinding(502, "tenant-a", ev1.EventID, "CRITICAL")
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, evFinding); err != nil {
		t.Fatal(err)
	}

	// (a) Validation mismatches must fail closed without advancing watermark.
	badTenant := scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")
	badTenant.TenantID = "wrong-tenant"
	if err := s.StoreScanStatus(ctx, badTenant); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit for wrong tenant, got %v", err)
	}

	badDev := scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")
	badDev.DeviceID = "wrong-device"
	if err := s.StoreScanStatus(ctx, badDev); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit for wrong device, got %v", err)
	}

	badGen := scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")
	badGen.StreamGenerationID = uuid.New().String()
	if err := s.StoreScanStatus(ctx, badGen); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit for wrong generation, got %v", err)
	}

	badSeq := scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")
	badSeq.SeqNo = 99
	if err := s.StoreScanStatus(ctx, badSeq); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit for wrong seq_no, got %v", err)
	}

	nonScannableStatus := scanStatusRecordForEvent(evFinding, "COMPLETE_NO_FINDINGS")
	if err := s.StoreScanStatus(ctx, nonScannableStatus); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit targeting NON_SCANNABLE finding, got %v", err)
	}

	// (b) Commit fault during StoreScanStatus must roll back BOTH scan_status and disposition.
	s.testFaultInjectScanStatusCommit = func() error { return errors.New("simulated disk io failure") }
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")); !errors.Is(err, ErrStoreUncertain) {
		t.Fatalf("expected ErrStoreUncertain on commit fault, got %v", err)
	}
	s.testFaultInjectScanStatusCommit = nil

	if _, err := s.GetScanStatusRecord(ctx, ev1.TenantID, ev1.EventID); !errors.Is(err, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("expected no persisted scan status after commit failure, got %v", err)
	}
	d1, _, _ := s.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, ev1.SeqNo)
	if d1 != SequenceDispositionPendingScan {
		t.Fatalf("expected seq=1 to stay PENDING_SCAN after failed StoreScanStatus, got %q", d1)
	}

	// (c) STORAGE_EMERGENCY pre-commit rejection of COMPLETE_NO_FINDINGS keeps disposition PENDING_SCAN.
	seedEmergencyStorage(t, s, 256*1024)
	evBlocked := makeValidCanonicalEvent(503, "tenant-a", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evBlocked); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evBlocked, "COMPLETE_NO_FINDINGS")); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected STORAGE_EMERGENCY rejection of INFO scan status, got %v", err)
	}
	dBlocked, _, _ := s.GetSequenceDisposition(ctx, evBlocked.DeviceID, evBlocked.StreamGenerationID, evBlocked.SeqNo)
	if dBlocked != SequenceDispositionPendingScan {
		t.Fatalf("expected rejected scan status to keep PENDING_SCAN, got %q", dBlocked)
	}
}

// Test 6: Quota pruning marks genuinely unscanned events PRUNED_UNSCANNED atomically and folds watermark.
func TestSequenceLedger_06_QuotaPruningRecordsPrunedUnscannedAtomically(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_06.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Verify pruning + watermark advancement rolls back together cleanly on commit failure.
	rbPath := filepath.Join(t.TempDir(), "seq_06_rollback.db")
	sRB := NewSQLiteStorage(rbPath, "", 512*1024)
	if err := sRB.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRB.Close()
	evRB := makeValidCanonicalEvent(699, "tenant-a", "fs", "filesystem", "INFO", map[string]interface{}{"pad": strings.Repeat("R", 1024)})
	if err := sRB.Store(ctx, evRB); err != nil {
		t.Fatal(err)
	}
	sRB.mu.Lock()
	sRB.testFaultInjectWatermarkCommit = func() error { return errors.New("prune tx abort") }
	_, rbErr := sRB.pruneQuotaBatchLocked(ctx, "INFO", 10)
	sRB.testFaultInjectWatermarkCommit = nil
	sRB.mu.Unlock()
	if rbErr == nil {
		t.Fatal("expected prune transaction to fail on injected watermark commit fault")
	}
	var rbEvents int
	_ = sRB.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE event_id = ?", evRB.EventID).Scan(&rbEvents)
	dRB, _, _ := sRB.GetSequenceDisposition(ctx, evRB.DeviceID, evRB.StreamGenerationID, 1)
	sumRB, _ := sRB.InspectSequenceLedger(ctx)
	if rbEvents != 1 || dRB != SequenceDispositionPendingScan || sumRB.Watermarks[0].ContiguousPrefixSeq != 0 {
		t.Fatalf("prune rollback leaked state: events=%d disp=%q wm=%+v", rbEvents, dRB, sumRB.Watermarks[0])
	}

	// seq=1 CRITICAL PENDING_SCAN blocks W=0; seq=2 INFO PENDING_SCAN gets pruned.
	ev1 := makeValidCanonicalEvent(601, "tenant-a", "proc", "process", "CRITICAL", nil)
	ev2 := makeValidCanonicalEvent(602, "tenant-a", "fs", "filesystem", "INFO", map[string]interface{}{"pad": strings.Repeat("P", 4096)})
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}

	s.mu.Lock()
	pruned, err := s.pruneQuotaBatchLocked(ctx, "INFO", 10)
	s.mu.Unlock()
	if err != nil || pruned != 1 {
		t.Fatalf("expected 1 INFO row pruned, got n=%d err=%v", pruned, err)
	}

	d2, _, _ := s.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, ev2.SeqNo)
	if d2 != SequenceDispositionPrunedUnscanned {
		t.Fatalf("expected pruned unscanned seq=2 disposition PRUNED_UNSCANNED, got %q", d2)
	}

	// Now scan seq=1 -> W advances through seq=1 (SCANNED) + seq=2 (PRUNED_UNSCANNED) = 2.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	sum, err := s.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w := sum.Watermarks[0]
	if w.ContiguousPrefixSeq != 2 || w.ScannedTotal != 1 || w.PrunedUnscannedTotal != 1 {
		t.Fatalf("expected W=2 (scanned=1, pruned_unscanned=1), got %+v", w)
	}
}

// Test 7: Existing scan status is NEVER converted to PRUNED_UNSCANNED when raw event is quota-pruned.
func TestSequenceLedger_07_ExistingScanStatusNeverOverwrittenAsPrunedUnscanned(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_07.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Block W at seq=1 so seq=2 (INFO, SCANNED) remains visible in detection_sequence_states when pruned!
	ev1 := makeValidCanonicalEvent(701, "tenant-a", "proc", "process", "CRITICAL", nil)
	ev2 := makeValidCanonicalEvent(702, "tenant-a", "fs", "filesystem", "INFO", map[string]interface{}{"pad": strings.Repeat("Z", 2048)})
	ev3 := makeValidCanonicalEvent(703, "tenant-a", "fs", "filesystem", "INFO", map[string]interface{}{"pad": strings.Repeat("Z", 2048)})
	_ = s.Store(ctx, ev1)
	_ = s.Store(ctx, ev2)
	_ = s.Store(ctx, ev3)

	// Only ev2 is scanned; ev3 remains PENDING_SCAN.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, "PARTIAL_SCAN_BUDGET_EXCEEDED")); err != nil {
		t.Fatal(err)
	}

	s.mu.Lock()
	pruned, err := s.pruneQuotaBatchLocked(ctx, "INFO", 10)
	s.mu.Unlock()
	if err != nil || pruned != 2 {
		t.Fatalf("expected 2 INFO raw events pruned, got n=%d err=%v", pruned, err)
	}

	// ev2 MUST stay SCANNED (NOT PRUNED_UNSCANNED); ev3 becomes PRUNED_UNSCANNED!
	d2, st2, _ := s.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, 2)
	d3, _, _ := s.GetSequenceDisposition(ctx, ev3.DeviceID, ev3.StreamGenerationID, 3)
	if d2 != SequenceDispositionScanned || st2 != "PARTIAL_SCAN_BUDGET_EXCEEDED" {
		t.Fatalf("existing SCANNED row was overwritten on raw prune: disp=%q st=%q", d2, st2)
	}
	if d3 != SequenceDispositionPrunedUnscanned {
		t.Fatalf("unscanned INFO row expected PRUNED_UNSCANNED, got %q", d3)
	}
	if got, err := s.GetScanStatusRecord(ctx, ev2.TenantID, ev2.EventID); err != nil || got.Status != "PARTIAL_SCAN_BUDGET_EXCEEDED" {
		t.Fatalf("detection_scan_status altered or removed on raw prune: rec=%+v err=%v", got, err)
	}
}

// Test 8: Moving events to DLQ preserves their existing sequence disposition across restarts.
func TestSequenceLedger_08_DLQMovementPreservesDisposition(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_08.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	ev1 := makeValidCanonicalEvent(801, "tenant-a", "proc", "process", "INFO", nil)
	ev2 := makeValidCanonicalEvent(802, "tenant-a", "proc", "process", "INFO", nil)
	_ = s.Store(ctx, ev1)
	_ = s.Store(ctx, ev2)
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, "COMPLETE_NO_FINDINGS"))

	if err := s.MoveToDLQ(ctx, ev1, "http_400", "rejected"); err != nil {
		t.Fatal(err)
	}
	if err := s.MoveToDLQ(ctx, ev2, "http_409_stream_conflict", "conflict"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s2 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	d1, _, _ := s2.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, 1)
	d2, st2, _ := s2.GetSequenceDisposition(ctx, ev2.DeviceID, ev2.StreamGenerationID, 2)
	if d1 != SequenceDispositionPendingScan || d2 != SequenceDispositionScanned || st2 != "COMPLETE_NO_FINDINGS" {
		t.Fatalf("DLQ movement altered dispositions: d1=%q d2=%q st2=%q", d1, d2, st2)
	}
	sum, _ := s2.InspectSequenceLedger(ctx)
	if sum.Watermarks[0].ContiguousPrefixSeq != 0 {
		t.Fatalf("expected W=0 because DLQ ev1 remains PENDING_SCAN, got %+v", sum.Watermarks[0])
	}
}

// Test 9: RemoveEvent (HTTP 202 acceptance) never marks PENDING_SCAN as SCANNED or advances watermark.
func TestSequenceLedger_09_HTTP202RemoveEventDoesNotImplyScanCompletion(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_09.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(901, "tenant-a", "proc", "process", "INFO", nil)
	ev2 := makeValidCanonicalEvent(902, "tenant-a", "proc", "process", "INFO", nil)
	_ = s.Store(ctx, ev1)
	_ = s.Store(ctx, ev2)
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, "COMPLETE_NO_FINDINGS"))

	// Forwarder deletes ev1 after HTTP 202 before ev1 ever got scanned!
	if err := s.RemoveEvent(ctx, ev1.EventID); err != nil {
		t.Fatal(err)
	}

	d1, _, _ := s.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, 1)
	if d1 != SequenceDispositionPendingScan {
		t.Fatalf("RemoveEvent improperly transitioned PENDING_SCAN to %q", d1)
	}
	if _, err := s.GetScanStatusRecord(ctx, ev1.TenantID, ev1.EventID); !errors.Is(err, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("RemoveEvent must not invent detection_scan_status row, got err=%v", err)
	}
	sum, _ := s.InspectSequenceLedger(ctx)
	if sum.Watermarks[0].ContiguousPrefixSeq != 0 || !sum.Blocked || sum.TotalOutOfPrefixTerminal != 1 {
		t.Fatalf("expected W=0 and blocked out_of_prefix_terminal=1 after HTTP 202 RemoveEvent, got %+v", sum)
	}

	// Only real StoreScanStatus on ev1 resolves the block and advances W to 2.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "FAILED")); err != nil {
		t.Fatal(err)
	}
	sum2, _ := s.InspectSequenceLedger(ctx)
	if sum2.Watermarks[0].ContiguousPrefixSeq != 2 || sum2.Watermarks[0].ScannedTotal != 2 || sum2.Blocked {
		t.Fatalf("expected W=2 unblocked after real scan status, got %+v", sum2)
	}
}

// Test 10: Out-of-order terminal dispositions never jump past missing or pending sequences to MAX(seq_no).
func TestSequenceLedger_10_OutOfOrderTerminalsDoNotJumpWatermark(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_10.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var seqs []*events.CanonicalEvent
	for i := 1; i <= 5; i++ {
		var ev *events.CanonicalEvent
		if i == 5 {
			ev = makeLedgerTestFinding(1000+i, "tenant-a", seqs[0].EventID, "CRITICAL")
		} else {
			ev = makeValidCanonicalEvent(1000+i, "tenant-a", "proc", "process", "INFO", nil)
		}
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, ev)
	}

	// Mark seq 2 and seq 4 SCANNED (while seq 5 is NON_SCANNABLE) and keep 1 & 3 PENDING_SCAN.
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(seqs[1], "COMPLETE_NO_FINDINGS"))
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(seqs[3], "COMPLETE_NO_FINDINGS"))

	sum, _ := s.InspectSequenceLedger(ctx)
	if sum.Watermarks[0].ContiguousPrefixSeq != 0 {
		t.Fatalf("watermark jumped past seq=1 pending: got %d", sum.Watermarks[0].ContiguousPrefixSeq)
	}

	// Scan seq 1 -> W must stop cleanly at 2, NEVER jumping over seq 3 to seq 5.
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(seqs[0], "COMPLETE_NO_FINDINGS"))
	sum2, _ := s.InspectSequenceLedger(ctx)
	w := sum2.Watermarks[0]
	if w.ContiguousPrefixSeq != 2 || w.ScannedTotal != 2 || w.BlockedAtSeq != 3 {
		t.Fatalf("expected W=2 stopping at seq=3, got %+v", w)
	}
	if len(sum2.States) != 3 { // seq 3 (PENDING_SCAN), 4 (SCANNED), 5 (NON_SCANNABLE)
		t.Fatalf("expected 3 remaining out-of-prefix states, got %+v", sum2.States)
	}
}

// Test 11: Pending earlier sequence blocks later sequences and surfaces blockage via health and resource reporting.
func TestSequenceLedger_11_PendingEarlierSequenceBlocksLaterAndSurfacesTelemetry(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_11.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	spy := &mockSignalRecorder{}
	s.SetHealthNotifier(spy)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(1101, "tenant-a", "proc", "process", "INFO", nil)
	_ = s.Store(ctx, ev1)
	for i := 2; i <= 6; i++ {
		ev := makeValidCanonicalEvent(1100+i, "tenant-a", "proc", "process", "INFO", nil)
		_ = s.Store(ctx, ev)
		if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev, "COMPLETE_NO_FINDINGS")); err != nil {
			t.Fatal(err)
		}
	}

	sum, _ := s.InspectSequenceLedger(ctx)
	if !sum.Blocked || sum.BlockReason != SequenceDispositionPendingScan || sum.TotalOutOfPrefixTerminal != 5 || sum.Watermarks[0].BlockedAtSeq != 1 {
		t.Fatalf("expected blockage behind seq=1 with 5 out-of-prefix terminal rows, got %+v", sum)
	}
	if spy.countState(health.StorageStatePrefixBlocked) == 0 {
		t.Fatalf("expected health SEQUENCE_PREFIX_BLOCKED signal, got %+v", spy.snapshot())
	}

	// Unblock seq=1 -> contiguous advancement 0 -> 6 + recovery notification!
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	sum2, _ := s.InspectSequenceLedger(ctx)
	if sum2.Blocked || sum2.Watermarks[0].ContiguousPrefixSeq != 6 || sum2.Watermarks[0].ScannedTotal != 6 || sum2.TotalOutOfPrefixTerminal != 0 {
		t.Fatalf("expected unblocked W=6, got %+v", sum2)
	}
	if spy.countState(health.StorageStatePrefixRecovered) == 0 {
		t.Fatalf("expected health SEQUENCE_PREFIX_RECOVERED signal, got %+v", spy.snapshot())
	}
}

// Test 12: Unresolved legacy historical gaps use compact range representation, ignore aggregate drops,
// and block watermark advancement across migrations, restarts, and new events.
func TestSequenceLedger_12_LegacyUnresolvedGapBlocksAdvancement(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_12.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	devID := "legacy-dev-gap"
	ev1 := makeValidCanonicalEvent(1201, "tenant-a", "proc", "process", "INFO", nil)
	ev4996 := makeValidCanonicalEvent(1202, "tenant-a", "proc", "process", "INFO", nil)
	ev4997DLQ := makeValidCanonicalEvent(1203, "tenant-a", "proc", "process", "INFO", nil)
	ev4998Pending := makeValidCanonicalEvent(1204, "tenant-a", "proc", "process", "INFO", nil)
	ev4999Finding := makeLedgerTestFinding(1205, "tenant-a", ev1.EventID, "CRITICAL")
	b1, _ := ev1.Serialize()
	b4996, _ := ev4996.Serialize()
	b4997, _ := ev4997DLQ.Serialize()
	b4998, _ := ev4998Pending.Serialize()
	b4999, _ := ev4999Finding.Serialize()

	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE agent_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			device_id TEXT NOT NULL,
			next_seq_no INTEGER NOT NULL DEFAULT 1,
			schema_version TEXT NOT NULL,
			dropped_total INTEGER NOT NULL DEFAULT 0,
			dropped_info INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE events (
			event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL,
			severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL,
			attempt_count INTEGER DEFAULT 0, next_attempt_at DATETIME, created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(device_id, seq_no)
		);
		CREATE TABLE dead_letter_queue (
			event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL,
			payload TEXT NOT NULL, failure_type TEXT NOT NULL, failure_reason TEXT NOT NULL,
			first_seen DATETIME NOT NULL, permanently_failed_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE detection_scan_status (
			status_id TEXT PRIMARY KEY, source_event_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
			scan_status TEXT NOT NULL, total_rules INTEGER NOT NULL, rules_evaluated INTEGER NOT NULL,
			rules_skipped INTEGER NOT NULL, rules_timed_out INTEGER NOT NULL, findings_count INTEGER NOT NULL,
			partial_reasons TEXT NOT NULL, errors TEXT NOT NULL, duration_ms INTEGER NOT NULL,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(tenant_id, source_event_id)
		);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
			source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL,
			last_event_id TEXT NOT NULL, loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]',
			finding_ids_truncated INTEGER NOT NULL DEFAULT 0, saturated_overflow INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		-- Aggregate drop counts say 4994 events pruned: migration MUST NOT infer missing 2..4995 from aggregate counts!
		INSERT INTO agent_state (id, device_id, next_seq_no, schema_version, dropped_total, dropped_info)
		VALUES (1, ?, 5000, '1.0.0', 4994, 4994);
		INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason)
		VALUES (?, 'tenant-a', 'proc', 'QUOTA_PRUNED', 'INFO', 2, 4995, 4994, 'old-id', 'quota');
	`, devID, devID)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []struct {
		q    string
		args []interface{}
	}{
		{
			`INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, 1, 'INFO', ?, 'PENDING'), (?, ?, 4996, 'INFO', ?, 'PENDING'), (?, ?, 4998, 'INFO', ?, 'PENDING'), (?, ?, 4999, 'CRITICAL', ?, 'PENDING')`,
			[]interface{}{ev1.EventID, devID, string(b1), ev4996.EventID, devID, string(b4996), ev4998Pending.EventID, devID, string(b4998), ev4999Finding.EventID, devID, string(b4999)},
		},
		{
			`INSERT INTO dead_letter_queue (event_id, device_id, seq_no, payload, failure_type, failure_reason, first_seen) VALUES (?, ?, 4997, ?, 'http_400', 'legacy dlq', '2026-11-01 00:00:00')`,
			[]interface{}{ev4997DLQ.EventID, devID, string(b4997)},
		},
		{
			`INSERT INTO detection_scan_status (status_id, source_event_id, tenant_id, scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out, findings_count, partial_reasons, errors, duration_ms) VALUES ('st-1', ?, 'tenant-a', 'COMPLETE_NO_FINDINGS', 2, 2, 0, 0, 0, '[]', '[]', 2), ('st-4996', ?, 'tenant-a', 'COMPLETE_WITH_FINDINGS', 2, 2, 0, 0, 1, '[]', '[]', 2)`,
			[]interface{}{ev1.EventID, ev4996.EventID},
		},
	} {
		if _, err = rawDB.ExecContext(ctx, stmt.q, stmt.args...); err != nil {
			t.Fatal(err)
		}
	}
	_ = rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 20*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("legacy gap migration failed: %v", err)
	}
	defer s.Close()

	sum, err := s.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Gaps) != 1 || sum.Gaps[0].SeqStart != 2 || sum.Gaps[0].SeqEnd != 4995 || sum.Gaps[0].Disposition != SequenceDispositionLegacyUnresolved {
		t.Fatalf("expected 1 compact gap [2..4995] LEGACY_UNRESOLVED without materializing 4994 rows, got %+v", sum.Gaps)
	}
	if sum.TotalLegacyGapSequences != 4994 {
		t.Fatalf("expected TotalLegacyGapSequences=4994, got %d", sum.TotalLegacyGapSequences)
	}
	// seq=1 retires into W=1, then stops cleanly at gap start=2!
	w := sum.Watermarks[0]
	if w.ContiguousPrefixSeq != 1 || w.ScannedTotal != 1 || w.BlockedAtSeq != 2 || w.BlockReason != "LEGACY_UNRESOLVED_GAP" {
		t.Fatalf("expected W=1 blocked at gap=2, got %+v", w)
	}
	d4996, _, _ := s.GetSequenceDisposition(ctx, devID, s.GetStreamGenerationID(), 4996)
	d4997, _, _ := s.GetSequenceDisposition(ctx, devID, s.GetStreamGenerationID(), 4997)
	d4998, _, _ := s.GetSequenceDisposition(ctx, devID, s.GetStreamGenerationID(), 4998)
	d4999, _, _ := s.GetSequenceDisposition(ctx, devID, s.GetStreamGenerationID(), 4999)
	if d4996 != SequenceDispositionScanned || d4997 != SequenceDispositionLegacyUnresolved ||
		d4998 != SequenceDispositionPendingScan || d4999 != SequenceDispositionNonScannable {
		t.Fatalf("unexpected migrated dispositions: 4996=%q 4997=%q 4998=%q 4999=%q", d4996, d4997, d4998, d4999)
	}

	// New event seq=5000 stored and scanned still must NOT jump W past 1!
	ev5000 := makeValidCanonicalEvent(1206, "tenant-a", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, ev5000); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev5000, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	sumAfter, _ := s.InspectSequenceLedger(ctx)
	if sumAfter.Watermarks[0].ContiguousPrefixSeq != 1 || sumAfter.TotalLegacyGapSequences != 4994 || !sumAfter.Blocked {
		t.Fatalf("new scanned seq=5000 illegally jumped W past gap: got %+v", sumAfter)
	}
}

// Test 13: Watermark advancement folds terminal counts without double-counting across retries and restarts.
func TestSequenceLedger_13_WatermarkAdvancementFoldsCountsWithoutDoubleCounting(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_13.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	ev1 := makeValidCanonicalEvent(1301, "tenant-a", "proc", "process", "CRITICAL", nil) // seq 1 SCANNED
	ev2 := makeValidCanonicalEvent(1302, "tenant-a", "fs", "filesystem", "INFO", map[string]interface{}{"pad": strings.Repeat("A", 1024)})
	ev3 := makeLedgerTestFinding(1303, "tenant-a", ev1.EventID, "CRITICAL")              // seq 3 NON_SCANNABLE
	ev4 := makeValidCanonicalEvent(1304, "tenant-a", "proc", "process", "CRITICAL", nil) // seq 4 SCANNED
	for _, ev := range []*events.CanonicalEvent{ev1, ev2, ev3, ev4} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	// Mark seq 4 SCANNED first (idempotent retry twice before W advances past it).
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev4, "COMPLETE_NO_FINDINGS"))
	_ = s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev4, "COMPLETE_NO_FINDINGS"))

	// Prune unscanned ev2 while seq=1 still blocks.
	s.mu.Lock()
	if _, err := s.pruneQuotaBatchLocked(ctx, "INFO", 10); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	// Complete seq=1 -> folds seq 1 (SCANNED), 2 (PRUNED_UNSCANNED), 3 (NON_SCANNABLE), 4 (SCANNED) -> W=4.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	// Replay already-watermarked seq 1 & seq 4 statuses after retirement -> must NOT double-count!
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev4, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s2 := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	sum, _ := s2.InspectSequenceLedger(ctx)
	w := sum.Watermarks[0]
	if w.ContiguousPrefixSeq != 4 || w.ScannedTotal != 2 || w.PrunedUnscannedTotal != 1 || w.NonScannableTotal != 1 || len(sum.States) != 0 {
		t.Fatalf("unexpected folded counts (double-count/leak): w=%+v states=%+v", w, sum.States)
	}
	if w.ScannedTotal+w.PrunedUnscannedTotal+w.NonScannableTotal != w.ContiguousPrefixSeq {
		t.Fatalf("partition invariant violated: %+v", w)
	}
}

// Test 14: Ledger row deletion and watermark update roll back atomically on transaction failure.
func TestSequenceLedger_14_LedgerDeletionAndWatermarkUpdateRollBackTogether(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_14.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(1401, "tenant-a", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}

	// Inject failure inside advanceWatermarkTx AFTER watermark UPDATE + ledger DELETE, right BEFORE tx.Commit().
	s.testFaultInjectWatermarkCommit = func() error {
		return errors.New("simulated crash during watermark commit")
	}
	err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS"))
	if !errors.Is(err, ErrStoreUncertain) {
		t.Fatalf("expected ErrStoreUncertain on injected watermark fault, got %v", err)
	}
	s.testFaultInjectWatermarkCommit = nil

	// Both watermark update AND ledger deletion AND scan status insert must have rolled back cleanly!
	d1, _, getErr := s.GetSequenceDisposition(ctx, ev1.DeviceID, ev1.StreamGenerationID, 1)
	if getErr != nil || d1 != SequenceDispositionPendingScan {
		t.Fatalf("ledger row deletion did not roll back with watermark failure: disp=%q err=%v", d1, getErr)
	}
	if _, stErr := s.GetScanStatusRecord(ctx, ev1.TenantID, ev1.EventID); !errors.Is(stErr, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("scan_status leaked after rollback: %v", stErr)
	}
	sum, _ := s.InspectSequenceLedger(ctx)
	if sum.Watermarks[0].ContiguousPrefixSeq != 0 || sum.Watermarks[0].ScannedTotal != 0 {
		t.Fatalf("watermark counters did not roll back: %+v", sum.Watermarks[0])
	}

	// Retry cleanly -> now commits W=1, scanned_total=1, and retires seq=1 row together.
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_NO_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	sum2, _ := s.InspectSequenceLedger(ctx)
	if sum2.Watermarks[0].ContiguousPrefixSeq != 1 || sum2.Watermarks[0].ScannedTotal != 1 || len(sum2.States) != 0 {
		t.Fatalf("retry after rollback failed to commit atomically: %+v", sum2)
	}
}

// Test 15: Interrupted crashes and restarts during legacy migration preserve stream_generation_id and sequence identity.
func TestSequenceLedger_15_CrashRestartDuringMigrationPreservesSequenceIdentity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_15.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ev1 := makeValidCanonicalEvent(1501, "tenant-a", "proc", "process", "INFO", nil)
	ev3 := makeValidCanonicalEvent(1503, "tenant-a", "proc", "process", "INFO", nil)
	ev4DLQ := makeValidCanonicalEvent(1504, "tenant-a", "proc", "process", "INFO", nil)
	b1, _ := ev1.Serialize()
	b3, _ := ev3.Serialize()
	b4, _ := ev4DLQ.Serialize()
	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1, schema_version TEXT NOT NULL);
		CREATE TABLE events (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, attempt_count INTEGER DEFAULT 0, next_attempt_at DATETIME, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(device_id, seq_no));
		CREATE TABLE dead_letter_queue (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, payload TEXT NOT NULL, failure_type TEXT NOT NULL, failure_reason TEXT NOT NULL, first_seen DATETIME NOT NULL, permanently_failed_at DATETIME DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE detection_scan_status (status_id TEXT PRIMARY KEY, source_event_id TEXT NOT NULL, tenant_id TEXT NOT NULL, scan_status TEXT NOT NULL, total_rules INTEGER NOT NULL, rules_evaluated INTEGER NOT NULL, rules_skipped INTEGER NOT NULL, rules_timed_out INTEGER NOT NULL, findings_count INTEGER NOT NULL, partial_reasons TEXT NOT NULL, errors TEXT NOT NULL, duration_ms INTEGER NOT NULL, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(tenant_id, source_event_id));
		INSERT INTO agent_state (id, device_id, next_seq_no, schema_version) VALUES (1, 'legacy-crash-dev', 5, '1.0.0');
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy-crash-dev', 1, 'INFO', ?, 'PENDING'), (?, 'legacy-crash-dev', 3, 'INFO', ?, 'PENDING');
		INSERT INTO dead_letter_queue (event_id, device_id, seq_no, payload, failure_type, failure_reason, first_seen) VALUES (?, 'legacy-crash-dev', 4, ?, 'http_400', 'err', '2026-11-01 00:00:00');
		INSERT INTO detection_scan_status (status_id, source_event_id, tenant_id, scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out, findings_count, partial_reasons, errors, duration_ms) VALUES ('st-1501', ?, 'tenant-a', 'COMPLETE_NO_FINDINGS', 1, 1, 0, 0, 0, '[]', '[]', 1);
	`, ev1.EventID, string(b1), ev3.EventID, string(b3), ev4DLQ.EventID, string(b4), ev1.EventID)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// Phase A: Crash inside identity commit -> rolls back cleanly.
	sCrash1 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	sCrash1.testFaultInjectIdentityCommit = func() error { return errors.New("crash in identity migration") }
	if err := sCrash1.Init(ctx); err == nil {
		t.Fatal("expected identity fault")
	}

	// Phase B: Identity commits once, crash during sequence-ledger migration commit -> preserves stream_generation_id and next_seq_no!
	sCrash2 := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	sCrash2.testFaultInjectSequenceMigrationCommit = func() error { return errors.New("crash in sequence ledger migration") }
	if err := sCrash2.Init(ctx); err == nil {
		t.Fatal("expected sequence migration fault")
	}
	committedGenAfterCrash2 := sCrash2.GetStreamGenerationID()
	if committedGenAfterCrash2 == "" {
		t.Fatal("expected identity migration stream_generation_id to stay recorded across sequence migration rollback")
	}

	// Phase C: Clean restart completes sequence migration once without regenerating stream_generation_id.
	sRecover := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := sRecover.Init(ctx); err != nil {
		t.Fatalf("recovery Init failed: %v", err)
	}
	if sRecover.GetStreamGenerationID() != committedGenAfterCrash2 {
		t.Fatalf("stream_generation_id mutated on migration retry: want %q got %q", committedGenAfterCrash2, sRecover.GetStreamGenerationID())
	}
	var nextSeq int64
	_ = sRecover.db.QueryRowContext(ctx, "SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&nextSeq)
	if nextSeq != 5 {
		t.Fatalf("next_seq_no mutated across migration retry: got %d want 5", nextSeq)
	}
	sum, _ := sRecover.InspectSequenceLedger(ctx)
	if !sum.SequenceLedgerMigrated || sum.Watermarks[0].ContiguousPrefixSeq != 1 || len(sum.Gaps) != 1 || sum.Gaps[0].SeqStart != 2 || sum.Gaps[0].SeqEnd != 2 {
		t.Fatalf("unexpected recovered sequence ledger state: %+v", sum)
	}
	_ = sRecover.Close()

	// Phase D: Repeated restart stays 100% idempotent.
	sRepeat := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := sRepeat.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRepeat.Close()
	sumRepeat, _ := sRepeat.InspectSequenceLedger(ctx)
	if sRepeat.GetStreamGenerationID() != committedGenAfterCrash2 || sumRepeat.Watermarks[0].ScannedTotal != 1 || len(sumRepeat.States) != 2 {
		t.Fatalf("repeated restart mutated ledger state: %+v", sumRepeat)
	}
}

// Test 16: Duplicate Store retries and DLQ retries never allocate duplicate sequence-state entries.
func TestSequenceLedger_16_DuplicateRetriesDoNotAllocateDuplicateEntries(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_16.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ts := time.Now().UTC().Truncate(time.Second)
	ev := makeValidCanonicalEvent(1601, "tenant-a", "proc", "process", "INFO", map[string]interface{}{"cmd": "whoami"})
	ev.OccurredAt = ts
	if err := s.Store(ctx, ev); err != nil {
		t.Fatal(err)
	}

	retry := makeValidCanonicalEvent(1601, "tenant-a", "proc", "process", "INFO", map[string]interface{}{"cmd": "whoami"})
	retry.OccurredAt = ts
	if err := s.Store(ctx, retry); err != nil {
		t.Fatalf("idempotent Store retry failed: %v", err)
	}
	if retry.SeqNo != 1 || retry.DeviceID != ev.DeviceID || retry.StreamGenerationID != ev.StreamGenerationID {
		t.Fatalf("retry altered stream identity: %+v vs %+v", retry, ev)
	}

	// Also verify idempotent Store retry after event moves to DLQ.
	if err := s.MoveToDLQ(ctx, ev, "http_400", "bad schema"); err != nil {
		t.Fatal(err)
	}
	retryAfterDLQ := makeValidCanonicalEvent(1601, "tenant-a", "proc", "process", "INFO", map[string]interface{}{"cmd": "whoami"})
	retryAfterDLQ.OccurredAt = ts
	if err := s.Store(ctx, retryAfterDLQ); err != nil {
		t.Fatalf("idempotent Store retry after DLQ failed: %v", err)
	}

	var nextSeq, ledgerCount int64
	_ = s.db.QueryRowContext(ctx, "SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&nextSeq)
	_ = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_sequence_states").Scan(&ledgerCount)
	if nextSeq != 2 || ledgerCount != 1 {
		t.Fatalf("duplicate retry mutated sequence allocation or ledger rows: next_seq=%d ledger=%d", nextSeq, ledgerCount)
	}

	// Verify DB PK forbids inserting a second row for identical (device_id, stream_generation_id, 1).
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition)
		VALUES (?, ?, 1, 'tenant-a', 'conflict-ev', 'PENDING_SCAN')
	`, ev.DeviceID, ev.StreamGenerationID); err == nil {
		t.Fatalf("expected PK violation on duplicate (device_id, stream_generation_id, seq_no)")
	}
}
