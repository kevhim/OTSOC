package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func openTestGroupWriterStorage(t *testing.T, quotaBytes int64, enabled bool) *SQLiteStorage {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "gw_test.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = enabled
	s := NewSQLiteStorageWithGroupWriter(dbPath, "", quotaBytes, cfg)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("init SQLiteStorage (enabled=%v): %v", enabled, err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func TestGroupWriter_DisabledByDefault_AndRuntimeRollback(t *testing.T) {
	ctx := context.Background()
	sDefault := NewSQLiteStorage(filepath.Join(t.TempDir(), "default.db"), "", 50*1024*1024)
	if err := sDefault.Init(ctx); err != nil {
		t.Fatalf("init default storage: %v", err)
	}
	defer sDefault.Close()

	if sDefault.WriterEnabled() {
		t.Fatalf("expected SQLiteGroupWriter to be disabled by default")
	}
	if sDefault.WriterMode() != WriterModeDisabledLegacySync {
		t.Fatalf("expected WriterMode %q, got %q", WriterModeDisabledLegacySync, sDefault.WriterMode())
	}
	diag := sDefault.WriterDiagnostics()
	if diag.Enabled || diag.Active {
		t.Fatalf("expected disabled default diagnostics, got %+v", diag)
	}

	// Verify runtime opt-in + rollback under concurrent load preserves sequence integrity & data.
	var seqWG sync.WaitGroup
	var errCount atomic.Int64
	for g := 0; g < 4; g++ {
		seqWG.Add(1)
		go func(gid int) {
			defer seqWG.Done()
			for k := 0; k < 25; k++ {
				ev := makeValidCanonicalEvent(gid*1000+k+1, "tenant-roll", "proc", "process", "INFO", map[string]interface{}{"k": k})
				if err := sDefault.Store(ctx, ev); err != nil {
					errCount.Add(1)
					t.Errorf("store %s failed during runtime toggle: %v", ev.EventID, err)
				}
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond)
	if err := sDefault.SetGroupWriterEnabled(ctx, true); err != nil {
		t.Fatalf("enable group writer at runtime: %v", err)
	}
	if !sDefault.WriterEnabled() || sDefault.WriterMode() != WriterModeSQLiteGroupWriter {
		t.Fatalf("expected active group writer after SetGroupWriterEnabled(true), got mode=%q", sDefault.WriterMode())
	}
	time.Sleep(15 * time.Millisecond)
	if err := sDefault.SetGroupWriterEnabled(ctx, false); err != nil {
		t.Fatalf("disable group writer rollback at runtime: %v", err)
	}
	if sDefault.WriterEnabled() || sDefault.WriterMode() != WriterModeDisabledLegacySync {
		t.Fatalf("expected legacy sync mode after rollback, got mode=%q", sDefault.WriterMode())
	}

	seqWG.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("unexpected write errors during runtime toggle: %d", errCount.Load())
	}

	var storedCount int
	if err := sDefault.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&storedCount); err != nil {
		t.Fatalf("count stored events: %v", err)
	}
	if storedCount != 100 {
		t.Fatalf("expected all 100 events durably committed across toggles, got %d", storedCount)
	}
}

func TestGroupWriter_ConcurrentWritesGroupFormation_AndMailboxBound256(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)
	if !s.WriterEnabled() {
		t.Fatalf("expected WriterEnabled true")
	}

	const workers = 32
	const perWorker = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)

	for wIdx := 0; wIdx < workers; wIdx++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				ev := makeValidCanonicalEvent(10000+wid*100+i, "tenant-gw", "net", "network", "INFO", map[string]interface{}{"wid": wid, "i": i})
				if err := s.Store(ctx, ev); err != nil {
					errs <- fmt.Errorf("worker %d item %d: %w", wid, i, err)
					return
				}
				if ev.SeqNo <= 0 || ev.DeviceID == "" || ev.StreamGenerationID == "" {
					errs <- fmt.Errorf("worker %d item %d missing assigned identity/seq: %+v", wid, i, ev)
					return
				}
			}
		}(wIdx)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	diag := s.WriterDiagnostics()
	if diag.QueueCap != DefaultGroupWriterQueueCap {
		t.Fatalf("expected QueueCap %d, got %d", DefaultGroupWriterQueueCap, diag.QueueCap)
	}
	if diag.MaxBatchSize != DefaultGroupWriterMaxBatchSize {
		t.Fatalf("expected MaxBatchSize %d, got %d", DefaultGroupWriterMaxBatchSize, diag.MaxBatchSize)
	}
	if diag.CommitCount == 0 || diag.OpsPerTxAvg <= 1.0 || diag.GroupCoalescedBatches == 0 {
		t.Fatalf("expected genuine group coalescing (>1 ops/tx), got %+v", diag)
	}

	// Verify strict contiguous sequence numbering 1..256 in SQLite.
	var count int
	var minSeq, maxSeq int64
	if err := s.GetDB().QueryRowContext(ctx, `SELECT COUNT(*), MIN(seq_no), MAX(seq_no) FROM events`).Scan(&count, &minSeq, &maxSeq); err != nil {
		t.Fatal(err)
	}
	if count != workers*perWorker || minSeq != 1 || maxSeq != workers*perWorker {
		t.Fatalf("unexpected sequence allocation: count=%d min=%d max=%d", count, minSeq, maxSeq)
	}
}

func TestGroupWriter_SavepointIsolation_PrerequisitePropagation_AndMultiTenant(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)
	w := s.activeWriter()
	if w == nil {
		t.Fatal("expected active writer")
	}

	// Pre-seed Tenant B source + scan status so Tenant B ops in the mixed batch succeed cleanly.
	evBSeed := makeValidCanonicalEvent(20001, "tenant-b", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, evBSeed); err != nil {
		t.Fatalf("seed tenant-b event: %v", err)
	}
	recBSeed := &interfaces.ScanStatusRecord{
		Status:             "COMPLETE_NO_FINDINGS",
		SourceEventID:      evBSeed.EventID,
		TenantID:           "tenant-b",
		DeviceID:           evBSeed.DeviceID,
		StreamGenerationID: evBSeed.StreamGenerationID,
		SeqNo:              evBSeed.SeqNo,
		TotalRules:         10,
		RulesEvaluated:     10,
		DurationMS:         2,
	}
	if err := s.StoreScanStatus(ctx, recBSeed); err != nil {
		t.Fatalf("seed tenant-b scan status: %v", err)
	}

	// Construct bad Tenant A source event (forged DeviceID -> fails before commit).
	badEvA := makeValidCanonicalEvent(20010, "tenant-a", "fs", "filesystem", "INFO", nil)
	badEvA.DeviceID = "forged-wrong-device"

	goodEvA := makeValidCanonicalEvent(20011, "tenant-a", "fs", "filesystem", "INFO", nil)

	// Dependent standalone finding in Tenant A referencing failed badEvA (Parity Gap 5).
	findingA := makeValidCanonicalEvent(20012, "tenant-a", "yarax", events.CategoryDetectionFinding, "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []interface{}{badEvA.EventID},
	})

	// Dependent ScanStatus for badEvA in Tenant A (must fail via prerequisite propagation).
	recADep := &interfaces.ScanStatusRecord{
		Status:         "COMPLETE_NO_FINDINGS",
		SourceEventID:  badEvA.EventID,
		TenantID:       "tenant-a",
		TotalRules:     5,
		RulesEvaluated: 5,
		DurationMS:     1,
	}

	// Valid independent ScanStatus for goodEvA in Tenant A (must succeed!).
	recAOk := &interfaces.ScanStatusRecord{
		Status:         "COMPLETE_NO_FINDINGS",
		SourceEventID:  goodEvA.EventID,
		TenantID:       "tenant-a",
		TotalRules:     5,
		RulesEvaluated: 5,
		DurationMS:     1,
	}

	// Tenant A Ack referencing failed badEvA's status_id (must fail via prerequisite propagation).
	ackAOp := &writeOp{
		kind:     opAckScanStatuses,
		tenantID: "tenant-a",
		deviceID: s.GetDeviceID(),
		ackTargets: []interfaces.ScanStatusAckTarget{
			{StatusID: deterministicScanStatusID("tenant-a", badEvA.EventID)},
		},
	}

	// Tenant B independent ops in the same unit (must NOT be poisoned by Tenant A failure).
	statusB := deterministicScanStatusID("tenant-b", evBSeed.EventID)
	ackBOp := &writeOp{
		kind:       opAckScanStatuses,
		tenantID:   "tenant-b",
		deviceID:   s.GetDeviceID(),
		ackTargets: []interfaces.ScanStatusAckTarget{{StatusID: statusB}},
	}

	batchOps := []*writeOp{
		{
			kind:       opStoreEvents,
			eventsList: []*events.CanonicalEvent{badEvA, goodEvA, findingA},
		},
		{
			kind:        opStoreScanStatuses,
			scanRecords: []*interfaces.ScanStatusRecord{recADep, recAOk},
		},
		ackAOp,
		ackBOp,
	}
	for _, op := range batchOps {
		op.ctx = ctx
		op.enqueuedAt = time.Now()
		op.done = make(chan writeOpResult, 1)
		op.state.Store(opStatePickedUp)
	}

	w.executeGroupUnit(batchOps)

	resEvents := <-batchOps[0].done
	resStatuses := <-batchOps[1].done
	resAckA := <-batchOps[2].done
	resAckB := <-batchOps[3].done

	if resEvents.err != nil {
		t.Fatalf("unexpected batch wrapper error: %v", resEvents.err)
	}
	if len(resEvents.itemErrs) != 3 {
		t.Fatalf("expected 3 item errors, got %d", len(resEvents.itemErrs))
	}
	if !errors.Is(resEvents.itemErrs[0], ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected badEvA failure, got %v", resEvents.itemErrs[0])
	}
	if badEvA.SeqNo != 0 || badEvA.StreamGenerationID != "" {
		t.Fatalf("rolled-back badEvA must not expose mutated seq/gen: %+v", badEvA)
	}
	if resEvents.itemErrs[1] != nil {
		t.Fatalf("expected goodEvA to commit cleanly under SAVEPOINT isolation, got %v", resEvents.itemErrs[1])
	}
	if !errors.Is(resEvents.itemErrs[2], ErrStoreFailedBeforeCommit) || !strings.Contains(resEvents.itemErrs[2].Error(), "prerequisite") {
		t.Fatalf("expected standalone findingA referencing failed badEvA to fail prerequisite propagation, got %v", resEvents.itemErrs[2])
	}

	if !errors.Is(resStatuses.itemErrs[0], ErrStoreFailedBeforeCommit) || !strings.Contains(resStatuses.itemErrs[0].Error(), "prerequisite") {
		t.Fatalf("expected recADep to fail prerequisite propagation, got %v", resStatuses.itemErrs[0])
	}
	if resStatuses.itemErrs[1] != nil {
		t.Fatalf("expected recAOk for goodEvA in same SAVEPOINT batch to succeed, got %v", resStatuses.itemErrs[1])
	}

	if resAckA.err == nil || !strings.Contains(resAckA.err.Error(), "prerequisite") {
		t.Fatalf("expected ackAOp for failed status to fail prerequisite propagation, got %v", resAckA.err)
	}
	if resAckB.err != nil {
		t.Fatalf("expected tenant-b AckScanStatusBatch in same group commit to succeed independently, got %v", resAckB.err)
	}

	if diag := s.WriterDiagnostics(); diag.SavepointFallbacks == 0 {
		t.Fatalf("expected SavepointFallbacks > 0, got %+v", diag)
	}
	ackedB, err := s.IsScanStatusCompactable(ctx, "tenant-b", evBSeed.EventID)
	if err != nil || !ackedB {
		t.Fatalf("expected tenant-b scan status ACK committed, acked=%v err=%v", ackedB, err)
	}
}

func TestGroupWriter_DuplicateEventAndDLQIdempotency_AndIdentityRejection(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)
	fixedNow := time.Date(2026, 12, 12, 10, 0, 3, 0, time.UTC)
	s.SetClock(func() time.Time { return fixedNow })

	ev1 := makeValidCanonicalEvent(30001, "tenant-dup", "fs", "filesystem", "INFO", map[string]interface{}{"k": "v1"})
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatalf("initial store: %v", err)
	}

	// Retry duplicate with cleared transport fields -> succeeds & hydrates original identity/seq_no.
	retrySame := makeValidCanonicalEvent(30001, "tenant-dup", "fs", "filesystem", "INFO", map[string]interface{}{"k": "v1"})
	retrySame.OccurredAt = ev1.OccurredAt
	if err := s.Store(ctx, retrySame); err != nil {
		t.Fatalf("idempotent retry failed: %v", err)
	}
	if retrySame.SeqNo != ev1.SeqNo || retrySame.DeviceID != ev1.DeviceID || retrySame.StreamGenerationID != ev1.StreamGenerationID {
		t.Fatalf("expected retry hydration %+v, got %+v", ev1, retrySame)
	}

	// Conflicting payload on same EventID must fail before commit.
	conflictEv := makeValidCanonicalEvent(30001, "tenant-dup", "fs", "filesystem", "WARNING", map[string]interface{}{"k": "tampered"})
	if err := s.Store(ctx, conflictEv); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected conflicting payload error ErrStoreFailedBeforeCommit, got %v", err)
	}

	// Reject mismatched StreamGenerationID.
	badGenEv := makeValidCanonicalEvent(30002, "tenant-dup", "fs", "filesystem", "INFO", nil)
	badGenEv.StreamGenerationID = makeValidUUID(999999)
	if err := s.Store(ctx, badGenEv); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected wrong generation error, got %v", err)
	}

	// MarkFailed updates attempt_count & next_attempt_at via writer without holding s.mu.
	fixedNow = time.Date(2026, 12, 12, 10, 0, 3, 7, time.UTC) // UnixNano % 10 == 7 -> deterministic 7s jitter
	s.SetClock(func() time.Time { return fixedNow })
	if err := s.MarkFailed(ctx, ev1.EventID, 0, errors.New("temp error")); err != nil {
		t.Fatalf("MarkFailed via writer: %v", err)
	}
	var att int
	var nextAt time.Time
	if err := s.GetDB().QueryRowContext(ctx, `SELECT attempt_count, next_attempt_at FROM events WHERE event_id = ?`, ev1.EventID).Scan(&att, &nextAt); err != nil {
		t.Fatal(err)
	}
	// attempt=1 -> backoff=10s + jitter(7s) => 10:00:20Z
	wantNext := time.Date(2026, 12, 12, 10, 0, 20, 0, time.UTC)
	if att != 1 || !nextAt.UTC().Equal(wantNext) {
		t.Fatalf("unexpected MarkFailed state: attempt=%d next_attempt_at=%s want=%s", att, nextAt.UTC().Format(time.RFC3339), wantNext.Format(time.RFC3339))
	}

	// MoveToDLQ + DLQ idempotency + mismatch rejection.
	if err := s.MoveToDLQ(ctx, ev1, "test_dlq", "reason"); err != nil {
		t.Fatalf("MoveToDLQ via writer: %v", err)
	}
	dlqReplay := makeValidCanonicalEvent(30001, "tenant-dup", "fs", "filesystem", "INFO", map[string]interface{}{"k": "v1"})
	dlqReplay.OccurredAt = ev1.OccurredAt
	if err := s.Store(ctx, dlqReplay); err != nil {
		t.Fatalf("expected DLQ idempotent replay to succeed, got %v", err)
	}
	dlqConflict := makeValidCanonicalEvent(30001, "tenant-dup", "fs", "filesystem", "INFO", map[string]interface{}{"k": "changed"})
	if err := s.Store(ctx, dlqConflict); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected DLQ conflicting payload error, got %v", err)
	}
}

func TestGroupWriter_StandaloneFindingEvidenceIndexing_AndExplicitUnknownSequence(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)

	src := makeValidCanonicalEvent(31001, "tenant-ev", "fs", "filesystem", "INFO", nil)
	finding := makeValidCanonicalEvent(31002, "tenant-ev", "yarax", events.CategoryDetectionFinding, "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []interface{}{src.EventID},
	})
	errs, batchErr := s.StoreBatch(ctx, []*events.CanonicalEvent{src, finding})
	if batchErr != nil || errs[0] != nil || errs[1] != nil {
		t.Fatalf("storeBatch src+finding failed: batchErr=%v errs=%v", batchErr, errs)
	}

	refs, err := s.InspectFindingEvidenceForTenant(ctx, "tenant-ev", finding.EventID)
	if err != nil || len(refs) != 1 || refs[0].EvidenceState != "ACTIVE" || refs[0].SourceEventID != src.EventID {
		t.Fatalf("expected ACTIVE evidence ref for standalone finding in group writer, got refs=%+v err=%v", refs, err)
	}

	if err := s.RemoveEvent(ctx, src.EventID); err != nil {
		t.Fatalf("RemoveEvent via group writer: %v", err)
	}
	refs, err = s.InspectFindingEvidenceForTenant(ctx, "tenant-ev", finding.EventID)
	if err != nil || len(refs) != 1 || refs[0].EvidenceState != "FORWARDED_ACKED" {
		t.Fatalf("expected FORWARDED_ACKED after RemoveEvent, got refs=%+v err=%v", refs, err)
	}

	// Parity Gap 6: Explicit unknown sequence coordinates must be rejected with "unknown sequence".
	errUnknown := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:             "COMPLETE_NO_FINDINGS",
		SourceEventID:      makeValidUUID(31999),
		TenantID:           "tenant-ev",
		DeviceID:           s.GetDeviceID(),
		StreamGenerationID: s.GetStreamGenerationID(),
		SeqNo:              9999,
		TotalRules:         4,
		RulesEvaluated:     4,
	})
	if !errors.Is(errUnknown, ErrStoreFailedBeforeCommit) || !strings.Contains(errUnknown.Error(), "unknown sequence") {
		t.Fatalf("expected explicit unknown sequence rejection, got %v", errUnknown)
	}
}

func TestGroupWriter_MixedSeverityQuotaEmergencySplit_AndOverflowAttribution(t *testing.T) {
	ctx := context.Background()
	const quota = 256 * 1024
	s := openTestGroupWriterStorage(t, quota, true)
	recSig := &mockSignalRecorder{}
	s.SetHealthNotifier(recSig)

	seedEmergencyStorage(t, s, quota)

	// Force storage beyond quota while remaining clean for mixed batch check.
	pad := strings.Repeat("M", 16*1024)
	infoEv := makeValidCanonicalEvent(40001, "tenant-q", "fs", "filesystem", "INFO", map[string]interface{}{"pad": pad})
	critEv := makeValidCanonicalEvent(40002, "tenant-q", "yarax", events.CategoryDetectionFinding, "CRITICAL", map[string]interface{}{"pad": pad})

	errs, batchErr := s.StoreBatch(ctx, []*events.CanonicalEvent{infoEv, critEv})
	if batchErr != nil {
		t.Fatalf("unexpected batch error on mixed quota split: %v", batchErr)
	}
	if !errors.Is(errs[0], ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected non-critical INFO event rejected under STORAGE_EMERGENCY, got %v", errs[0])
	}
	if errs[1] != nil {
		t.Fatalf("expected CRITICAL event to bypass emergency quota & commit cleanly, got %v", errs[1])
	}

	// Verify mixed ScanStatusBatch: COMPLETE_NO_FINDINGS (INFO) rejected while FAILED (CRITICAL) for scannable source commits!
	critScannable := makeValidCanonicalEvent(40003, "tenant-q", "proc", "process", "CRITICAL", map[string]interface{}{"pad": pad})
	if err := s.Store(ctx, critScannable); err != nil {
		t.Fatalf("expected critical scannable event to bypass emergency quota, got %v", err)
	}
	statusInfo := &interfaces.ScanStatusRecord{
		Status:        "COMPLETE_NO_FINDINGS",
		SourceEventID: makeValidUUID(40901),
		TenantID:      "tenant-q",
		TotalRules:    5,
	}
	statusCrit := &interfaces.ScanStatusRecord{
		Status:        "FAILED",
		SourceEventID: critScannable.EventID,
		TenantID:      "tenant-q",
		TotalRules:    5,
		Errors:        []string{"scanner timeout"},
	}
	stErrs, stBatchErr := s.StoreScanStatusBatch(ctx, []*interfaces.ScanStatusRecord{statusInfo, statusCrit})
	if stBatchErr != nil {
		t.Fatalf("unexpected scan status batch error: %v", stBatchErr)
	}
	if !errors.Is(stErrs[0], ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected non-critical scan status rejected under emergency quota, got %v", stErrs[0])
	}
	if stErrs[1] != nil {
		t.Fatalf("expected critical FAILED scan status to commit cleanly under emergency quota, got %v", stErrs[1])
	}

	lossSum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatalf("InspectLossSummary: %v", err)
	}
	if lossSum.RejectedBeforeCommitTotal < 2 || lossSum.EmergencySaturationWritesTotal < 1 {
		t.Fatalf("expected rejected_before_commit_total>=2 and emergency_saturation_writes_total>=1, got %+v", lossSum)
	}
}

func TestGroupWriter_ScanStatusIntegrity_PayloadResetJitterConflictAndPermanentFailure(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)
	baseNow := time.Date(2026, 12, 12, 12, 0, 7, 7, time.UTC) // UnixNano % 10 == 7s jitter
	s.SetClock(func() time.Time { return baseNow })

	ev := makeValidCanonicalEvent(41001, "tenant-ss", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, ev); err != nil {
		t.Fatal(err)
	}
	rec := &interfaces.ScanStatusRecord{
		Status:         "COMPLETE_NO_FINDINGS",
		SourceEventID:  ev.EventID,
		TenantID:       "tenant-ss",
		TotalRules:     10,
		RulesEvaluated: 10,
		DurationMS:     12,
	}
	if err := s.StoreScanStatus(ctx, rec); err != nil {
		t.Fatal(err)
	}

	pending, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("expected 1 pending scan status, got %d err=%v", len(pending), err)
	}
	sha1, err := pending[0].PayloadSHA256()
	if err != nil {
		t.Fatal(err)
	}

	// Mark transport failed -> bounded retry wait with %10s jitter (10s + 7s = 17s => 12:00:24Z).
	if err := s.MarkScanStatusTransportFailed(ctx, "tenant-ss", []interfaces.ScanStatusAckTarget{{StatusID: pending[0].StatusID, PayloadSHA256: sha1}}, 0, errors.New("timeout")); err != nil {
		t.Fatal(err)
	}
	var trState string
	var nextTS time.Time
	if err := s.GetDB().QueryRowContext(ctx, `SELECT transport_state, next_transport_attempt_at FROM detection_scan_status WHERE status_id = ?`, pending[0].StatusID).Scan(&trState, &nextTS); err != nil {
		t.Fatal(err)
	}
	wantRetryTS := time.Date(2026, 12, 12, 12, 0, 24, 0, time.UTC)
	if trState != interfaces.ScanStatusTransportStateRetryWait || !nextTS.UTC().Equal(wantRetryTS) {
		t.Fatalf("unexpected retry state=%q nextTS=%s want=%s", trState, nextTS.UTC().Format(time.RFC3339), wantRetryTS.Format(time.RFC3339))
	}

	// Mark conflict, verify conflict state, then overwrite with changed payload -> MUST reset all 8 columns!
	if err := s.MarkScanStatusTransportConflict(ctx, "tenant-ss", pending[0].StatusID, sha1, "server_409"); err != nil {
		t.Fatal(err)
	}
	rec.Status = "COMPLETE_WITH_FINDINGS"
	rec.FindingsCount = 1
	if err := s.StoreScanStatus(ctx, rec); err != nil {
		t.Fatal(err)
	}

	var statusAcked, attCount, trConflict int
	var ackedAt, nextAt, lastErr, confReason sql.NullString
	var finalState string
	if err := s.GetDB().QueryRowContext(ctx, `
		SELECT status_acked, status_acked_at, transport_attempt_count, next_transport_attempt_at,
		       last_transport_error, transport_conflict, transport_conflict_reason, transport_state
		FROM detection_scan_status WHERE status_id = ?
	`, pending[0].StatusID).Scan(&statusAcked, &ackedAt, &attCount, &nextAt, &lastErr, &trConflict, &confReason, &finalState); err != nil {
		t.Fatal(err)
	}
	if statusAcked != 0 || ackedAt.Valid || attCount != 0 || nextAt.Valid || lastErr.String != "" || trConflict != 0 || confReason.String != "" || finalState != "PENDING" {
		t.Fatalf("expected ALL 8 transport/conflict columns reset on payload mutation, got acked=%d att=%d conf=%d state=%q err=%q reason=%q",
			statusAcked, attCount, trConflict, finalState, lastErr.String, confReason.String)
	}

	// Stale hash ACK must NOT ACK mutated row; matching hash ACK commits.
	if err := s.AckScanStatusBatch(ctx, "tenant-ss", ev.DeviceID, []interfaces.ScanStatusAckTarget{{StatusID: pending[0].StatusID, PayloadSHA256: sha1}}); err != nil {
		t.Fatal(err)
	}
	compactable, _ := s.IsScanStatusCompactable(ctx, "tenant-ss", ev.EventID)
	if compactable {
		t.Fatalf("expected stale SHA256 ACK to be ignored")
	}

	pending2, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pending2) != 1 {
		t.Fatalf("expected mutated status re-queried as pending, got %d err=%v", len(pending2), err)
	}
	sha2, _ := pending2[0].PayloadSHA256()
	if err := s.AckScanStatusBatch(ctx, "tenant-ss", ev.DeviceID, []interfaces.ScanStatusAckTarget{{StatusID: pending2[0].StatusID, PayloadSHA256: sha2}}); err != nil {
		t.Fatal(err)
	}
	compactable, _ = s.IsScanStatusCompactable(ctx, "tenant-ss", ev.EventID)
	if !compactable {
		t.Fatalf("expected matching SHA256 ACK to mark status ACKed")
	}

	// Permanent failure -> RecoverScanStatusesForRetry via writer.
	ev2 := makeValidCanonicalEvent(41002, "tenant-ss", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status: "COMPLETE_NO_FINDINGS", SourceEventID: ev2.EventID, TenantID: "tenant-ss", TotalRules: 1, RulesEvaluated: 1,
	}); err != nil {
		t.Fatal(err)
	}
	sid2 := deterministicScanStatusID("tenant-ss", ev2.EventID)
	if err := s.MarkScanStatusTransportPermanentFailure(ctx, "tenant-ss", sid2, "", interfaces.ScanStatusTransportStatePermanentRejected, "400"); err != nil {
		t.Fatal(err)
	}
	recovN, err := s.RecoverScanStatusesForRetry(ctx, "tenant-ss", []string{interfaces.ScanStatusTransportStatePermanentRejected}, []string{sid2})
	if err != nil || recovN != 1 {
		t.Fatalf("expected 1 recovered permanent failure via writer, got n=%d err=%v", recovN, err)
	}
}

func TestGroupWriter_PreCommitVsUncertainErrors_AndCallerCancellationBeforeAfterPickup(t *testing.T) {
	ctx := context.Background()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)

	// 1. Pre-commit fault -> ErrStoreFailedBeforeCommit, 0 rows stored.
	s.testFaultInjectWriterBeforeCommit = func() error { return errors.New("pre-commit fault") }
	evPre := makeValidCanonicalEvent(42001, "tenant-err", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, evPre); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit, got %v", err)
	}
	s.testFaultInjectWriterBeforeCommit = nil

	// 2. Tx commit fault -> ErrStoreUncertain, 0 rows stored.
	s.testFaultInjectWriterTxCommit = func() error { return errors.New("commit fault") }
	evUnc := makeValidCanonicalEvent(42002, "tenant-err", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, evUnc); !errors.Is(err, ErrStoreUncertain) {
		t.Fatalf("expected ErrStoreUncertain on commit fault, got %v", err)
	}

	// 3. After-commit fault -> ErrStoreUncertain, row WAS committed durably.
	s.testFaultInjectWriterTxCommit = nil
	s.testFaultInjectWriterAfterCommit = func() error { return errors.New("after-commit link drop") }
	evAfter := makeValidCanonicalEvent(42003, "tenant-err", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, evAfter); !errors.Is(err, ErrStoreUncertain) {
		t.Fatalf("expected ErrStoreUncertain on after-commit fault, got %v", err)
	}
	s.testFaultInjectWriterAfterCommit = nil
	var cntAfter int
	_ = s.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, evAfter.EventID).Scan(&cntAfter)
	if cntAfter != 1 {
		t.Fatalf("expected after-commit row durably present, count=%d", cntAfter)
	}

	// 4. Cancellation BEFORE pickup vs AFTER pickup.
	enteredCommit := make(chan struct{})
	releaseCommit := make(chan struct{})
	var barrierOnce sync.Once
	s.testFaultInjectWriterTxCommit = func() error {
		barrierOnce.Do(func() {
			close(enteredCommit)
			<-releaseCommit
		})
		return nil
	}

	blockerEv := makeValidCanonicalEvent(42010, "tenant-cancel", "fs", "filesystem", "INFO", nil)
	afterPickupCtx, afterPickupCancel := context.WithCancel(context.Background())
	afterDone := make(chan error, 1)
	go func() {
		afterDone <- s.Store(afterPickupCtx, blockerEv)
	}()

	<-enteredCommit // blockerEv is picked up & paused right before tx.Commit()!
	// Cancel caller AFTER pickup AND enqueue a second event cancelled BEFORE pickup.
	afterPickupCancel()

	// Saturate queue or queue before-pickup waiter while writer is stalled?
	// Notice writerLoop is stalled inside tryFastGroupCommit, so any newly enqueued event stays opStateQueued!
	beforePickupEv := makeValidCanonicalEvent(42011, "tenant-cancel", "fs", "filesystem", "INFO", nil)
	beforePickupCtx, beforePickupCancel := context.WithCancel(context.Background())
	beforeDone := make(chan error, 1)
	go func() {
		beforeDone <- s.Store(beforePickupCtx, beforePickupEv)
	}()
	time.Sleep(15 * time.Millisecond)
	beforePickupCancel()

	beforeErr := <-beforeDone
	if !errors.Is(beforeErr, ErrStoreFailedBeforeCommit) || !errors.Is(beforeErr, context.Canceled) {
		t.Fatalf("expected pre-pickup cancellation to return ErrStoreFailedBeforeCommit+Canceled, got %v", beforeErr)
	}

	// Now release blockerEv's commit: afterPickup caller MUST receive real commit outcome (nil).
	close(releaseCommit)
	if err := <-afterDone; err != nil {
		t.Fatalf("expected post-pickup canceled caller to receive actual commit result nil, got %v", err)
	}
	s.testFaultInjectWriterTxCommit = nil

	var cntBlocker, cntBefore int
	_ = s.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, blockerEv.EventID).Scan(&cntBlocker)
	_ = s.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, beforePickupEv.EventID).Scan(&cntBefore)
	if cntBlocker != 1 || cntBefore != 0 {
		t.Fatalf("unexpected persistence after cancel test: blocker=%d beforePickup=%d", cntBlocker, cntBefore)
	}
}

func TestGroupWriter_ConcurrentRetentionReadiness_LockHierarchyNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s := openTestGroupWriterStorage(t, 50*1024*1024, true)

	var wg sync.WaitGroup
	errs := make(chan error, 64)

	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				ev := makeValidCanonicalEvent(43000+wid*100+j, "tenant-lock", "proc", "process", "INFO", nil)
				if err := s.Store(ctx, ev); err != nil {
					errs <- err
					return
				}
				if j%5 == 0 {
					_ = s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
						Status: "COMPLETE_NO_FINDINGS", SourceEventID: ev.EventID, TenantID: "tenant-lock", TotalRules: 1, RulesEvaluated: 1,
					})
				}
			}
		}(i)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if _, err := s.InspectRetentionReadinessForTenant(ctx, "tenant-lock"); err != nil {
					errs <- err
					return
				}
				if _, err := s.InspectSequenceLedger(ctx); err != nil {
					errs <- err
					return
				}
				_ = s.WriterDiagnostics()
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestGroupWriter_ShutdownBoundedDrain_DecisionH_NeverClosesUnderActiveWriter(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "shutdown_decision_h.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	cfg.ShutdownDrainTimeout = 50 * time.Millisecond

	s := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var barrierOnce sync.Once
	s.testFaultInjectWriterTxCommit = func() error {
		barrierOnce.Do(func() {
			close(entered)
			<-release
		})
		return nil
	}

	ev1 := makeValidCanonicalEvent(44001, "tenant-h", "fs", "filesystem", "INFO", nil)
	ev1Done := make(chan error, 1)
	go func() { ev1Done <- s.Store(ctx, ev1) }()

	<-entered

	// Enqueue extra operation behind stalled commit.
	ev2 := makeValidCanonicalEvent(44002, "tenant-h", "fs", "filesystem", "INFO", nil)
	ev2Done := make(chan error, 1)
	go func() { ev2Done <- s.Store(ctx, ev2) }()
	time.Sleep(15 * time.Millisecond)

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- s.CloseWithContext(context.Background()) // uses 50ms cfg.ShutdownDrainTimeout
	}()

	// Wait past the 50ms drain timeout while writerLoop is STILL stalled inside active tx.
	time.Sleep(90 * time.Millisecond)
	select {
	case cErr := <-closeDone:
		t.Fatalf("Decision H violation: CloseWithContext returned (%v) while writer was still inside active tx!", cErr)
	default:
	}

	// New submissions while closing must reject immediately.
	ev3 := makeValidCanonicalEvent(44003, "tenant-h", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, ev3); err == nil {
		t.Fatalf("expected late store during shutdown to be rejected")
	}

	// Unblock active tx -> writer finishes ev1, fails unstarted ev2 with ErrGroupWriterDrainIncomplete, exits cleanly, THEN closes DB.
	close(release)
	closeErr := <-closeDone
	if !errors.Is(closeErr, ErrGroupWriterDrainIncomplete) {
		t.Fatalf("expected ErrGroupWriterDrainIncomplete after bounded timeout expiry, got %v", closeErr)
	}
	if err := <-ev1Done; err != nil {
		t.Fatalf("expected in-flight ev1 to commit before exit, got %v", err)
	}
	if ev2Err := <-ev2Done; !errors.Is(ev2Err, ErrGroupWriterDrainIncomplete) {
		t.Fatalf("expected stalled unstarted ev2 to fail cleanly with ErrGroupWriterDrainIncomplete (not silently succeed), got %v", ev2Err)
	}

	diag := s.WriterDiagnostics()
	if !diag.ShutdownAttempted || !diag.ShutdownIncomplete || diag.ShutdownError == "" {
		t.Fatalf("expected ShutdownAttempted+ShutdownIncomplete diagnostics, got %+v", diag)
	}

	// Reopen DB and confirm ev1 persisted cleanly without DB corruption.
	reopen := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := reopen.Init(ctx); err != nil {
		t.Fatalf("reopen after Decision H incomplete drain: %v", err)
	}
	defer reopen.Close()
	var cnt1, cnt2 int
	_ = reopen.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, ev1.EventID).Scan(&cnt1)
	_ = reopen.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, ev2.EventID).Scan(&cnt2)
	if cnt1 != 1 || cnt2 != 0 {
		t.Fatalf("unexpected post-shutdown DB rows: ev1=%d ev2=%d", cnt1, cnt2)
	}
}
