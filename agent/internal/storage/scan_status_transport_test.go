package storage

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestSlice4B_Storage_TransportQueueRetryConflictAndMutationIsolation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4b_storage_transport.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	baseNow := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	s.SetClock(func() time.Time { return baseNow })
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(5001, "tenant-tx", "proc", "process", "CRITICAL", nil)
	ev2 := makeValidCanonicalEvent(5002, "tenant-tx", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, ev1); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "FAILED")); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}

	// Removing source event ev1 via HTTP 202 RemoveEvent leaves pending scan status untouched & eligible.
	if err := s.RemoveEvent(ctx, ev1.EventID); err != nil {
		t.Fatal(err)
	}

	pending, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("expected 2 pending scan statuses after RemoveEvent, got len=%d err=%v", len(pending), err)
	}
	sha1, _ := pending[0].PayloadSHA256()
	sha2, _ := pending[1].PayloadSHA256()

	// Wrong tenant/device in AckScanStatusBatch MUST NOT ACK ev1's status.
	if err := s.AckScanStatusBatch(ctx, "wrong-tenant", ev1.DeviceID, []interfaces.ScanStatusAckTarget{{
		StatusID: pending[0].StatusID, PayloadSHA256: sha1,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatusBatch(ctx, ev1.TenantID, "wrong-device", []interfaces.ScanStatusAckTarget{{
		StatusID: pending[0].StatusID, PayloadSHA256: sha1,
	}}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.IsScanStatusCompactable(ctx, ev1.TenantID, ev1.EventID); ok {
		t.Fatalf("cross-tenant or cross-device ACK succeeded unexpectedly")
	}

	// Mutating ev1's scan status BEFORE stale sha1 ACK arrives prevents stale sha1 from ACKing V2!
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, "COMPLETE_WITH_FINDINGS")); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatusBatch(ctx, ev1.TenantID, ev1.DeviceID, []interfaces.ScanStatusAckTarget{{
		StatusID: pending[0].StatusID, PayloadSHA256: sha1, // stale V1 hash
	}}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.IsScanStatusCompactable(ctx, ev1.TenantID, ev1.EventID); ok {
		t.Fatalf("stale payload SHA ACK must NOT acknowledge mutated scan status")
	}

	// Re-fetch updated V2 status and ACK with current digest -> succeeds.
	pendingAfterMut, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendingAfterMut) != 2 {
		t.Fatalf("expected 2 pending statuses, got len=%d err=%v", len(pendingAfterMut), err)
	}
	sha1V2, _ := pendingAfterMut[0].PayloadSHA256()
	if err := s.AckScanStatusBatch(ctx, ev1.TenantID, ev1.DeviceID, []interfaces.ScanStatusAckTarget{{
		StatusID: pendingAfterMut[0].StatusID, PayloadSHA256: sha1V2,
	}}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.IsScanStatusCompactable(ctx, ev1.TenantID, ev1.EventID); !ok {
		t.Fatalf("expected V2 scan status ACKed after matching SHA")
	}

	// Mark ev2 transient failure -> enters backoff window until clock advances.
	if err := s.MarkScanStatusTransportFailed(ctx, ev2.TenantID, []interfaces.ScanStatusAckTarget{{
		StatusID: pending[1].StatusID, PayloadSHA256: sha2,
	}}, 0, errors.New("http 503")); err != nil {
		t.Fatal(err)
	}
	pendingNow, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendingNow) != 0 {
		t.Fatalf("expected 0 pending statuses during backoff, got len=%d err=%v", len(pendingNow), err)
	}

	// Mutating ev2 while stale V1/V2 digest is passed to MarkScanStatusTransportConflict/Failed
	// MUST NOT quarantine or delay the newer local version!
	mutRec2 := scanStatusRecordForEvent(ev2, "PARTIAL_SCAN_RULE_TIMEOUT")
	if err := s.StoreScanStatus(ctx, mutRec2); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkScanStatusTransportConflict(ctx, ev2.TenantID, pending[1].StatusID, sha2, "stale SHA conflict"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkScanStatusTransportFailed(ctx, ev2.TenantID, []interfaces.ScanStatusAckTarget{{
		StatusID: pending[1].StatusID, PayloadSHA256: sha2,
	}}, 600, errors.New("stale 503")); err != nil {
		t.Fatal(err)
	}
	pendingAfterMut2, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendingAfterMut2) != 1 || pendingAfterMut2[0].ScanStatus != "PARTIAL_SCAN_RULE_TIMEOUT" {
		t.Fatalf("expected fresh mutated ev2 still immediately eligible despite stale failure/conflict marks, got %+v err=%v", pendingAfterMut2, err)
	}
	sha2New, _ := pendingAfterMut2[0].PayloadSHA256()

	// Advance clock -> ev2 still matches sha2New.
	s.SetClock(func() time.Time { return baseNow.Add(30 * time.Second) })
	pendingRetry, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendingRetry) != 1 || pendingRetry[0].StatusID != pending[1].StatusID {
		t.Fatalf("expected ev2 ready for retry, got %+v err=%v", pendingRetry, err)
	}
	if retrySHA, _ := pendingRetry[0].PayloadSHA256(); retrySHA != sha2New {
		t.Fatalf("retry SHA mismatch")
	}

	// Permanent conflict marker with CURRENT digest hides from pending retries while preserving status_acked = 0.
	if err := s.MarkScanStatusTransportConflict(ctx, ev2.TenantID, pending[1].StatusID, sha2New, "STATUS_ID_PAYLOAD_CONFLICT"); err != nil {
		t.Fatal(err)
	}
	pendingPostConflict, _ := s.GetPendingScanStatuses(ctx, 10)
	if len(pendingPostConflict) != 0 {
		t.Fatalf("expected conflicted row excluded from active retries, got %+v", pendingPostConflict)
	}
	if ok, _ := s.IsScanStatusCompactable(ctx, ev2.TenantID, ev2.EventID); ok {
		t.Fatalf("conflicted status must NEVER be marked status_acked = 1")
	}
}

func TestSlice4B_Storage_ConcurrentStoreAndAckUnderRace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4b_race_storage.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const n = 20
	evts := make([]*events.CanonicalEvent, 0, n)
	for i := 0; i < n; i++ {
		ev := makeValidCanonicalEvent(5200+i, "tenant-race", "proc", "process", "CRITICAL", nil)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev, "FAILED")); err != nil {
			t.Fatal(err)
		}
		evts = append(evts, ev)
	}

	pending, err := s.GetPendingScanStatuses(ctx, n)
	if err != nil || len(pending) != n {
		t.Fatalf("expected %d pending, got %d err=%v", n, len(pending), err)
	}

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		st := pending[i]
		sha, _ := st.PayloadSHA256()
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = s.AckScanStatusBatch(ctx, st.TenantID, st.DeviceID, []interfaces.ScanStatusAckTarget{{
				StatusID: st.StatusID, PayloadSHA256: sha,
			}})
		}()
		go func(idx int) {
			defer wg.Done()
			_ = s.RemoveEvent(ctx, evts[idx].EventID)
			_, _ = s.LookupScanStatus(ctx, evts[idx].TenantID, evts[idx].EventID)
		}(i)
	}
	wg.Wait()

	for _, ev := range evts {
		ok, err := s.IsScanStatusCompactable(ctx, ev.TenantID, ev.EventID)
		if err != nil || !ok {
			t.Fatalf("expected status ACKed cleanly under concurrent access for %s, ok=%v err=%v", ev.EventID, ok, err)
		}
	}
}

func TestSlice4B_Storage_OversizedRejectionAndBoundedTransportLifecycle(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4b_lifecycle.db")
	s := NewSQLiteStorage(dbPath, "", 20*1024*1024)
	baseNow := time.Date(2026, 12, 5, 16, 0, 0, 0, time.UTC)
	s.SetClock(func() time.Time { return baseNow })
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. StoreScanStatus strictly rejects oversized payload without silent truncation.
	evOver := makeValidCanonicalEvent(5401, "tenant-lc", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evOver); err != nil {
		t.Fatal(err)
	}
	hugeErr := strings.Repeat("Z", events.MaxScanStatusErrorItemBytes+1)
	overRec := scanStatusRecordForEvent(evOver, events.ScanStatusFailed)
	overRec.Errors = []string{hugeErr}
	err := s.StoreScanStatus(ctx, overRec)
	if err == nil || !errors.Is(err, events.ErrScanStatusOversized) || !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit wrapping ErrScanStatusOversized, got %v", err)
	}

	// 2. Legacy/pre-existing oversized row in SQLite is transitioned cleanly to PERMANENT_OVERSIZED
	//    on GetPendingScanStatuses while subsequent valid rows STILL return without head-of-line stalling!
	evLegacy := makeValidCanonicalEvent(5402, "tenant-lc", "proc", "process", "CRITICAL", nil)
	evValid := makeValidCanonicalEvent(5403, "tenant-lc", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evLegacy); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, evValid); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evValid, events.ScanStatusCompleteNoFindings)); err != nil {
		t.Fatal(err)
	}
	// Seed pre-bound oversized row directly into detection_scan_status (simulating upgraded legacy DB row).
	legacySID := events.DeterministicScanStatusID(evLegacy.TenantID, evLegacy.EventID)
	rawErrJSON := `["` + strings.Repeat("L", events.MaxScanStatusErrorItemBytes+64) + `"]`
	if _, dbErr := s.GetDB().ExecContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, device_id, stream_generation_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, transport_state
		) VALUES (?, ?, ?, ?, ?, ?, 'FAILED', 1, 1, 0, 0, 0, '[]', ?, 5, 'PENDING')
	`, legacySID, evLegacy.EventID, evLegacy.TenantID, evLegacy.DeviceID, evLegacy.StreamGenerationID, evLegacy.SeqNo, rawErrJSON); dbErr != nil {
		t.Fatal(dbErr)
	}

	pending, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].SourceEventID != evValid.EventID {
		t.Fatalf("expected legacy oversized row transitioned without blocking evValid, got %+v", pending)
	}

	// Verify legacy row retained intact Errors (no silent truncation), status_acked=0, transport_state=PERMANENT_OVERSIZED.
	var storedErrLen int
	var storedState string
	var storedAcked int
	if qErr := s.GetDB().QueryRowContext(ctx, `
		SELECT length(errors), transport_state, status_acked
		FROM detection_scan_status WHERE status_id = ?
	`, legacySID).Scan(&storedErrLen, &storedState, &storedAcked); qErr != nil {
		t.Fatal(qErr)
	}
	if storedState != interfaces.ScanStatusTransportStatePermanentOversized || storedAcked != 0 || storedErrLen < events.MaxScanStatusErrorItemBytes {
		t.Fatalf("expected intact PERMANENT_OVERSIZED row, got state=%s acked=%d errLen=%d", storedState, storedAcked, storedErrLen)
	}

	// 3. Repeated transient failures remain RETRY_WAIT through attempt 19 and transition to RETRY_EXHAUSTED at attempt 20.
	validTarget := interfaces.ScanStatusAckTarget{StatusID: pending[0].StatusID}
	validTarget.PayloadSHA256, _ = pending[0].PayloadSHA256()

	// Stale digest to MarkScanStatusTransportPermanentFailure must NOT halt valid row.
	if err := s.MarkScanStatusTransportPermanentFailure(ctx, "tenant-lc", pending[0].StatusID, strings.Repeat("0", 64),
		interfaces.ScanStatusTransportStatePermanentRejected, "stale permanent"); err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= 19; attempt++ {
		s.SetClock(func() time.Time { return baseNow.Add(time.Duration(attempt) * 2 * time.Hour) })
		if err := s.MarkScanStatusTransportFailed(ctx, "tenant-lc", []interfaces.ScanStatusAckTarget{validTarget}, 0, errors.New("wan outage")); err != nil {
			t.Fatal(err)
		}
	}
	// At attempt 19, once backoff elapses, status MUST still be eligible as RETRY_WAIT.
	s.SetClock(func() time.Time { return baseNow.Add(50 * time.Hour) })
	at19, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(at19) != 1 || at19[0].StatusID != pending[0].StatusID {
		t.Fatalf("expected attempt 19 still eligible after backoff, got %+v err=%v", at19, err)
	}

	// Attempt 20 transitions to RETRY_EXHAUSTED and stops automatic polling.
	if err := s.MarkScanStatusTransportFailed(ctx, "tenant-lc", []interfaces.ScanStatusAckTarget{validTarget}, 0, errors.New("wan outage")); err != nil {
		t.Fatal(err)
	}
	s.SetClock(func() time.Time { return baseNow.Add(100 * time.Hour) })
	afterExhausted, err := s.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(afterExhausted) != 0 {
		t.Fatalf("expected RETRY_EXHAUSTED status excluded from automatic polling, got %+v err=%v", afterExhausted, err)
	}

	// 4. RETRY_EXHAUSTED and PERMANENT_OVERSIZED MUST survive Close() + Init() restart intact.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	sReopen := NewSQLiteStorage(dbPath, "", 20*1024*1024)
	sReopen.SetClock(func() time.Time { return baseNow.Add(120 * time.Hour) })
	if err := sReopen.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sReopen.Close()

	afterReopen, err := sReopen.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(afterReopen) != 0 {
		t.Fatalf("expected RETRY_EXHAUSTED & PERMANENT_OVERSIZED to survive restart without auto-polling, got %+v err=%v", afterReopen, err)
	}

	// Lifecycle inspection reflects exact counts and diagnostics after restart.
	sum, err := sReopen.InspectScanStatusTransportLifecycle(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if sum.PermanentOversizedRows != 1 || sum.RetryExhaustedRows != 1 || sum.PendingRows != 0 {
		t.Fatalf("unexpected post-restart lifecycle summary counts: %+v", sum)
	}

	// Explicit operator remediation recovery re-enqueues RETRY_EXHAUSTED cleanly without affecting PERMANENT_OVERSIZED or ACKED rows.
	recovered, err := sReopen.RecoverScanStatusesForRetry(ctx, "tenant-lc", []string{interfaces.ScanStatusTransportStateRetryExhausted}, nil)
	if err != nil || recovered != 1 {
		t.Fatalf("expected 1 RETRY_EXHAUSTED status recovered, got recovered=%d err=%v", recovered, err)
	}
	readyAgain, err := sReopen.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(readyAgain) != 1 || readyAgain[0].StatusID != pending[0].StatusID {
		t.Fatalf("expected recovered status back in PENDING queue, got %+v err=%v", readyAgain, err)
	}
	if err := sReopen.AckScanStatusBatch(ctx, "tenant-lc", readyAgain[0].DeviceID, []interfaces.ScanStatusAckTarget{validTarget}); err != nil {
		t.Fatal(err)
	}
	sumAcked, err := sReopen.InspectScanStatusTransportLifecycle(ctx, 10)
	if err != nil || sumAcked.AckedRows != 1 || sumAcked.PermanentOversizedRows != 1 {
		t.Fatalf("expected ACKed=1 and PERMANENT_OVERSIZED=1 intact, got %+v err=%v", sumAcked, err)
	}

	// 5. Server Retry-After overrides 3,600s exponential cap and clamps per attempt at 86,400s with zero jitter.
	evRA := makeValidCanonicalEvent(5404, "tenant-lc", "proc", "process", "CRITICAL", nil)
	if err := sReopen.Store(ctx, evRA); err != nil {
		t.Fatal(err)
	}
	if err := sReopen.StoreScanStatus(ctx, scanStatusRecordForEvent(evRA, events.ScanStatusFailed)); err != nil {
		t.Fatal(err)
	}
	pendRA, err := sReopen.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendRA) != 1 {
		t.Fatalf("expected 1 pending Retry-After status, got %+v err=%v", pendRA, err)
	}
	raTarget := interfaces.ScanStatusAckTarget{StatusID: pendRA[0].StatusID}
	raTarget.PayloadSHA256, _ = pendRA[0].PayloadSHA256()

	raClock := time.Date(2026, 12, 6, 0, 0, 0, 123456789, time.UTC) // non-zero nanos prove jitter=0 on Retry-After
	sReopen.SetClock(func() time.Time { return raClock })
	if err := sReopen.MarkScanStatusTransportFailed(ctx, "tenant-lc", []interfaces.ScanStatusAckTarget{raTarget}, 200000, errors.New("HTTP 429")); err != nil {
		t.Fatal(err)
	}
	// Just before 86,400s (86,399s): held by per-attempt 86,400s clamp.
	sReopen.SetClock(func() time.Time { return raClock.Add(86399 * time.Second) })
	if held, _ := sReopen.GetPendingScanStatuses(ctx, 10); len(held) != 0 {
		t.Fatalf("expected Retry-After capped at 86,400s still held at +86399s")
	}
	// At exactly +86,400s (0s jitter): ready immediately despite >3,600s exponential cap.
	sReopen.SetClock(func() time.Time { return raClock.Add(86400 * time.Second) })
	if readyRA, err := sReopen.GetPendingScanStatuses(ctx, 10); err != nil || len(readyRA) != 1 || readyRA[0].StatusID != raTarget.StatusID {
		t.Fatalf("expected Retry-After status ready at +86,400s, got %+v err=%v", readyRA, err)
	}
}
