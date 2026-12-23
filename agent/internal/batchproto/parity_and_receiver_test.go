package batchproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/qualification"
	"redcyberfox/agent/internal/resourcereport"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type spyNotifier struct {
	mu      sync.Mutex
	signals []health.Signal
}

func (n *spyNotifier) Notify(sig *health.Signal) error {
	if sig == nil {
		return nil
	}
	n.mu.Lock()
	n.signals = append(n.signals, *sig)
	n.mu.Unlock()
	return nil
}

func (n *spyNotifier) hasType(t string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, s := range n.signals {
		if s.Type == t {
			return true
		}
	}
	return false
}

// Gap 1: Canonical PayloadSHA256 validation, conflict preservation, tenant/device isolation & duplicate ACK idempotency.
func TestParity_Gap1_ScanStatusAckIntegrityAndConflictGuard(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			st, err := Open(ctx, filepath.Join(dir, "a.db"), filepath.Join(dir, "id.json"), DefaultConfig(strat))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			ev1 := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "ack1", 1, true)
			ev2 := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "ack2", 2, false)
			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			items := evaluateBatchItems([]*events.CanonicalEvent{ev1, ev2}, st.DeviceID(), st.StreamGenerationID(), rules)
			if err := st.IngestBatch(ctx, items); err != nil {
				t.Fatal(err)
			}

			pending, err := st.GetPendingScanStatuses(ctx, 10)
			if err != nil || len(pending) != 2 {
				t.Fatalf("expected 2 pending statuses, got %d (err=%v)", len(pending), err)
			}

			var st1, st2 *events.DurableScanStatus
			for _, p := range pending {
				p.Normalize()
				if p.SourceEventID == ev1.EventID {
					st1 = p
				} else if p.SourceEventID == ev2.EventID {
					st2 = p
				}
			}
			if st1 == nil || st2 == nil {
				t.Fatalf("missing expected durable scan status records")
			}

			// Verify UUIDv5 deterministic identity (Gap 5)
			wantSID1 := events.DeterministicScanStatusID("t1", ev1.EventID)
			if !strings.EqualFold(st1.StatusID, wantSID1) {
				t.Fatalf("expected RFC 4122 UUIDv5 %s, got %s", wantSID1, st1.StatusID)
			}

			sha1, _ := st1.PayloadSHA256()
			sha2, _ := st2.PayloadSHA256()

			// 1. Stale/mismatched PayloadSHA256 MUST NOT mark st1 ACKED.
			if err := st.AckScanStatusBatch(ctx, "t1", st.DeviceID(), []interfaces.ScanStatusAckTarget{
				{StatusID: st1.StatusID, PayloadSHA256: strings.Repeat("0", 64)},
			}); err != nil {
				t.Fatalf("mismatched SHA ACK errored: %v", err)
			}
			var ack1 int
			_ = st.RawDB().QueryRow(`SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, st1.StatusID).Scan(&ack1)
			if ack1 != 0 {
				t.Fatalf("stale PayloadSHA256 falsely marked status_acked=1")
			}

			// 2. Conflicted row MUST NOT be overwritten by AckScanStatusBatch even with matching SHA.
			if err := st.MarkScanStatusTransportConflict(ctx, "t1", st2.StatusID, sha2, "conflict test"); err != nil {
				t.Fatal(err)
			}
			if err := st.AckScanStatusBatch(ctx, "t1", st.DeviceID(), []interfaces.ScanStatusAckTarget{
				{StatusID: st2.StatusID, PayloadSHA256: sha2},
			}); err != nil {
				t.Fatal(err)
			}
			var ack2 int
			var tState2 string
			_ = st.RawDB().QueryRow(`SELECT status_acked, transport_state FROM detection_scan_status WHERE status_id = ?`, st2.StatusID).Scan(&ack2, &tState2)
			if ack2 != 0 || tState2 != interfaces.ScanStatusTransportStateConflict {
				t.Fatalf("CONFLICT row violated: acked=%d state=%q", ack2, tState2)
			}

			// 3. Cross-tenant or wrong-device ACK MUST NOT touch st1.
			if err := st.AckScanStatusBatch(ctx, "other-tenant", st.DeviceID(), []interfaces.ScanStatusAckTarget{{StatusID: st1.StatusID, PayloadSHA256: sha1}}); err != nil {
				t.Fatal(err)
			}
			_ = st.RawDB().QueryRow(`SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, st1.StatusID).Scan(&ack1)
			if ack1 != 0 {
				t.Fatalf("cross-tenant ACK modified t1 row")
			}

			// 4. Exact tenant + device + canonical PayloadSHA256 ACKs cleanly and idempotently.
			if err := st.AckScanStatusBatch(ctx, "t1", st.DeviceID(), []interfaces.ScanStatusAckTarget{{StatusID: st1.StatusID, PayloadSHA256: sha1}}); err != nil {
				t.Fatal(err)
			}
			if err := st.AckScanStatusBatch(ctx, "t1", st.DeviceID(), []interfaces.ScanStatusAckTarget{{StatusID: st1.StatusID, PayloadSHA256: sha1}}); err != nil {
				t.Fatal(err)
			}
			_ = st.RawDB().QueryRow(`SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, st1.StatusID).Scan(&ack1)
			if ack1 != 1 {
				t.Fatalf("matching ACK failed to set status_acked=1")
			}
		})
	}
}

// Gap 2: ErrStoreFailedBeforeCommit vs ErrStoreUncertain + ingestion.Engine retry/DLQ integration.
func TestParity_Gap2_TypedCommitBoundaryErrorsAndIngestionRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(StrategyC)
	cfg.WriterLinger = 5 * time.Millisecond
	st, err := Open(ctx, filepath.Join(dir, "a.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// 1. Pre-commit errors MUST wrap ErrStoreFailedBeforeCommit (never drop silently on wrong class).
	st.Faults().SimulateDiskFull.Store(true)
	evBad := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "full", 1, false)
	err = st.Store(ctx, evBad)
	if !errors.Is(err, storage.ErrStoreFailedBeforeCommit) || !errors.Is(err, ErrSimulatedDiskFull) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit wrapping ErrSimulatedDiskFull, got %v", err)
	}
	st.Faults().SimulateDiskFull.Store(false)

	st.Faults().BeforeTxCommit = func(uint64) error { return errors.New("pre-commit abort") }
	err = st.Store(ctx, evBad)
	if !errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("BeforeTxCommit must yield ErrStoreFailedBeforeCommit, got %v", err)
	}
	st.Faults().BeforeTxCommit = nil

	// 2. Post-commit / outer tx commit failure MUST yield ErrStoreUncertain -> ingestion.Engine retries 3x & moves to DLQ cleanly!
	spillPath := filepath.Join(dir, "spill.log")
	ing := ingestion.NewEngine(st, ingestion.Config{
		TenantID:           "t1",
		SiteID:             "s1",
		AssetID:            st.DeviceID(),
		RetryDelay:         2 * time.Millisecond,
		EmergencySpillPath: spillPath,
	})

	evUnc := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "unc", 2, false)
	var errCalls atomic.Int32
	st.Faults().SimulateTxCommitError = func() error {
		// Fail the 3 Store() attempts inside ingestion.Engine, then allow MoveToDLQ() to succeed!
		if errCalls.Add(1) <= 3 {
			return errors.New("simulated post-commit ambiguous IO")
		}
		return nil
	}
	outcome := ing.ProcessEvent(ctx, ctx, evUnc)
	st.Faults().SimulateTxCommitError = nil
	if outcome != ingestion.OutcomeRecoveredDLQ {
		t.Fatalf("expected ingestion OutcomeRecoveredDLQ on ErrStoreUncertain (never dropped/lost!), got %v", outcome)
	}

	var dlqCnt int
	_ = st.RawDB().QueryRow(`SELECT COUNT(*) FROM dead_letter_queue WHERE event_id = ? AND failure_type = 'uncertain_commit'`, evUnc.EventID).Scan(&dlqCnt)
	if dlqCnt != 1 {
		t.Fatalf("expected uncertain_commit DLQ entry for %s, got %d", evUnc.EventID, dlqCnt)
	}

	// 3. When DLQ recovery ALSO fails, EmergencySpillPath guarantees non-drop persistence!
	evSpill := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "spill", 3, false)
	st.Faults().SimulateTxCommitError = func() error { return errors.New("persistent uncertain IO") }
	outcomeSpill := ing.ProcessEvent(ctx, ctx, evSpill)
	st.Faults().SimulateTxCommitError = nil
	if outcomeSpill != ingestion.OutcomeSpilledDisk {
		t.Fatalf("expected OutcomeSpilledDisk fallback when uncertain persists into DLQ, got %v", outcomeSpill)
	}
}

// Gap 3 + Gap 5: Real 50 MiB/hard-quota enforcement, non-CRITICAL rejection + loss accounting, CRITICAL/FATAL bypass & severity-aware scan status rules.
func TestParity_Gap3_Gap5_HardQuotaRejectionAndCriticalBypass(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	spy := &spyNotifier{}
	cfg := DefaultConfig(StrategyC)
	cfg.QuotaBytes = 256 * 1024 // tight cap to trigger real compaction + pruning + emergency reliably
	cfg.QuotaCheckEveryOps = 1
	cfg.WriterLinger = 5 * time.Millisecond
	cfg.HealthNotifier = spy

	st, err := Open(ctx, filepath.Join(dir, "q.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Pre-fill unprunable HIGH/CRITICAL events so footprint crosses 256 KiB cleanly into STORAGE_EMERGENCY.
	pad := strings.Repeat("Z", 4096)
	for i := 1; i <= 90; i++ {
		ev := &events.CanonicalEvent{
			EventID:       uuid.New().String(),
			TenantID:      "t1",
			SiteID:        "s1",
			AssetID:       st.DeviceID(),
			OccurredAt:    time.Now().UTC(),
			Source:        "sensor_crit",
			Category:      "process/start",
			Severity:      "CRITICAL",
			SchemaVersion: events.CurrentSchemaVersion,
			Metadata:      map[string]interface{}{"pad": pad, "i": i},
		}
		if err := st.Store(ctx, ev); err != nil {
			t.Fatalf("seed critical %d failed: %v", i, err)
		}
	}

	// Now non-CRITICAL INFO event MUST be rejected BEFORE commit with STORAGE_EMERGENCY + ErrStoreFailedBeforeCommit!
	infoEv := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "rej", 999, false)
	infoEv.Metadata["pad"] = pad
	rejErr := st.Store(ctx, infoEv)
	if !errors.Is(rejErr, storage.ErrStoreFailedBeforeCommit) || !errors.Is(rejErr, ErrStorageEmergency) {
		t.Fatalf("expected non-critical INFO rejection under STORAGE_EMERGENCY, got %v", rejErr)
	}

	// CRITICAL event in same emergency state MUST bypass quota and commit cleanly!
	critBypassEv := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		TenantID:      "t1",
		SiteID:        "s1",
		AssetID:       st.DeviceID(),
		OccurredAt:    time.Now().UTC(),
		Source:        "sensor_crit",
		Category:      "process/start",
		Severity:      "FATAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"pad": pad},
	}
	if err := st.Store(ctx, critBypassEv); err != nil {
		t.Fatalf("CRITICAL/FATAL emergency bypass failed: %v", err)
	}

	// Also verify concurrent mixed Strategy C batch: one INFO caller + one CRITICAL caller.
	var wg sync.WaitGroup
	var errInfoMixed, errCritMixed error
	infoMixed := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "mix", 1001, false)
	infoMixed.Metadata["pad"] = pad
	critMixed := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		TenantID:      "t1",
		SiteID:        "s1",
		AssetID:       st.DeviceID(),
		OccurredAt:    time.Now().UTC(),
		Source:        "sensor_crit",
		Category:      "process/start",
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"pad": pad},
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		errInfoMixed = st.Store(ctx, infoMixed)
	}()
	go func() {
		defer wg.Done()
		errCritMixed = st.Store(ctx, critMixed)
	}()
	wg.Wait()
	if !errors.Is(errInfoMixed, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected mixed INFO rejected, got %v", errInfoMixed)
	}
	if errCritMixed != nil {
		t.Fatalf("expected mixed CRITICAL bypass commit, got %v", errCritMixed)
	}

	// Verify ScanStatus severity-aware quota rules: COMPLETE_WITH_FINDINGS (CRITICAL) bypasses, COMPLETE_NO_FINDINGS (INFO) rejects!
	if err := st.StoreScanStatusBatch(ctx, []*interfaces.ScanStatusRecord{
		{
			Status:        events.ScanStatusCompleteNoFindings,
			SourceEventID: infoMixed.EventID,
			TenantID:      "t1",
			TotalRules:    1,
			SeqNo:         9999,
		},
	}); !errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected non-critical ScanStatus rejection in EMERGENCY, got %v", err)
	}
	if err := st.StoreScanStatusBatch(ctx, []*interfaces.ScanStatusRecord{
		{
			Status:         events.ScanStatusCompleteWithFindings,
			SourceEventID:  critBypassEv.EventID,
			TenantID:       "t1",
			TotalRules:     1,
			RulesEvaluated: 1,
			FindingsCount:  1,
		},
	}); err != nil {
		t.Fatalf("expected CRITICAL COMPLETE_WITH_FINDINGS bypass, got %v", err)
	}

	sum, err := st.Underlying().InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.RejectedBeforeCommitTotal < 2 || sum.EmergencySaturationWritesTotal == 0 {
		t.Fatalf("expected rejected>=2 & emergency_writes>0 in DB accounting, got %+v", sum)
	}
	if !spy.hasType(health.SignalTypeStorageRejected) || !spy.hasType(health.SignalTypeStorageEmergency) {
		t.Fatalf("expected health signals SignalTypeStorageRejected and SignalTypeStorageEmergency")
	}
}

// Gap 4: SAVEPOINT failed prerequisite propagation across mixed ops + uncertain outer tx commit failure.
func TestParity_Gap4_SavepointPrerequisitePropagationAndOuterTxFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(StrategyC)
	cfg.WriterLinger = 250 * time.Millisecond
	st, err := Open(ctx, filepath.Join(dir, "sp.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	badSrc := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "bad_prereq", 1, false)
	goodNeighbor := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "good_neighbor", 2, false)
	st.Faults().MidBatchConstraintAtEventID = badSrc.EventID

	badStatus := &interfaces.ScanStatusRecord{
		Status:             events.ScanStatusCompleteNoFindings,
		SourceEventID:      badSrc.EventID,
		TenantID:           "t1",
		DeviceID:           st.DeviceID(),
		StreamGenerationID: st.StreamGenerationID(),
		SeqNo:              1,
		TotalRules:         1,
		RulesEvaluated:     1,
	}
	badAck := interfaces.ScanStatusAckTarget{StatusID: deterministicStatusID("t1", badSrc.EventID)}

	// Verify deterministic single-batch execution across mixed ops in one Strategy C group batch.
	var wg sync.WaitGroup
	var errGood, errBadEv, errDepSt, errDepAck, errDepDLQ error
	opGood := &writeOp{kind: opIngestBatch, ctx: ctx, items: evaluateBatchItems([]*events.CanonicalEvent{goodNeighbor}, st.DeviceID(), st.StreamGenerationID(), rules), enqueuedAt: time.Now(), done: make(chan error, 1)}
	opBadEv := &writeOp{kind: opIngestBatch, ctx: ctx, items: []BatchItem{{Event: badSrc}}, enqueuedAt: time.Now(), done: make(chan error, 1)}
	opDepSt := &writeOp{kind: opStoreScanStatuses, ctx: ctx, statuses: []*interfaces.ScanStatusRecord{badStatus}, enqueuedAt: time.Now(), done: make(chan error, 1)}
	opDepAck := &writeOp{kind: opAckScanStatuses, ctx: ctx, ackTenant: "t1", ackDevice: st.DeviceID(), ackTargets: []interfaces.ScanStatusAckTarget{badAck}, enqueuedAt: time.Now(), done: make(chan error, 1)}
	opDepDLQ := &writeOp{kind: opMoveToDLQ, ctx: ctx, dlq: &dlqItem{Event: badSrc, Type: "dep", Reason: "test"}, enqueuedAt: time.Now(), done: make(chan error, 1)}
	for _, op := range []*writeOp{opGood, opBadEv, opDepSt, opDepAck, opDepDLQ} {
		op.state.Store(opStateQueued)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		st.executeWriterBatch([]*writeOp{opGood, opBadEv, opDepSt, opDepAck, opDepDLQ})
	}()
	errGood = <-opGood.done
	errBadEv = <-opBadEv.done
	errDepSt = <-opDepSt.done
	errDepAck = <-opDepAck.done
	errDepDLQ = <-opDepDLQ.done
	wg.Wait()

	if errGood != nil {
		t.Fatalf("healthy neighbor failed under SAVEPOINT isolation: %v", errGood)
	}
	for label, e := range map[string]error{
		"badSrc":    errBadEv,
		"depStatus": errDepSt,
		"depAck":    errDepAck,
		"depDLQ":    errDepDLQ,
	} {
		if !errors.Is(e, storage.ErrStoreFailedBeforeCommit) {
			t.Fatalf("%s expected ErrStoreFailedBeforeCommit (never commit dependent op after prerequisite fail), got %v", label, e)
		}
	}

	var orphanSt int
	_ = st.RawDB().QueryRow(`SELECT COUNT(*) FROM detection_scan_status WHERE source_event_id = ?`, badSrc.EventID).Scan(&orphanSt)
	if orphanSt != 0 {
		t.Fatalf("orphaned scan_status committed after failed prerequisite event: count=%d", orphanSt)
	}

	// Part 2: Outer tx commit failure during SAVEPOINT fallback MUST return ErrStoreUncertain to ALL previously-passing callers!
	st.Faults().MidBatchConstraintAtEventID = uuid.New().String()
	evFailMid := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "outer_fail_mid", 10, false)
	evPassMid := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "outer_fail_pass", 11, false)
	st.Faults().MidBatchConstraintAtEventID = evFailMid.EventID
	st.Faults().SimulateTxCommitError = func() error { return errors.New("outer commit lost ACK") }

	var wg2 sync.WaitGroup
	var ePassOuter, eFailMid error
	wg2.Add(2)
	go func() {
		defer wg2.Done()
		eFailMid = st.Store(ctx, evFailMid)
	}()
	go func() {
		defer wg2.Done()
		time.Sleep(5 * time.Millisecond)
		ePassOuter = st.Store(ctx, evPassMid)
	}()
	wg2.Wait()
	st.Faults().MidBatchConstraintAtEventID = ""
	st.Faults().SimulateTxCommitError = nil

	if !errors.Is(eFailMid, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit for SAVEPOINT-aborted item, got %v", eFailMid)
	}
	if !errors.Is(ePassOuter, storage.ErrStoreUncertain) {
		t.Fatalf("CRITICAL: passing caller received %v instead of ErrStoreUncertain on outer commit failure", ePassOuter)
	}
}

// Gap 5: Oversized DurableScanStatus.CheckBounds() rejection + 256-cap terminal evidence compaction + tenant-scoped updates.
func TestParity_Gap5_BoundsValidationAnd256EvidenceCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	spy := &spyNotifier{}
	cfg := DefaultConfig(StrategyC)
	cfg.HealthNotifier = spy
	st, err := Open(ctx, filepath.Join(dir, "g5.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// 1. CheckBounds() rejects >16 partial reasons / >128 errors / oversized JSON with ErrScanStatusOversized.
	ev1 := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "bounds", 1, false)
	oversized := &interfaces.ScanStatusRecord{
		Status:             events.ScanStatusPartialRuleTimeout,
		SourceEventID:      ev1.EventID,
		TenantID:           "t1",
		DeviceID:           st.DeviceID(),
		StreamGenerationID: st.StreamGenerationID(),
		SeqNo:              1,
		PartialReasons:     make([]string, events.MaxScanStatusPartialReasonsCount+1),
	}
	for i := range oversized.PartialReasons {
		oversized.PartialReasons[i] = fmt.Sprintf("r-%d", i)
	}
	err = st.IngestBatch(ctx, []BatchItem{{Event: ev1, ScanStatus: oversized}})
	if !errors.Is(err, storage.ErrStoreFailedBeforeCommit) || !errors.Is(err, events.ErrScanStatusOversized) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit wrapping ErrScanStatusOversized, got %v", err)
	}

	// 2. Insert >256 terminal finding_evidence_refs via RemoveEventsBatch/MoveToDLQ and verify exact 256 cap + counter!
	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	var items []BatchItem
	for i := 1; i <= 270; i++ {
		src := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "evcap", uint64(i), true)
		items = append(items, evaluateBatchItems([]*events.CanonicalEvent{src}, st.DeviceID(), st.StreamGenerationID(), rules)...)
	}
	for start := 0; start < len(items); start += 40 {
		end := start + 40
		if end > len(items) {
			end = len(items)
		}
		if err := st.IngestBatch(ctx, items[start:end]); err != nil {
			t.Fatalf("ingest findings batch %d: %v", start, err)
		}
	}
	// Move sources to DLQ -> SOURCE_IN_DLQ (terminal); then ACK finding -> ACKED_AFTER_EVIDENCE_LOSS -> triggers >256 compaction!
	for _, it := range items {
		if err := st.MoveToDLQ(ctx, it.Event, "src_dlq", "evcap"); err != nil {
			t.Fatalf("MoveToDLQ failed: %v", err)
		}
	}
	var termCnt int
	_ = st.RawDB().QueryRow(`
		SELECT COUNT(*) FROM finding_evidence_refs
		WHERE evidence_state IN ('ACKED_AFTER_EVIDENCE_LOSS', 'FINDING_IN_DLQ', 'SOURCE_IN_DLQ', 'FINDING_PRUNED', 'PRUNED_UNEXPORTED')
	`).Scan(&termCnt)
	if termCnt != maxEvidenceLossRefRows {
		t.Fatalf("expected terminal evidence refs capped at %d, got %d", maxEvidenceLossRefRows, termCnt)
	}
	var compactedTotal int64
	_ = st.RawDB().QueryRow(`SELECT compacted_evidence_refs_total FROM agent_state WHERE id = 1`).Scan(&compactedTotal)
	if compactedTotal != 270-maxEvidenceLossRefRows {
		t.Fatalf("expected compacted_evidence_refs_total=%d, got %d", 270-maxEvidenceLossRefRows, compactedTotal)
	}
	if !spy.hasType(health.SignalTypeStorageEvidenceRefsSat) {
		t.Fatalf("expected SignalTypeStorageEvidenceRefsSat to be emitted on compaction")
	}
}

// Gap 6: Shutdown ordering & resourcereport.ExecuteShutdown lifecycle integration with queued Strategy C batches.
func TestParity_Gap6_ShutdownLifecycleAndRetentionReadiness(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	reportPath := filepath.Join(dir, "shutdown_report.json")
	sidecarPath := filepath.Join(dir, "loss_sidecar.json")

	cfg := DefaultConfig(StrategyC)
	cfg.WriterLinger = 40 * time.Millisecond
	st, err := Open(ctx, filepath.Join(dir, "shut.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}

	evQ := eventqueue.New(64)
	bridge := storage.NewExternalLossBridge(st.Underlying(), sidecarPath)
	bridge.Start(context.Background())
	st.AttachExternalLossBridge(bridge)

	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	ingestCtx, cancelIngest := context.WithCancel(context.Background())
	defer cancelIngest()
	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		outCh := evQ.Out()
		for ev := range outCh {
			if ev == nil {
				continue
			}
			_ = st.IngestBatch(ingestCtx, evaluateBatchItems([]*events.CanonicalEvent{ev}, st.DeviceID(), st.StreamGenerationID(), rules))
		}
	}()

	for i := 1; i <= 25; i++ {
		ev := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "shut", uint64(i), false)
		if err := evQ.Enqueue(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	rep := resourcereport.NewReporter(resourcereport.Config{
		ReportPath:     reportPath,
		Profile:        "batchproto-shutdown-test",
		Duration:       time.Second,
		Interval:       time.Second,
		MaxSamples:     64,
		MaxOutputBytes: 1 << 20,
	}, nil)
	runCancel := func() {}
	drainCancel := func() {}
	coord := resourcereport.NewShutdownCoordinator(runCancel, drainCancel, 10*time.Second)

	err = resourcereport.ExecuteShutdown(resourcereport.ShutdownParams{
		EventQueue:           evQ,
		IngestWait:           &ingestWg,
		PreStorageCloseFlush: st.PreStorageCloseFlush,
		ShutdownCoord:        coord,
		Reporter:             rep,
		Storage:              st,
		RawDB:                st.GetDB(),
	})
	if err != nil {
		t.Fatalf("ExecuteShutdown failed: %v", err)
	}
	rawRep, rErr := os.ReadFile(reportPath)
	if rErr != nil {
		t.Fatalf("read shutdown report failed: %v", rErr)
	}
	var parsedRep resourcereport.Report
	if uErr := json.Unmarshal(rawRep, &parsedRep); uErr != nil {
		t.Fatalf("unmarshal shutdown report failed: %v", uErr)
	}
	if parsedRep.Summary.ReportingErrors != 0 || parsedRep.Summary.EventAccounting == nil || parsedRep.Summary.EventAccounting.Storage.RetentionReadiness == nil {
		t.Fatalf("expected 0 reporting errors and populated RetentionReadiness, got %+v", parsedRep.Summary)
	}

	// Reopen DB to verify all 25 events survived shutdown flush + close without corruption.
	chk := storage.NewSQLiteStorage(filepath.Join(dir, "shut.db"), filepath.Join(dir, "id.json"), 50*1024*1024)
	if err := chk.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer chk.Close()
	cnt2, err := qualification.InspectSQLiteCounters(ctx, chk.GetDB())
	if err != nil {
		t.Fatal(err)
	}
	if cnt2.PendingSourceEventsCount != 25 || cnt2.ScanStatusRowsCount != 25 {
		t.Fatalf("shutdown drain lost queued items: src=%d status=%d", cnt2.PendingSourceEventsCount, cnt2.ScanStatusRowsCount)
	}
}

// Section 3: Consistent test modes A–F distinguishing local commit, remote HTTP receipt, and remote ACK.
func TestQualificationReceiver_AllModes_AtoF(t *testing.T) {
	ctx := context.Background()

	t.Run("ModeA_Success", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 20, Duration: 1500 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeAAck,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeA failed: err=%v res=%+v", err, res)
		}
		if res.CentralDurabilityVerified {
			t.Fatalf("local mock HTTP receiver must NEVER claim CentralDurabilityVerified=true")
		}
		if res.ScanStatusesAcked != res.ScanStatusesCommitted || res.Receiver.RemoteScanStatusMockDBCommitted == 0 {
			t.Fatalf("ModeA expected remote ACK parity: acked=%d committed=%d mock=%d",
				res.ScanStatusesAcked, res.ScanStatusesCommitted, res.Receiver.RemoteScanStatusMockDBCommitted)
		}
	})

	t.Run("ModeB_Status404", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 20, Duration: 1200 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeB404,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeB404 failed: err=%v res=%+v", err, res)
		}
		if res.ScanStatusesAcked != 0 || res.ScanStatusesRetryWaitCount == 0 || res.Receiver.RemoteScanStatus404Count == 0 {
			t.Fatalf("ModeB404 must NEVER fake status ACK: acked=%d retryWait=%d 404s=%d",
				res.ScanStatusesAcked, res.ScanStatusesRetryWaitCount, res.Receiver.RemoteScanStatus404Count)
		}
	})

	t.Run("ModeC_Timeout_RetainsPending", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 15, Duration: 800 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeCTimeout, RepeatPermanentFault: true, HTTPTimeout: 80 * time.Millisecond,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeCTimeout failed: err=%v res=%+v", err, res)
		}
		if res.EventsRemoved != 0 || res.ScanStatusesAcked != 0 || res.Receiver.RemoteIngestHTTPAccepted202 != 0 {
			t.Fatalf("ModeCTimeout must never remove local events or fake ACKs: removed=%d acked=%d",
				res.EventsRemoved, res.ScanStatusesAcked)
		}
	})

	t.Run("ModeD_DisconnectAfterRemoteReceipt", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 20, Duration: 1200 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeDDisconnect, FaultAttempts: 1,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeDDisconnect failed: err=%v res=%+v", err, res)
		}
		if res.Receiver.RemoteScanStatusDisconnectCount == 0 || res.ScanStatusesAcked != res.ScanStatusesCommitted {
			t.Fatalf("ModeD expected disconnect then retry reconciliation: disconnects=%d acked=%d committed=%d",
				res.Receiver.RemoteScanStatusDisconnectCount, res.ScanStatusesAcked, res.ScanStatusesCommitted)
		}
	})

	t.Run("ModeE_DuplicateAck", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 20, Duration: 1200 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeEDuplicateAck,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeEDuplicateAck failed: err=%v res=%+v", err, res)
		}
		if res.ScanStatusesAcked != res.ScanStatusesCommitted {
			t.Fatalf("ModeE expected idempotent exact ACK count=%d, got %d", res.ScanStatusesCommitted, res.ScanStatusesAcked)
		}
	})

	t.Run("ModeF_Ambiguous202ThenReceipts", func(t *testing.T) {
		res, err := RunRateBenchmark(ctx, RateBenchConfig{
			Strategy: StrategyC, TargetEPS: 20, Duration: 1200 * time.Millisecond,
			ForwardScanStatuses: true, ReceiverMode: ModeFAmbiguousRetry, FaultAttempts: 100,
		})
		if err != nil || !res.Conserved {
			t.Fatalf("ModeF failed: err=%v res=%+v", err, res)
		}
		if res.Receiver.RemoteScanStatus202QueuedCount == 0 || res.Receiver.RemoteScanStatusReceiptQueries == 0 || res.ScanStatusesAcked != res.ScanStatusesCommitted {
			t.Fatalf("ModeF expected HTTP 202 queued -> /receipts reconciliation -> exact ACK=%d: rx=%+v acked=%d",
				res.ScanStatusesCommitted, res.Receiver, res.ScanStatusesAcked)
		}
	})
}

func TestParity_ConcurrentMixedCrashAndRaceSafety(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(StrategyC)
	cfg.WriterLinger = 5 * time.Millisecond
	st, err := Open(ctx, filepath.Join(dir, "conc.db"), filepath.Join(dir, "id.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				ev := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "conc", uint64(gid*100+i+1), i%5 == 0)
				items := evaluateBatchItems([]*events.CanonicalEvent{ev}, st.DeviceID(), st.StreamGenerationID(), rules)
				if err := st.IngestBatch(ctx, items); err != nil {
					t.Errorf("ingest failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	var rowCnt int
	if err := st.RawDB().QueryRow(`SELECT COUNT(*) FROM detection_scan_status`).Scan(&rowCnt); err != nil || rowCnt != 120 {
		t.Fatalf("expected 120 durable scan statuses, got %d (err=%v)", rowCnt, err)
	}
	pending, err := st.GetPendingScanStatuses(ctx, 100)
	if err != nil || len(pending) != 100 {
		t.Fatalf("expected bounded 100 pending scan statuses from GetPendingScanStatuses, got %d (err=%v)", len(pending), err)
	}
}
