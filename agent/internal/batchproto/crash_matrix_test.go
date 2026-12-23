package batchproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/qualification"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func protoStrategiesToTest() []StrategyKind {
	return []StrategyKind{StrategyA, StrategyB, StrategyC}
}

// Helper subprocess entrypoint for real OS crash injection (SIGKILL / TerminateProcess).
func TestCrashHelperSubprocess(t *testing.T) {
	mode := os.Getenv("BATCHPROTO_CRASH_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("BATCHPROTO_CRASH_DIR")
	strategy := StrategyKind(os.Getenv("BATCHPROTO_CRASH_STRATEGY"))
	ackLogPath := os.Getenv("BATCHPROTO_ACK_LOG")

	ctx := context.Background()
	dbPath := filepath.Join(dir, "agent.db")
	idPath := filepath.Join(dir, "identity.json")
	cfg := DefaultConfig(strategy)
	cfg.MaxBatchWait = 10 * time.Millisecond
	cfg.WriterLinger = 5 * time.Millisecond

	st, err := Open(ctx, dbPath, idPath, cfg)
	if err != nil {
		t.Fatalf("helper open failed: %v", err)
	}
	rules := []detection.Rule{&detection.RealIOCExecRule{}}

	switch mode {
	case "before_commit":
		seed := make([]*events.CanonicalEvent, 5)
		for i := range seed {
			seed[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "seed", uint64(i+1), i == 2)
		}
		if err := st.IngestBatch(ctx, evaluateBatchItems(seed, st.DeviceID(), st.StreamGenerationID(), rules)); err != nil {
			t.Fatalf("seed ingest failed: %v", err)
		}
		// Persist ACK log for seeded events before triggering before-commit crash on next batch.
		var seedIDs []string
		for _, e := range seed {
			seedIDs = append(seedIDs, e.EventID)
		}
		raw, _ := json.Marshal(seedIDs)
		_ = os.WriteFile(ackLogPath, raw, 0600)

		st.Faults().BeforeTxCommit = func(commitIdx uint64) error {
			os.Exit(91)
			return nil
		}
		uncommitted := make([]*events.CanonicalEvent, 8)
		for i := range uncommitted {
			uncommitted[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "uncommitted", uint64(100+i), false)
		}
		_ = st.IngestBatch(ctx, evaluateBatchItems(uncommitted, st.DeviceID(), st.StreamGenerationID(), rules))
		os.Exit(92)

	case "during_commit_loop":
		ackFile, err := os.OpenFile(ackLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			t.Fatalf("open ack log: %v", err)
		}
		for b := 0; b < 10000; b++ {
			evs := make([]*events.CanonicalEvent, 8)
			for i := range evs {
				seq := uint64(b*8 + i + 1)
				evs[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "crash_loop", seq, seq%10 == 0)
			}
			items := evaluateBatchItems(evs, st.DeviceID(), st.StreamGenerationID(), rules)
			if err := st.IngestBatch(ctx, items); err == nil {
				for _, e := range evs {
					_, _ = fmt.Fprintln(ackFile, e.EventID)
				}
				_ = ackFile.Sync()
			}
		}
		_ = ackFile.Close()

	case "after_commit_before_ack":
		var acked []string
		seed := make([]*events.CanonicalEvent, 4)
		for i := range seed {
			seed[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "seed_after", uint64(i+1), false)
			acked = append(acked, seed[i].EventID)
		}
		if err := st.IngestBatch(ctx, evaluateBatchItems(seed, st.DeviceID(), st.StreamGenerationID(), rules)); err != nil {
			t.Fatalf("seed failed: %v", err)
		}
		raw, _ := json.Marshal(acked)
		_ = os.WriteFile(ackLogPath, raw, 0600)

		st.Faults().AfterCommitBeforeAck = func(commitIdx uint64) error {
			// Strategy A commits Store (commit 3) and ScanStatus (commit 4) separately;
			// crash right after the batch's final commit completes.
			if strategy != StrategyA || commitIdx >= 4 {
				os.Exit(93)
			}
			return nil
		}
		batch2 := make([]*events.CanonicalEvent, 6)
		for i := range batch2 {
			batch2[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "committed_unacked", uint64(20+i), i == 1)
		}
		_ = st.IngestBatch(ctx, evaluateBatchItems(batch2, st.DeviceID(), st.StreamGenerationID(), rules))
		os.Exit(94)

	case "wal_uncheckpointed":
		evs := make([]*events.CanonicalEvent, 16)
		for i := range evs {
			evs[i] = buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "wal_live", uint64(i+1), i == 5 || i == 10)
		}
		if err := st.IngestBatch(ctx, evaluateBatchItems(evs, st.DeviceID(), st.StreamGenerationID(), rules)); err != nil {
			t.Fatalf("wal_live ingest failed: %v", err)
		}
		ids := make([]string, len(evs))
		for i, e := range evs {
			ids[i] = e.EventID
		}
		raw, _ := json.Marshal(ids)
		_ = os.WriteFile(ackLogPath, raw, 0600)
		// Deliberately exit immediately WITHOUT st.Close() so WAL remains uncheckpointed!
		os.Exit(0)
	}
}

func runCrashChild(t *testing.T, mode string, strategy StrategyKind, dir, ackLog string) error {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, "-test.run=^TestCrashHelperSubprocess$")
	cmd.Env = append(os.Environ(),
		"BATCHPROTO_CRASH_MODE="+mode,
		"BATCHPROTO_CRASH_STRATEGY="+string(strategy),
		"BATCHPROTO_CRASH_DIR="+dir,
		"BATCHPROTO_ACK_LOG="+ackLog,
	)
	return cmd.Run()
}

func openProductionVerifyStorage(t *testing.T, dir string) (*storage.SQLiteStorage, *qualification.SQLiteStateCounters) {
	t.Helper()
	st := storage.NewSQLiteStorage(filepath.Join(dir, "agent.db"), filepath.Join(dir, "identity.json"), 50*1024*1024)
	if err := st.Init(context.Background()); err != nil {
		t.Fatalf("reopen Init failed (integrity/WAL recovery broken): %v", err)
	}
	var integrity string
	if err := st.GetDB().QueryRow(`PRAGMA integrity_check;`).Scan(&integrity); err != nil || integrity != "ok" {
		_ = st.Close()
		t.Fatalf("PRAGMA integrity_check failed: %q err=%v", integrity, err)
	}
	cnt, err := qualification.InspectSQLiteCounters(context.Background(), st.GetDB())
	if err != nil {
		_ = st.Close()
		t.Fatalf("InspectSQLiteCounters failed: %v", err)
	}
	return st, cnt
}

// Matrix Case 1: Process termination before transaction commit
func TestCrashMatrix_01_TerminationBeforeCommit(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			ackLog := filepath.Join(dir, "acked.json")
			err := runCrashChild(t, "before_commit", strat, dir, ackLog)
			if err == nil {
				t.Fatalf("expected simulated pre-commit crash exit")
			}

			st, cnt := openProductionVerifyStorage(t, dir)
			defer st.Close()

			// Strategy A & C: 5 events + 1 finding = 6 sequence numbers committed cleanly; 8 uncommitted NOT present.
			if cnt.NextSeqNo != 7 {
				t.Fatalf("expected next_seq_no=7 (5 seeded + 1 finding), got %d", cnt.NextSeqNo)
			}
			if cnt.PendingSourceEventsCount != 5 || cnt.PendingFindingsCount != 1 {
				t.Fatalf("expected 5 source events + 1 finding, got src=%d finding=%d", cnt.PendingSourceEventsCount, cnt.PendingFindingsCount)
			}
			if cnt.ScanStatusRowsCount != 5 || cnt.WatermarkContiguousPrefixSum != 6 {
				t.Fatalf("expected scan_status=5 watermark=6, got status=%d w=%d", cnt.ScanStatusRowsCount, cnt.WatermarkContiguousPrefixSum)
			}
		})
	}
}

// Matrix Case 2 & 8: Real SIGKILL / TerminateProcess during transaction commit + abnormal reopen
func TestCrashMatrix_02_08_SIGKILLDuringCommitAndReopen(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			ackLog := filepath.Join(dir, "acked_lines.txt")
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(exe, "-test.run=^TestCrashHelperSubprocess$")
			cmd.Env = append(os.Environ(),
				"BATCHPROTO_CRASH_MODE=during_commit_loop",
				"BATCHPROTO_CRASH_STRATEGY="+string(strat),
				"BATCHPROTO_CRASH_DIR="+dir,
				"BATCHPROTO_ACK_LOG="+ackLog,
			)
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}

			// Wait until at least some events have committed & been logged before firing real Process.Kill().
			deadline := time.Now().Add(8 * time.Second)
			for time.Now().Before(deadline) {
				if raw, rErr := os.ReadFile(ackLog); rErr == nil && len(raw) > 200 {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if err := cmd.Process.Kill(); err != nil {
				t.Fatalf("Process.Kill failed: %v", err)
			}
			_ = cmd.Wait()

			rawAck, _ := os.ReadFile(ackLog)
			st, cnt := openProductionVerifyStorage(t, dir)
			defer st.Close()

			// Every acknowledged event ID written before Process.Kill MUST exist in SQLite!
			lines := splitNonEmptyLines(string(rawAck))
			for _, id := range lines {
				var c int
				if qErr := st.GetDB().QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = ?`, id).Scan(&c); qErr != nil || c != 1 {
					t.Fatalf("acknowledged event %s missing after SIGKILL reopen (count=%d err=%v)", id, c, qErr)
				}
			}
			// Verify no orphaned gaps in events sequence numbering 1..next_seq_no-1.
			var evCount int64
			_ = st.GetDB().QueryRow(`SELECT COUNT(*) FROM events`).Scan(&evCount)
			if evCount != cnt.NextSeqNo-1 {
				t.Fatalf("sequence gap or half-committed batch: evCount=%d next_seq_no=%d", evCount, cnt.NextSeqNo)
			}
		})
	}
}

// Matrix Case 3: Process termination immediately after commit before upstream ACK
func TestCrashMatrix_03_TerminationAfterCommitBeforeAck(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			ackLog := filepath.Join(dir, "seeded.json")
			if err := runCrashChild(t, "after_commit_before_ack", strat, dir, ackLog); err == nil {
				t.Fatalf("expected crash right after commit before ACK")
			}

			st, cnt := openProductionVerifyStorage(t, dir)
			defer st.Close()

			// Both the 4 seed events AND the 6 committed+unacked events (+1 finding = 11 total) must survive cleanly.
			if cnt.PendingSourceEventsCount != 10 || cnt.PendingFindingsCount != 1 || cnt.ScanStatusRowsCount != 10 {
				t.Fatalf("committed events before ACK missing after reopen: src=%d find=%d status=%d",
					cnt.PendingSourceEventsCount, cnt.PendingFindingsCount, cnt.ScanStatusRowsCount)
			}
		})
	}
}

// Matrix Case 4: Failure between event commit and scan-status update
func TestCrashMatrix_04_FailureBetweenEventAndScanStatus(t *testing.T) {
	// Strategy A splits Store (Commit 1) and ScanStatus (Commit 2); Strategies B & C make them atomic.
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultConfig(strat)
			st, err := Open(context.Background(), filepath.Join(dir, "agent.db"), filepath.Join(dir, "identity.json"), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			evs := []*events.CanonicalEvent{
				buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "split", 1, false),
				buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "split", 2, false),
			}
			items := evaluateBatchItems(evs, st.DeviceID(), st.StreamGenerationID(), rules)

			st.Faults().AfterStoreBeforeScanStatus = func() error {
				return errors.New("simulated crash between Store and StoreScanStatus")
			}
			ingErr := st.IngestBatch(context.Background(), items)

			cnt, err := qualification.InspectSQLiteCounters(context.Background(), st.RawDB())
			if err != nil {
				t.Fatal(err)
			}

			if strat == StrategyA {
				if ingErr == nil {
					t.Fatalf("expected Strategy A error between Store and ScanStatus")
				}
				// Events remain durable in events & PENDING_SCAN holds watermark at 0!
				if cnt.PendingSourceEventsCount != 2 || cnt.ScanStatusRowsCount != 0 || cnt.WatermarkContiguousPrefixSum != 0 {
					t.Fatalf("Strategy A broken invariant between commits: src=%d status=%d watermark=%d",
						cnt.PendingSourceEventsCount, cnt.ScanStatusRowsCount, cnt.WatermarkContiguousPrefixSum)
				}
				// Recovery succeeds when StoreScanStatusBatch executes cleanly.
				var recs []*interfaces.ScanStatusRecord
				for _, it := range items {
					recs = append(recs, it.ScanStatus)
				}
				if err := st.StoreScanStatusBatch(context.Background(), recs); err != nil {
					t.Fatalf("Strategy A status recovery failed: %v", err)
				}
				cnt2, _ := qualification.InspectSQLiteCounters(context.Background(), st.RawDB())
				if cnt2.ScanStatusRowsCount != 2 || cnt2.WatermarkContiguousPrefixSum != 2 {
					t.Fatalf("Strategy A recovery did not advance watermark: status=%d w=%d", cnt2.ScanStatusRowsCount, cnt2.WatermarkContiguousPrefixSum)
				}
			} else {
				// Strategy B & Strategy C eliminate the Store<->ScanStatus split-brain window entirely!
				if ingErr != nil {
					t.Fatalf("Strategy %s expected atomic Commit without split hook failure, got %v", strat, ingErr)
				}
				if cnt.PendingSourceEventsCount != 2 || cnt.ScanStatusRowsCount != 2 || cnt.WatermarkContiguousPrefixSum != 2 {
					t.Fatalf("Strategy %s broken atomic commit: src=%d status=%d w=%d",
						strat, cnt.PendingSourceEventsCount, cnt.ScanStatusRowsCount, cnt.WatermarkContiguousPrefixSum)
				}
			}
		})
	}
}

// Matrix Case 5 & 6: Failure before forwarder ACK & Duplicate forwarder ACK
func TestCrashMatrix_05_06_ForwarderAckFailureAndDuplicateAck(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			st, err := Open(context.Background(), filepath.Join(dir, "a.db"), filepath.Join(dir, "id.json"), DefaultConfig(strat))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			srcEv := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "fwd", 1, true)
			items := evaluateBatchItems([]*events.CanonicalEvent{srcEv}, st.DeviceID(), st.StreamGenerationID(), rules)
			if err := st.IngestBatch(context.Background(), items); err != nil {
				t.Fatal(err)
			}
			findingID := items[0].Findings[0].EventID
			statusID := items[0].ScanStatus.StatusID

			// Duplicate IngestBatch re-submission of an already-committed source event must remain idempotent.
			if err := st.IngestBatch(context.Background(), items); err != nil {
				t.Fatalf("duplicate IngestBatch failed: %v", err)
			}

			// Case 5: Simulate failure BEFORE RemoveEventsBatch / AckScanStatusBatch commits.
			st.Faults().BeforeTxCommit = func(uint64) error { return errors.New("pre-ack failure") }
			if err := st.RemoveEventsBatch(context.Background(), []string{srcEv.EventID}); err == nil {
				t.Fatalf("expected pre-ack remove error")
			}
			pending, _ := st.GetPendingEvents(context.Background(), 10)
			if len(pending) != 2 {
				t.Fatalf("unACKed event/finding disappeared after pre-ack failure: pending=%d", len(pending))
			}

			// Case 6: Duplicate RemoveEventsBatch & Duplicate AckScanStatusBatch must be 100% idempotent.
			st.Faults().BeforeTxCommit = nil
			if err := st.RemoveEventsBatch(context.Background(), []string{srcEv.EventID}); err != nil {
				t.Fatal(err)
			}
			if err := st.RemoveEventsBatch(context.Background(), []string{srcEv.EventID}); err != nil {
				t.Fatalf("duplicate RemoveEventsBatch failed: %v", err)
			}
			// ACTIVE finding ref MUST transition safely cleanly to FORWARDED_ACKED (never lost while finding active!).
			var refState string
			if err := st.RawDB().QueryRow(`SELECT evidence_state FROM finding_evidence_refs WHERE finding_event_id = ? AND source_event_id = ?`, findingID, srcEv.EventID).Scan(&refState); err != nil {
				t.Fatalf("finding_evidence_refs disappeared prematurely: %v", err)
			}
			if refState != storage.EvidenceStateForwardedAcked {
				t.Fatalf("expected evidence_state=FORWARDED_ACKED, got %q", refState)
			}

			ackTargets := []interfaces.ScanStatusAckTarget{{StatusID: statusID}}
			if err := st.AckScanStatusBatch(context.Background(), "t1", st.DeviceID(), ackTargets); err != nil {
				t.Fatal(err)
			}
			if err := st.AckScanStatusBatch(context.Background(), "t1", st.DeviceID(), ackTargets); err != nil {
				t.Fatalf("duplicate AckScanStatusBatch failed: %v", err)
			}
			var acked int
			_ = st.RawDB().QueryRow(`SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, statusID).Scan(&acked)
			if acked != 1 {
				t.Fatalf("expected status_acked=1, got %d", acked)
			}
		})
	}
}

// Matrix Case 7: Sequence watermark interruption (prefix-blocked by earlier PENDING_SCAN)
func TestCrashMatrix_07_SequenceWatermarkInterruption(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			st, err := Open(context.Background(), filepath.Join(dir, "a.db"), filepath.Join(dir, "id.json"), DefaultConfig(strat))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			// Step 1: Store event seq=1 directly into production storage WITHOUT ScanStatus (remains PENDING_SCAN).
			ev1 := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "gap", 1, false)
			if err := st.Underlying().Store(context.Background(), ev1); err != nil {
				t.Fatal(err)
			}

			// Step 2: Ingest batch seq=2..10 via batch prototype.
			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			var batchEvs []*events.CanonicalEvent
			for i := 2; i <= 10; i++ {
				batchEvs = append(batchEvs, buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "after_gap", uint64(i), false))
			}
			if err := st.IngestBatch(context.Background(), evaluateBatchItems(batchEvs, st.DeviceID(), st.StreamGenerationID(), rules)); err != nil {
				t.Fatal(err)
			}

			// Watermark MUST remain strictly at 0 because seq=1 is STILL PENDING_SCAN!
			cnt, _ := qualification.InspectSQLiteCounters(context.Background(), st.RawDB())
			if cnt.WatermarkContiguousPrefixSum != 0 {
				t.Fatalf("WATERMARK SKIPPED UNSCANNED SEQ 1! expected w=0, got %d", cnt.WatermarkContiguousPrefixSum)
			}
			if cnt.SequenceLedgerRowsCount != 10 {
				t.Fatalf("expected 10 held sequence rows, got %d", cnt.SequenceLedgerRowsCount)
			}

			// Step 3: Complete scan status for seq=1 -> watermark must atomically advance cleanly to 10!
			item1 := evaluateBatchItems([]*events.CanonicalEvent{ev1}, st.DeviceID(), st.StreamGenerationID(), rules)[0]
			item1.ScanStatus.DeviceID = st.DeviceID()
			item1.ScanStatus.StreamGenerationID = st.StreamGenerationID()
			item1.ScanStatus.SeqNo = 1
			if err := st.StoreScanStatusBatch(context.Background(), []*interfaces.ScanStatusRecord{item1.ScanStatus}); err != nil {
				t.Fatal(err)
			}
			cntAfter, _ := qualification.InspectSQLiteCounters(context.Background(), st.RawDB())
			if cntAfter.WatermarkContiguousPrefixSum != 10 || cntAfter.SequenceLedgerRowsCount != 0 {
				t.Fatalf("expected contiguous advance to w=10 ledgers=0, got w=%d ledgers=%d",
					cntAfter.WatermarkContiguousPrefixSum, cntAfter.SequenceLedgerRowsCount)
			}
		})
	}
}

// Matrix Case 9: WAL recovery preserving findings & ACTIVE evidence links without clean close
func TestCrashMatrix_09_WALRecoveryPreservesFindingsAndEvidence(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			ackLog := filepath.Join(dir, "wal_ids.json")
			if err := runCrashChild(t, "wal_uncheckpointed", strat, dir, ackLog); err != nil {
				t.Fatalf("wal_uncheckpointed helper failed: %v", err)
			}

			st, cnt := openProductionVerifyStorage(t, dir)
			defer st.Close()

			if cnt.PendingSourceEventsCount != 16 || cnt.PendingFindingsCount != 2 || cnt.ScanStatusRowsCount != 16 {
				t.Fatalf("WAL recovery mismatch: src=%d find=%d status=%d",
					cnt.PendingSourceEventsCount, cnt.PendingFindingsCount, cnt.ScanStatusRowsCount)
			}
			var activeRefs int
			_ = st.GetDB().QueryRow(`SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state = 'ACTIVE'`).Scan(&activeRefs)
			if activeRefs != 2 {
				t.Fatalf("expected 2 ACTIVE finding_evidence_refs after WAL recovery, got %d", activeRefs)
			}
		})
	}
}

// Matrix Case 10 & 11: Disk-full, I/O error, and Strategy C SAVEPOINT isolation
func TestCrashMatrix_10_11_DiskFullIOErrorAndSavepointIsolation(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultConfig(strat)
			cfg.WriterLinger = 100 * time.Millisecond
			st, err := Open(context.Background(), filepath.Join(dir, "agent.db"), filepath.Join(dir, "identity.json"), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			ev1 := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "disk", 1, false)
			item1 := evaluateBatchItems([]*events.CanonicalEvent{ev1}, st.DeviceID(), st.StreamGenerationID(), rules)

			// Case 10: Disk Full
			st.Faults().SimulateDiskFull.Store(true)
			if err := st.IngestBatch(context.Background(), item1); !errors.Is(err, ErrSimulatedDiskFull) {
				t.Fatalf("expected ErrSimulatedDiskFull, got %v", err)
			}
			st.Faults().SimulateDiskFull.Store(false)

			// Case 11a: I/O Error
			st.Faults().SimulateIOError.Store(true)
			if err := st.IngestBatch(context.Background(), item1); !errors.Is(err, ErrSimulatedIOError) {
				t.Fatalf("expected ErrSimulatedIOError, got %v", err)
			}
			st.Faults().SimulateIOError.Store(false)

			cntBefore, _ := qualification.InspectSQLiteCounters(context.Background(), st.RawDB())
			if cntBefore.NextSeqNo != 1 || cntBefore.PendingSourceEventsCount != 0 {
				t.Fatalf("disk full / IO error mutated state: nextSeq=%d pending=%d", cntBefore.NextSeqNo, cntBefore.PendingSourceEventsCount)
			}

			// Case 11b: Mid-batch partial constraint failure isolation
			goodA := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "goodA", 2, false)
			badMid := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "badMid", 3, false)
			goodB := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "goodB", 4, false)
			st.Faults().MidBatchConstraintAtEventID = badMid.EventID

			var wg sync.WaitGroup
			var errA, errBad, errB error
			wg.Add(3)
			go func() {
				defer wg.Done()
				errA = st.IngestBatch(context.Background(), evaluateBatchItems([]*events.CanonicalEvent{goodA}, st.DeviceID(), st.StreamGenerationID(), rules))
			}()
			go func() {
				defer wg.Done()
				errBad = st.IngestBatch(context.Background(), evaluateBatchItems([]*events.CanonicalEvent{badMid}, st.DeviceID(), st.StreamGenerationID(), rules))
			}()
			go func() {
				defer wg.Done()
				errB = st.IngestBatch(context.Background(), evaluateBatchItems([]*events.CanonicalEvent{goodB}, st.DeviceID(), st.StreamGenerationID(), rules))
			}()
			wg.Wait()

			if errBad == nil {
				t.Fatalf("expected badMid item to fail constraint check")
			}
			if strat == StrategyC {
				// Strategy C SAVEPOINT isolation commits healthy concurrent callers while rejecting ONLY badMid!
				if errA != nil || errB != nil {
					t.Fatalf("Strategy C SAVEPOINT isolation should preserve good neighbors, got errA=%v errB=%v", errA, errB)
				}
				snap := st.Snapshot()
				if snap.SavepointFallbacks == 0 || snap.EventsCommitted != 2 {
					t.Fatalf("expected SAVEPOINT fallback and 2 good commits, got %+v", snap)
				}
			}
		})
	}
}

// Matrix Case 12: Shutdown while a batch is pending + reject after close
func TestCrashMatrix_12_ShutdownWhileBatchPending(t *testing.T) {
	for _, strat := range protoStrategiesToTest() {
		t.Run(string(strat), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultConfig(strat)
			cfg.MaxBatchWait = 200 * time.Millisecond
			cfg.WriterLinger = 200 * time.Millisecond
			st, err := Open(context.Background(), filepath.Join(dir, "agent.db"), filepath.Join(dir, "identity.json"), cfg)
			if err != nil {
				t.Fatal(err)
			}

			rules := []detection.Rule{&detection.RealIOCExecRule{}}
			const workers = 6
			var committed atomic.Int64
			var errs atomic.Int64
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					evs := []*events.CanonicalEvent{
						buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "pend_shut", uint64(idx*2+1), false),
						buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "pend_shut", uint64(idx*2+2), false),
					}
					if err := st.IngestBatch(context.Background(), evaluateBatchItems(evs, st.DeviceID(), st.StreamGenerationID(), rules)); err == nil {
						committed.Add(2)
					} else {
						errs.Add(1)
					}
				}(w)
			}
			// Give goroutines a moment to enqueue into writer before closing synchronously.
			time.Sleep(15 * time.Millisecond)
			if err := st.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			wg.Wait()

			// Any post-close submission must return cleanly without panicking.
			extra := buildSourceOnlyEvent("t1", "s1", st.DeviceID(), "after_close", 999, false)
			_ = st.IngestBatch(context.Background(), evaluateBatchItems([]*events.CanonicalEvent{extra}, st.DeviceID(), st.StreamGenerationID(), rules))

			verify, cnt := openProductionVerifyStorage(t, dir)
			defer verify.Close()
			if cnt.PendingSourceEventsCount != committed.Load() {
				t.Fatalf("acknowledged vs persisted mismatch on pending-shutdown: persisted=%d acked=%d errs=%d",
					cnt.PendingSourceEventsCount, committed.Load(), errs.Load())
			}
		})
	}
}

func splitNonEmptyLines(raw string) []string {
	var out []string
	cur := 0
	for i := 0; i <= len(raw); i++ {
		if i == len(raw) || raw[i] == '\n' {
			line := raw[cur:i]
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			if line != "" {
				out = append(out, line)
			}
			cur = i + 1
		}
	}
	return out
}
