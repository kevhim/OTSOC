package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func copyFileIfExists(src, dst string) error {
	data, err := os.ReadFile(src)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return os.WriteFile(dst, data, 0600)
}

func TestGroupWriterCrash_WALReopenRecovery_NoFalseAcks(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dbPath := filepath.Join(srcDir, "crash_src.db")

	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	s := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	var batch []*interfaces.ScanStatusRecord
	for i := 1; i <= 20; i++ {
		ev := makeValidCanonicalEvent(60000+i, "tenant-crash", "fs", "filesystem", "INFO", map[string]interface{}{"i": i})
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("store %d: %v", i, err)
		}
		batch = append(batch, &interfaces.ScanStatusRecord{
			Status: "COMPLETE_NO_FINDINGS", SourceEventID: ev.EventID, TenantID: "tenant-crash", TotalRules: 4, RulesEvaluated: 4,
		})
	}
	errs, batchErr := s.StoreScanStatusBatch(ctx, batch)
	if batchErr != nil {
		t.Fatal(batchErr)
	}
	for i, e := range errs {
		if e != nil {
			t.Fatalf("scan status %d err: %v", i, e)
		}
	}

	// Simulate abrupt power loss by cloning live db + wal + shm BEFORE Close() checkpoints them!
	crashDir := t.TempDir()
	crashDB := filepath.Join(crashDir, "crash_reopen.db")
	for _, suf := range []string{"", "-wal", "-shm"} {
		if err := copyFileIfExists(dbPath+suf, crashDB+suf); err != nil {
			t.Fatalf("copy %s: %v", suf, err)
		}
	}
	_ = s.Close()

	reopened := NewSQLiteStorageWithGroupWriter(crashDB, "", 50*1024*1024, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatalf("reopen crashed DB+WAL: %v", err)
	}
	defer reopened.Close()

	var evCount, stCount int
	if err := reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&evCount); err != nil {
		t.Fatal(err)
	}
	if err := reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status WHERE status_acked = 0`).Scan(&stCount); err != nil {
		t.Fatal(err)
	}
	if evCount != 20 || stCount != 20 {
		t.Fatalf("expected all 20 events and 20 unacked scan statuses recovered after uncheckpointed WAL crash, got events=%d statuses=%d", evCount, stCount)
	}

	// Verify continuous sequence allocation after crash recovery.
	evNext := makeValidCanonicalEvent(60999, "tenant-crash", "fs", "filesystem", "INFO", nil)
	if err := reopened.Store(ctx, evNext); err != nil {
		t.Fatal(err)
	}
	if evNext.SeqNo != 21 {
		t.Fatalf("expected next_seq_no == 21 after WAL recovery, got %d", evNext.SeqNo)
	}
}

func TestGroupWriterCrash_UncertainCommitRollback_ZeroFalseAcks(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "uncertain_crash.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	s := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	seed := makeValidCanonicalEvent(61001, "tenant-uc", "fs", "filesystem", "INFO", nil)
	if err := s.Store(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status: "COMPLETE_NO_FINDINGS", SourceEventID: seed.EventID, TenantID: "tenant-uc", TotalRules: 1, RulesEvaluated: 1,
	}); err != nil {
		t.Fatal(err)
	}
	sid := deterministicScanStatusID("tenant-uc", seed.EventID)

	// Force IO/commit failure across simultaneous Store + AckScanStatusSingle + RemoveEvent.
	s.testFaultInjectWriterTxCommit = func() error {
		return errors.New("simulated EIO at commit boundary")
	}

	w := s.activeWriter()
	opNew := &writeOp{kind: opStoreEvents, eventsList: []*events.CanonicalEvent{makeValidCanonicalEvent(61002, "tenant-uc", "fs", "filesystem", "INFO", nil)}}
	opAck := &writeOp{kind: opAckScanStatusSingle, statusID: sid}
	opRem := &writeOp{kind: opRemoveEvents, removeEventIDs: []string{seed.EventID}}
	batch := []*writeOp{opNew, opAck, opRem}
	for _, op := range batch {
		op.ctx = ctx
		op.enqueuedAt = time.Now()
		op.done = make(chan writeOpResult, 1)
		op.state.Store(opStatePickedUp)
	}
	w.executeGroupUnit(batch)

	for idx, op := range batch {
		res := <-op.done
		if !errors.Is(res.err, ErrStoreUncertain) {
			t.Fatalf("expected op %d to report ErrStoreUncertain on commit failure, got %+v", idx, res)
		}
	}
	if opNew.eventsList[0].SeqNo != 0 {
		t.Fatalf("expected failed opNew caller event seq_no restored to 0, got %d", opNew.eventsList[0].SeqNo)
	}

	s.testFaultInjectWriterTxCommit = nil
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	// Seed must NOT have been removed; sid must NOT be ACKed; failed new event must NOT exist.
	var seedCnt, newCnt int
	_ = reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, seed.EventID).Scan(&seedCnt)
	_ = reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, opNew.eventsList[0].EventID).Scan(&newCnt)
	if seedCnt != 1 || newCnt != 0 {
		t.Fatalf("atomicity broken across reopen: seedCnt=%d newCnt=%d", seedCnt, newCnt)
	}
	acked, err := reopened.IsScanStatusCompactable(ctx, "tenant-uc", seed.EventID)
	if err != nil || acked {
		t.Fatalf("expected scan status unacked after rollback, acked=%v err=%v", acked, err)
	}
}

func TestGroupWriterCrash_ExternalLossBridgePreStorageFlushAndRestart(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "sidecar_gw.db")
	sidecarPath := filepath.Join(tmp, "overflow.sidecar.json")

	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	s := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	bridge := NewExternalLossBridge(s, sidecarPath)
	bridge.Start(ctx)
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID:   "tenant-ext",
		Source:     "eventqueue",
		Severity:   "INFO",
		LossKind:   LossKindExternalQueueDrop,
		LossReason: "eventqueue_at_capacity",
		Count:      7,
	})

	// Flush bridge -> group writer -> DB cleanly via PreStorageCloseFlush before Close().
	flushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := s.PreStorageCloseFlush(flushCtx, bridge); err != nil {
		t.Fatalf("PreStorageCloseFlush with group writer: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify sidecar loss persisted durably.
	reopened := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	sum, err := reopened.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 7 {
		t.Fatalf("expected 7 external queue dropped events across PreStorageCloseFlush+restart, got %+v", sum)
	}
}
