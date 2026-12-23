package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestGroupWriter_StoreDetectionBatch_SingleCommitAndPartialFindingFailure(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "det_coord.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Seed 4 scannable source events.
	var sources []*events.CanonicalEvent
	for i := 1; i <= 4; i++ {
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 91000+i),
			TenantID:      "tenant-opt",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		}
		sources = append(sources, ev)
	}
	errs, err := db.StoreBatch(ctx, sources)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}

	findings := []*events.CanonicalEvent{
		{
			EventID:       "00000000-0000-4000-8000-000000911001",
			TenantID:      "tenant-opt",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "local_detection",
			Category:      events.CategoryDetectionFinding,
			Severity:      "CRITICAL",
			SchemaVersion: events.CurrentSchemaVersion,
			Metadata: map[string]interface{}{
				"evidence_event_ids": []string{sources[0].EventID},
			},
		},
		{
			EventID:       "00000000-0000-4000-8000-000000911003",
			TenantID:      "tenant-opt",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "local_detection",
			Category:      events.CategoryDetectionFinding,
			Severity:      "CRITICAL",
			SchemaVersion: events.CurrentSchemaVersion,
			Metadata: map[string]interface{}{
				"evidence_event_ids": []string{sources[2].EventID},
			},
		},
	}

	recs := make([]*interfaces.ScanStatusRecord, len(sources))
	for i, src := range sources {
		st := "COMPLETE_NO_FINDINGS"
		fc := 0
		if i == 0 || i == 2 {
			st = "COMPLETE_WITH_FINDINGS"
			fc = 1
		}
		recs[i] = &interfaces.ScanStatusRecord{
			SourceEventID:      src.EventID,
			TenantID:           src.TenantID,
			DeviceID:           src.DeviceID,
			StreamGenerationID: src.StreamGenerationID,
			SeqNo:              src.SeqNo,
			Status:             st,
			TotalRules:         1,
			RulesEvaluated:     1,
			FindingsCount:      fc,
			DurationMS:         2,
		}
	}

	commitsBefore := db.WriterDiagnostics().CommitCount
	fErrs, stErrs, bErr := db.StoreDetectionBatch(ctx, findings, []int{0, 2}, recs)
	commitsAfter := db.WriterDiagnostics().CommitCount
	if bErr != nil {
		t.Fatalf("StoreDetectionBatch failed: %v", bErr)
	}
	if commitsAfter-commitsBefore != 1 {
		t.Fatalf("expected 1 single atomic SQLite commit for StoreDetectionBatch, got delta=%d", commitsAfter-commitsBefore)
	}
	for i, e := range fErrs {
		if e != nil {
			t.Fatalf("unexpected finding error %d: %v", i, e)
		}
	}
	for i, e := range stErrs {
		if e != nil {
			t.Fatalf("unexpected status error %d: %v", i, e)
		}
	}

	sum, err := db.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Watermarks) != 1 || sum.Watermarks[0].ScannedTotal != 4 || sum.Watermarks[0].ContiguousPrefixSeq < 6 {
		t.Fatalf("unexpected watermark after StoreDetectionBatch: %+v", sum.Watermarks)
	}

	// Partial SAVEPOINT path: mismatched DeviceID finding forces SAVEPOINT fallback and skips only its mapped status.
	ev5 := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000091005",
		TenantID:      "tenant-opt",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/start",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	ev6 := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000091006",
		TenantID:      "tenant-opt",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/start",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if _, err := db.StoreBatch(ctx, []*events.CanonicalEvent{ev5, ev6}); err != nil {
		t.Fatal(err)
	}

	badFinding := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000911005",
		TenantID:      "tenant-opt",
		DeviceID:      "wrong-device",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionFinding,
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"evidence_event_ids": []string{ev5.EventID}},
	}
	goodFinding := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000911006",
		TenantID:      "tenant-opt",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionFinding,
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"evidence_event_ids": []string{ev6.EventID}},
	}
	recs2 := []*interfaces.ScanStatusRecord{
		{
			SourceEventID:      ev5.EventID,
			TenantID:           ev5.TenantID,
			DeviceID:           ev5.DeviceID,
			StreamGenerationID: ev5.StreamGenerationID,
			SeqNo:              ev5.SeqNo,
			Status:             "COMPLETE_WITH_FINDINGS",
			FindingsCount:      1,
		},
		{
			SourceEventID:      ev6.EventID,
			TenantID:           ev6.TenantID,
			DeviceID:           ev6.DeviceID,
			StreamGenerationID: ev6.StreamGenerationID,
			SeqNo:              ev6.SeqNo,
			Status:             "COMPLETE_WITH_FINDINGS",
			FindingsCount:      1,
		},
	}

	fErrs2, stErrs2, bErr2 := db.StoreDetectionBatch(ctx, []*events.CanonicalEvent{badFinding, goodFinding}, []int{0, 1}, recs2)
	if bErr2 != nil {
		t.Fatalf("unexpected batch err on savepoint partial failure: %v", bErr2)
	}
	if fErrs2[0] == nil || fErrs2[1] != nil {
		t.Fatalf("expected badFinding error and goodFinding success, got fErrs=%v", fErrs2)
	}
	if !errors.Is(stErrs2[0], ErrStatusSkippedDueToFindingFailure) || stErrs2[1] != nil {
		t.Fatalf("expected skipped status[0] and nil status[1], got stErrs=%v", stErrs2)
	}
	if db.WriterDiagnostics().SavepointFallbacks == 0 {
		t.Fatal("expected SAVEPOINT fallback count > 0 on partial finding failure")
	}
}

func TestGroupWriter_RemoveEventsFastPath_WithAndWithoutFindingRefs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rem_fast.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Part A: no finding_evidence_refs rows -> chunked fast DELETE.
	var batch []*events.CanonicalEvent
	for i := 1; i <= 70; i++ {
		batch = append(batch, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 92000+i),
			TenantID:      "tenant-rem",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		})
	}
	if _, err := db.StoreBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}

	var toRemove []string
	for i := 0; i < 68; i++ {
		toRemove = append(toRemove, batch[i].EventID)
	}
	if err := db.RemoveEventsBatch(ctx, toRemove); err != nil {
		t.Fatalf("fast RemoveEventsBatch failed: %v", err)
	}
	rem, err := db.GetPendingEvents(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rem) != 2 {
		t.Fatalf("expected 2 remaining events after chunked fast delete of 68, got %d", len(rem))
	}

	// Part B: add finding referencing batch[68], then remove source first -> ref transitions to FORWARDED_ACKED.
	finding := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000929999",
		TenantID:      "tenant-rem",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionFinding,
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"evidence_event_ids": []string{batch[68].EventID}},
	}
	if err := db.Store(ctx, finding); err != nil {
		t.Fatal(err)
	}
	if err := db.RemoveEventsBatch(ctx, []string{batch[68].EventID}); err != nil {
		t.Fatalf("slow RemoveEventsBatch failed: %v", err)
	}
	var evState string
	if err := db.GetDB().QueryRowContext(ctx,
		`SELECT evidence_state FROM finding_evidence_refs WHERE finding_event_id = ? AND source_event_id = ?`,
		finding.EventID, batch[68].EventID).Scan(&evState); err != nil {
		t.Fatal(err)
	}
	if evState != "FORWARDED_ACKED" {
		t.Fatalf("expected evidence_state=FORWARDED_ACKED, got %q", evState)
	}
}

func TestGroupWriter_CommitForwarderBatch_FastAndSavepointPartialFailure(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_coord.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var evs []*events.CanonicalEvent
	for i := 1; i <= 4; i++ {
		evs = append(evs, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 93000+i),
			TenantID:      "tenant-fwdb",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		})
	}
	if _, err := db.StoreBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	recs := make([]*interfaces.ScanStatusRecord, 4)
	for i, ev := range evs {
		recs[i] = &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			Status:             "COMPLETE_NO_FINDINGS",
		}
	}
	if _, err := db.StoreScanStatusBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}

	pending, err := db.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pending) != 4 {
		t.Fatalf("expected 4 pending statuses, got %d err=%v", len(pending), err)
	}
	sha0, _ := pending[0].PayloadSHA256()
	sha1, _ := pending[1].PayloadSHA256()
	sha2, _ := pending[2].PayloadSHA256()
	sha3, _ := pending[3].PayloadSHA256()

	commitsBefore := db.WriterDiagnostics().CommitCount
	fRes, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		RemoveEventIDs: []string{evs[0].EventID, evs[1].EventID},
		StatusAcks: []ForwarderStatusAck{
			{
				TenantID: "tenant-fwdb",
				DeviceID: evs[0].DeviceID,
				Targets: []interfaces.ScanStatusAckTarget{
					{StatusID: pending[0].StatusID, PayloadSHA256: sha0},
				},
			},
		},
		StatusFailures: []ForwarderStatusFailure{
			{
				TenantID: "tenant-fwdb",
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[1].StatusID, PayloadSHA256: sha1}},
				SendErr:  errors.New("http 404"),
			},
		},
		StatusConflicts: []ForwarderStatusConflict{
			{
				TenantID:      "tenant-fwdb",
				StatusID:      pending[2].StatusID,
				PayloadSHA256: sha2,
				Reason:        "conflict test",
			},
		},
	})
	commitsAfter := db.WriterDiagnostics().CommitCount
	if err != nil {
		t.Fatalf("CommitForwarderBatch failed: %v", err)
	}
	if commitsAfter-commitsBefore != 1 {
		t.Fatalf("expected 1 single SQLite commit for mixed ForwarderMutationBatch, got delta=%d", commitsAfter-commitsBefore)
	}
	if fRes.RemoveErr != nil || fRes.StatusAckErrs[0] != nil || fRes.StatusFailureErrs[0] != nil || fRes.StatusConflictErrs[0] != nil {
		t.Fatalf("unexpected sub-errors in happy CommitForwarderBatch: %+v", fRes)
	}

	// Stale SHA test: bad SHA does not ACK pending[1].
	fResBadSHA, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		StatusAcks: []ForwarderStatusAck{
			{
				TenantID: "tenant-fwdb",
				DeviceID: evs[0].DeviceID,
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[1].StatusID, PayloadSHA256: "0000badsha"}},
			},
		},
	})
	if err != nil || fResBadSHA.StatusAckErrs[0] != nil {
		t.Fatalf("unexpected error on stale-SHA ACK ignore: err=%v res=%+v", err, fResBadSHA)
	}
	var p1Acked int
	if err := db.GetDB().QueryRowContext(ctx, `SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, pending[1].StatusID).Scan(&p1Acked); err != nil {
		t.Fatal(err)
	}
	if p1Acked != 0 {
		t.Fatalf("expected pending[1] to remain unACKed on SHA mismatch, got %d", p1Acked)
	}

	// Partial failure test: ev[2] removal + valid ACK for pending[3] vs invalid empty-deviceID ACK -> SAVEPOINT isolates valid ones!
	fRes2, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		RemoveEventIDs: []string{evs[2].EventID},
		StatusAcks: []ForwarderStatusAck{
			{
				TenantID: "tenant-fwdb",
				DeviceID: evs[0].DeviceID,
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[3].StatusID, PayloadSHA256: sha3}},
			},
			{
				TenantID: "tenant-fwdb",
				DeviceID: "",
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[1].StatusID, PayloadSHA256: sha1}},
			},
		},
	})
	if err != nil {
		t.Fatalf("unexpected outer error during SAVEPOINT isolation: %v", err)
	}
	if fRes2.RemoveErr != nil || fRes2.StatusAckErrs[0] != nil || fRes2.StatusAckErrs[1] == nil {
		t.Fatalf("expected RemoveErr=nil, Ack[0]=nil, Ack[1]!=nil; got %+v", fRes2)
	}
	var p3Acked int
	_ = db.GetDB().QueryRowContext(ctx, `SELECT status_acked FROM detection_scan_status WHERE status_id = ?`, pending[3].StatusID).Scan(&p3Acked)
	if p3Acked != 1 {
		t.Fatalf("expected valid pending[3] to commit despite sibling Ack[1] SAVEPOINT rollback")
	}
}

func TestGroupWriter_BatchedSeqAndRollbackPreservesNextSeq(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_batch.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var evs []*events.CanonicalEvent
	for i := 1; i <= 5; i++ {
		evs = append(evs, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 94000+i),
			TenantID:      "tenant-seq",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		})
	}
	errs, bErr := db.StoreBatch(ctx, evs)
	if bErr != nil {
		t.Fatal(bErr)
	}
	for i, e := range errs {
		if e != nil {
			t.Fatal(e)
		}
		if evs[i].SeqNo != int64(i+1) {
			t.Fatalf("expected contiguous SeqNo=%d, got %d", i+1, evs[i].SeqNo)
		}
	}

	// Force tryFastGroupCommit rollback mid-StoreBatch: 1 valid + 1 bad device + 1 valid -> next seq stays strictly contiguous (6, 7)!
	ev6 := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000094006",
		TenantID:      "tenant-seq",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/start",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	evBad := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000094099",
		TenantID:      "tenant-seq",
		DeviceID:      "mismatched-device",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/start",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	ev7 := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000094007",
		TenantID:      "tenant-seq",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/start",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	errs2, bErr2 := db.StoreBatch(ctx, []*events.CanonicalEvent{ev6, evBad, ev7})
	if bErr2 != nil {
		t.Fatal(bErr2)
	}
	if errs2[0] != nil || errs2[1] == nil || errs2[2] != nil {
		t.Fatalf("unexpected mixed StoreBatch errs: %v", errs2)
	}
	if ev6.SeqNo != 6 || ev7.SeqNo != 7 {
		t.Fatalf("expected contiguous SeqNo 6 & 7 after SAVEPOINT rollback of bad event, got %d & %d", ev6.SeqNo, ev7.SeqNo)
	}
	var dbNextSeq int64
	if err := db.GetDB().QueryRowContext(ctx, "SELECT next_seq_no FROM agent_state WHERE id = 1").Scan(&dbNextSeq); err != nil {
		t.Fatal(err)
	}
	if dbNextSeq != 8 {
		t.Fatalf("expected agent_state.next_seq_no=8, got %d", dbNextSeq)
	}
}

func TestGroupWriter_PageSizeAndWALAutoCheckpoint_OptInAndLegacyUntouched(t *testing.T) {
	ctx := context.Background()

	// Legacy disabled keeps default 4096 page_size and 1000 wal_autocheckpoint.
	legacyPath := filepath.Join(t.TempDir(), "legacy_pg.db")
	legacy := NewSQLiteStorage(legacyPath, "", 50*1024*1024)
	if err := legacy.Init(ctx); err != nil {
		t.Fatal(err)
	}
	var lPageSize, lCkpt int64
	_ = legacy.GetDB().QueryRowContext(ctx, "PRAGMA page_size;").Scan(&lPageSize)
	_ = legacy.GetDB().QueryRowContext(ctx, "PRAGMA wal_autocheckpoint;").Scan(&lCkpt)
	_ = legacy.Close()
	if lPageSize != 4096 || lCkpt != 1000 {
		t.Fatalf("expected legacy page_size=4096 wal_autocheckpoint=1000, got %d / %d", lPageSize, lCkpt)
	}

	// Opt-in PageSize=1024 sets ~12.3 MiB equivalent wal_autocheckpoint=12000 on writer conn.
	optPath := filepath.Join(t.TempDir(), "opt_1024.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	cfg.PageSize = 1024
	opt := NewSQLiteStorageWithGroupWriter(optPath, "", 50*1024*1024, cfg)
	if err := opt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	var oPageSize, oCkpt int64
	_ = opt.GetDB().QueryRowContext(ctx, "PRAGMA page_size;").Scan(&oPageSize)
	_ = opt.activeWriter().conn.QueryRowContext(ctx, "PRAGMA wal_autocheckpoint;").Scan(&oCkpt)
	_ = opt.Close()
	if oPageSize != 1024 || oCkpt != 12000 {
		t.Fatalf("expected opt-in page_size=1024 wal_autocheckpoint=12000, got %d / %d", oPageSize, oCkpt)
	}

	// Reopen existing 4096 DB with PageSize=1024 must NOT migrate/alter existing page_size.
	cfgReopen := DefaultGroupWriterConfig()
	cfgReopen.Enabled = true
	cfgReopen.PageSize = 1024
	reopen := NewSQLiteStorageWithGroupWriter(legacyPath, "", 50*1024*1024, cfgReopen)
	if err := reopen.Init(ctx); err != nil {
		t.Fatal(err)
	}
	var rPageSize, rCkpt int64
	_ = reopen.GetDB().QueryRowContext(ctx, "PRAGMA page_size;").Scan(&rPageSize)
	_ = reopen.activeWriter().conn.QueryRowContext(ctx, "PRAGMA wal_autocheckpoint;").Scan(&rCkpt)
	_ = reopen.Close()
	if rPageSize != 4096 || rCkpt != 3000 {
		t.Fatalf("expected existing DB reopen to keep page_size=4096 with ~12.3 MiB ckpt=3000, got %d / %d", rPageSize, rCkpt)
	}
	_ = json.Marshal // keep import check explicit if needed
}

func TestGroupWriter_WriteOpAttributionAndTableFootprint(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "attr_dbstat.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	cfg.PageSize = 1024
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var sources []*events.CanonicalEvent
	for i := 1; i <= 4; i++ {
		sources = append(sources, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 95000+i),
			TenantID:      "tenant-attr",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		})
	}
	if _, err := db.StoreBatch(ctx, sources); err != nil {
		t.Fatal(err)
	}

	finding := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000959001",
		TenantID:      "tenant-attr",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "local_detection",
		Category:      events.CategoryDetectionFinding,
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{"evidence_event_ids": []string{sources[0].EventID}},
	}
	recs := make([]*interfaces.ScanStatusRecord, 4)
	for i, src := range sources {
		st := "COMPLETE_NO_FINDINGS"
		fc := 0
		if i == 0 {
			st = "COMPLETE_WITH_FINDINGS"
			fc = 1
		}
		recs[i] = &interfaces.ScanStatusRecord{
			SourceEventID:      src.EventID,
			TenantID:           src.TenantID,
			DeviceID:           src.DeviceID,
			StreamGenerationID: src.StreamGenerationID,
			SeqNo:              src.SeqNo,
			Status:             st,
			TotalRules:         1,
			RulesEvaluated:     1,
			FindingsCount:      fc,
			DurationMS:         1,
		}
	}
	if _, _, err := db.StoreDetectionBatch(ctx, []*events.CanonicalEvent{finding}, []int{0}, recs); err != nil {
		t.Fatal(err)
	}

	pending, err := db.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pending) != 4 {
		t.Fatalf("expected 4 pending statuses, got %d err=%v", len(pending), err)
	}
	sha0, _ := pending[0].PayloadSHA256()
	sha1, _ := pending[1].PayloadSHA256()
	sha2, _ := pending[2].PayloadSHA256()

	if _, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		RemoveEventIDs: []string{sources[0].EventID, sources[1].EventID},
		StatusAcks: []ForwarderStatusAck{
			{
				TenantID: "tenant-attr",
				DeviceID: sources[0].DeviceID,
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[0].StatusID, PayloadSHA256: sha0}},
			},
		},
		StatusFailures: []ForwarderStatusFailure{
			{
				TenantID: "tenant-attr",
				Targets:  []interfaces.ScanStatusAckTarget{{StatusID: pending[1].StatusID, PayloadSHA256: sha1}},
				SendErr:  errors.New("http 404"),
			},
		},
		StatusConflicts: []ForwarderStatusConflict{
			{
				TenantID:      "tenant-attr",
				StatusID:      pending[2].StatusID,
				PayloadSHA256: sha2,
				Reason:        "conflict attr",
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	diag := db.WriterDiagnostics()
	attr := diag.Attribution
	if attr.WALPageSize != 1024 || attr.WALAutoCheckpointFrames != 12000 {
		t.Fatalf("expected WALPageSize=1024 WALAutoCheckpointFrames=12000, got %d / %d", attr.WALPageSize, attr.WALAutoCheckpointFrames)
	}
	if attr.EventInserts != 4 || attr.FindingInserts != 1 || attr.ScanStatusInserts != 4 {
		t.Fatalf("unexpected insert attribution: %+v", attr)
	}
	if attr.EventDeletes != 2 || attr.ScanStatusAckUpdates != 1 || attr.ScanStatusRetryUpdates != 1 || attr.ScanStatusConflictUpdates != 1 {
		t.Fatalf("unexpected mutation attribution: %+v", attr)
	}
	if attr.SequenceLedgerWrites == 0 || attr.WatermarkWrites == 0 || attr.EvidenceRefWrites == 0 {
		t.Fatalf("expected positive sequence/watermark/evidence writes, got %+v", attr)
	}
	if attr.WALBytesGrownTotal+attr.DBBytesGrownTotal == 0 {
		t.Fatalf("expected positive WAL/DB byte growth, got %+v", attr)
	}

	footprints, err := db.InspectSQLiteTableFootprint(ctx)
	if err != nil {
		t.Fatalf("InspectSQLiteTableFootprint failed: %v", err)
	}
	if len(footprints) == 0 {
		t.Fatal("expected non-empty dbstat footprints")
	}
	seen := make(map[string]TableFootprint)
	for _, fp := range footprints {
		seen[fp.Name] = fp
	}
	if seen["events"].Bytes <= 0 || seen["detection_scan_status"].Bytes <= 0 {
		t.Fatalf("expected positive dbstat bytes for events and detection_scan_status, got %+v", seen)
	}
}

func TestStage4_BacklogQuotaPressureEmergencyBypassAndReconnectRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "stage4_quota.db")
	// Use 256 KiB quota to exercise exact SQLiteStorage quota/CRITICAL-bypass/loss-accounting path deterministically.
	const testQuota = int64(256 * 1024)
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", testQuota, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Seed 10 events + unACKed scan statuses below quota, then fill quota with non-prunable CRITICAL findings.
	var preEvs []*events.CanonicalEvent
	var preRecs []*interfaces.ScanStatusRecord
	for i := 0; i < 10; i++ {
		ev := &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 96900+i),
			TenantID:           "tenant-s4",
			SiteID:             "site-01",
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			OccurredAt:         time.Now().UTC(),
			Source:             "process",
			Category:           "process/start",
			Severity:           "INFO",
			SchemaVersion:      events.CurrentSchemaVersion,
		}
		preEvs = append(preEvs, ev)
	}
	if _, err := db.StoreBatch(ctx, preEvs); err != nil {
		t.Fatalf("seed INFO StoreBatch: %v", err)
	}
	for _, ev := range preEvs {
		preRecs = append(preRecs, &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			Status:             "COMPLETE_NO_FINDINGS",
			TotalRules:         1,
			RulesEvaluated:     1,
		})
	}
	if errs, err := db.StoreScanStatusBatch(ctx, preRecs); err != nil {
		t.Fatalf("seed StoreScanStatusBatch: %v (errs=%v)", err, errs)
	}

	var storedCrit int
	padPayload := strings.Repeat("stage4-unprunable-backlog-padding-", 400) // ~13.6 KiB each
	for i := 0; i < 25; i++ {
		ev := &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 97000+i),
			TenantID:           "tenant-s4",
			SiteID:             "site-01",
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			OccurredAt:         time.Now().UTC(),
			Source:             "local_detection",
			Category:           events.CategoryDetectionFinding,
			Severity:           "CRITICAL",
			SchemaVersion:      events.CurrentSchemaVersion,
			Metadata:           map[string]interface{}{"pad": padPayload},
		}
		if err := db.Store(ctx, ev); err != nil {
			t.Fatalf("CRITICAL seed %d failed: %v", i, err)
		}
		storedCrit++
	}
	if storedCrit == 0 {
		t.Fatal("expected CRITICAL events persisted")
	}

	// Non-critical INFO event must now be rejected at the 256 KiB quota boundary.
	var rejectedInfo int
	errsInfo, bErr := db.StoreBatch(ctx, []*events.CanonicalEvent{{
		EventID:            "00000000-0000-4000-8000-000000998001",
		TenantID:           "tenant-s4",
		SiteID:             "site-01",
		DeviceID:           db.GetDeviceID(),
		StreamGenerationID: db.GetStreamGenerationID(),
		OccurredAt:         time.Now().UTC(),
		Source:             "process",
		Category:           "process/start",
		Severity:           "INFO",
		SchemaVersion:      events.CurrentSchemaVersion,
		Metadata:           map[string]interface{}{"pad": padPayload},
	}})
	if bErr != nil {
		t.Fatalf("StoreBatch INFO err: %v", bErr)
	}
	for _, e := range errsInfo {
		if e != nil {
			rejectedInfo++
		}
	}
	if rejectedInfo == 0 {
		t.Fatalf("expected non-critical INFO event rejected under 256 KiB backlog quota pressure")
	}

	// CRITICAL emergency event MUST bypass non-critical quota rejection and persist.
	crit := &events.CanonicalEvent{
		EventID:            "00000000-0000-4000-8000-000000999001",
		TenantID:           "tenant-s4",
		SiteID:             "site-01",
		DeviceID:           db.GetDeviceID(),
		StreamGenerationID: db.GetStreamGenerationID(),
		OccurredAt:         time.Now().UTC(),
		Source:             "local_detection",
		Category:           events.CategoryDetectionFinding,
		Severity:           "CRITICAL",
		SchemaVersion:      events.CurrentSchemaVersion,
	}
	if err := db.Store(ctx, crit); err != nil {
		t.Fatalf("expected CRITICAL event to bypass quota rejection, got: %v", err)
	}

	// Verify loss accounting recorded non-critical rejections + critical emergency bypass.
	var droppedTotal, rejectedBeforeCommit, critWrites int64
	if err := db.GetDB().QueryRowContext(ctx,
		`SELECT dropped_total, rejected_before_commit_total, critical_emergency_writes_total FROM agent_state WHERE id = 1`).
		Scan(&droppedTotal, &rejectedBeforeCommit, &critWrites); err != nil {
		t.Fatal(err)
	}
	if droppedTotal == 0 || rejectedBeforeCommit == 0 || critWrites == 0 {
		t.Fatalf("expected non-zero loss/emergency accounting, got dropped=%d rejected=%d crit=%d",
			droppedTotal, rejectedBeforeCommit, critWrites)
	}

	// Post-reconnection recovery: pending unACKed scan statuses drain cleanly to status_acked=1.
	pending, err := db.GetPendingScanStatuses(ctx, 5000)
	if err != nil || len(pending) == 0 {
		t.Fatalf("expected retained pending scan statuses, got %d err=%v", len(pending), err)
	}
	targets := make([]interfaces.ScanStatusAckTarget, 0, len(pending))
	for _, p := range pending {
		sha, _ := p.PayloadSHA256()
		targets = append(targets, interfaces.ScanStatusAckTarget{StatusID: p.StatusID, PayloadSHA256: sha})
	}
	if _, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		StatusAcks: []ForwarderStatusAck{{
			TenantID: "tenant-s4",
			DeviceID: db.GetDeviceID(),
			Targets:  targets,
		}},
	}); err != nil {
		t.Fatalf("post-reconnect ACK failed: %v", err)
	}
	var ackedCount int64
	if err := db.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status WHERE status_acked = 1`).Scan(&ackedCount); err != nil {
		t.Fatal(err)
	}
	if ackedCount != int64(len(pending)) {
		t.Fatalf("expected all %d retained statuses ACKed on recovery, got %d", len(pending), ackedCount)
	}
}

func TestStage6_NearQuotaBacklogRestartAndReconnectRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "stage6_restart.db")
	const testQuota = int64(256 * 1024)
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", testQuota, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Seed prolonged unACKed scan-status backlog + non-prunable WARNING/CRITICAL records near quota.
	var evs []*events.CanonicalEvent
	for i := 0; i < 20; i++ {
		evs = append(evs, &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 98100+i),
			TenantID:           "tenant-s6",
			SiteID:             "site-01",
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			OccurredAt:         time.Now().UTC(),
			Source:             "process",
			Category:           "process/start",
			Severity:           "INFO",
			SchemaVersion:      events.CurrentSchemaVersion,
		})
	}
	if _, err := db.StoreBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	var recs []*interfaces.ScanStatusRecord
	for _, ev := range evs {
		recs = append(recs, &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			Status:             "COMPLETE_NO_FINDINGS",
			TotalRules:         1,
			RulesEvaluated:     1,
		})
	}
	if _, err := db.StoreScanStatusBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}

	// Saturate quota with CRITICAL findings so INFO is repeatedly rejected while WAL grows.
	pad := strings.Repeat("stage6-near-quota-pad-", 500)
	for i := 0; i < 25; i++ {
		if err := db.Store(ctx, &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 98200+i),
			TenantID:           "tenant-s6",
			SiteID:             "site-01",
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			OccurredAt:         time.Now().UTC(),
			Source:             "local_detection",
			Category:           events.CategoryDetectionFinding,
			Severity:           "CRITICAL",
			SchemaVersion:      events.CurrentSchemaVersion,
			Metadata:           map[string]interface{}{"pad": pad},
		}); err != nil {
			t.Fatalf("CRITICAL seed %d failed: %v", i, err)
		}
	}

	// 2. Repeated INFO rejections.
	var infoRej int
	for i := 0; i < 3; i++ {
		errs, err := db.StoreBatch(ctx, []*events.CanonicalEvent{{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 98300+i),
			TenantID:           "tenant-s6",
			SiteID:             "site-01",
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			OccurredAt:         time.Now().UTC(),
			Source:             "process",
			Category:           "process/start",
			Severity:           "INFO",
			SchemaVersion:      events.CurrentSchemaVersion,
			Metadata:           map[string]interface{}{"pad": pad},
		}})
		if err == nil && len(errs) == 1 && errs[0] != nil {
			infoRej++
		}
	}
	if infoRej != 3 {
		t.Fatalf("expected 3 repeated INFO quota rejections, got %d", infoRej)
	}

	// 3. Measure quota overrun after FATAL emergency bypass + WAL growth.
	if err := db.Store(ctx, &events.CanonicalEvent{
		EventID:            "00000000-0000-4000-8000-000000984001",
		TenantID:           "tenant-s6",
		SiteID:             "site-01",
		DeviceID:           db.GetDeviceID(),
		StreamGenerationID: db.GetStreamGenerationID(),
		OccurredAt:         time.Now().UTC(),
		Source:             "local_detection",
		Category:           events.CategoryDetectionFinding,
		Severity:           "FATAL",
		SchemaVersion:      events.CurrentSchemaVersion,
		Metadata:           map[string]interface{}{"pad": pad},
	}); err != nil {
		t.Fatalf("FATAL bypass failed: %v", err)
	}
	var physBeforeClose int64
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if st, sErr := os.Stat(p); sErr == nil {
			physBeforeClose += st.Size()
		}
	}
	if physBeforeClose <= testQuota {
		t.Fatalf("expected critical bypass overrun above %d B quota, got %d B", testQuota, physBeforeClose)
	}
	t.Logf("Stage 6 near-quota overrun=%d B (quota=%d B, delta=+%d B)", physBeforeClose, testQuota, physBeforeClose-testQuota)

	// 4. Simulate clean process restart (close + reopen).
	if err := db.CloseWithContext(ctx); err != nil {
		t.Fatalf("CloseWithContext: %v", err)
	}
	reopened := NewSQLiteStorageWithGroupWriter(dbPath, "", testQuota, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatalf("reopen Init: %v", err)
	}
	defer reopened.Close()

	// 5. Verify accounting survived restart and receiver reconnection ACKs all 20 pending statuses.
	var rejAfter, critAfter int64
	if err := reopened.GetDB().QueryRowContext(ctx,
		`SELECT rejected_before_commit_total, critical_emergency_writes_total FROM agent_state WHERE id = 1`).
		Scan(&rejAfter, &critAfter); err != nil {
		t.Fatal(err)
	}
	if rejAfter < 3 || critAfter == 0 {
		t.Fatalf("expected persisted loss/emergency accounting after restart, got rejected=%d crit=%d", rejAfter, critAfter)
	}

	pending, err := reopened.GetPendingScanStatuses(ctx, 100)
	if err != nil || len(pending) != 20 {
		t.Fatalf("expected 20 retained pending statuses after restart, got %d err=%v", len(pending), err)
	}
	targets := make([]interfaces.ScanStatusAckTarget, 0, len(pending))
	for _, p := range pending {
		sha, _ := p.PayloadSHA256()
		targets = append(targets, interfaces.ScanStatusAckTarget{StatusID: p.StatusID, PayloadSHA256: sha})
	}
	if _, err := reopened.CommitForwarderBatch(ctx, ForwarderMutationBatch{
		StatusAcks: []ForwarderStatusAck{{
			TenantID: "tenant-s6",
			DeviceID: reopened.GetDeviceID(),
			Targets:  targets,
		}},
	}); err != nil {
		t.Fatalf("reconnect ACK after restart failed: %v", err)
	}
	var acked int64
	if err := reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status WHERE status_acked = 1`).Scan(&acked); err != nil {
		t.Fatal(err)
	}
	if acked != 20 {
		t.Fatalf("expected 20 ACKed scan statuses after reconnect, got %d", acked)
	}
}
