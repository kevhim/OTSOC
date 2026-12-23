package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestRetentionPrototype_NonDestructiveAckedCleanCompaction(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ret_proto.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// Default disabled: CompactAckedCleanScanStatuses(ctx, 0, 100) must be a no-op.
	if n, err := db.CompactAckedCleanScanStatuses(ctx, 0, 100); err != nil || n != 0 {
		t.Fatalf("expected disabled no-op, got n=%d err=%v", n, err)
	}

	devID := db.GetDeviceID()
	genID := db.GetStreamGenerationID()
	var evs []*events.CanonicalEvent
	for i := 0; i < 12; i++ {
		tenant := "tenant-a"
		if i >= 6 {
			tenant = "tenant-b"
		}
		evs = append(evs, &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 71000+i),
			TenantID:           tenant,
			SiteID:             "site-01",
			DeviceID:           devID,
			StreamGenerationID: genID,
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
	for i, ev := range evs {
		st := "COMPLETE_NO_FINDINGS"
		fc := 0
		if i == 1 || i == 7 {
			st = "COMPLETE_WITH_FINDINGS"
			fc = 1
		}
		recs = append(recs, &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			Status:             st,
			TotalRules:         1,
			RulesEvaluated:     1,
			FindingsCount:      fc,
		})
	}
	if _, err := db.StoreScanStatusBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}

	// ACK first 10 statuses (leaving last 2 unACKed).
	pending, err := db.GetPendingScanStatuses(ctx, 100)
	if err != nil || len(pending) != 12 {
		t.Fatalf("expected 12 pending statuses, got %d err=%v", len(pending), err)
	}
	byTenant := map[string][]interfaces.ScanStatusAckTarget{}
	for i := 0; i < 10; i++ {
		sha, _ := pending[i].PayloadSHA256()
		byTenant[pending[i].TenantID] = append(byTenant[pending[i].TenantID], interfaces.ScanStatusAckTarget{
			StatusID:      pending[i].StatusID,
			PayloadSHA256: sha,
		})
	}
	var acks []ForwarderStatusAck
	for ten, tgts := range byTenant {
		acks = append(acks, ForwarderStatusAck{TenantID: ten, DeviceID: devID, Targets: tgts})
	}
	if _, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{StatusAcks: acks}); err != nil {
		t.Fatal(err)
	}

	// Compact ACKed clean statuses keeping only 2 most recent.
	// 8 ACKed COMPLETE_NO_FINDINGS + 2 ACKed COMPLETE_WITH_FINDINGS + 2 unACKed:
	// Only 8 - 2 = 6 ACKed clean rows should be compacted; findings & unACKed MUST remain.
	compacted, err := db.CompactAckedCleanScanStatuses(ctx, 2, 50)
	if err != nil {
		t.Fatalf("CompactAckedCleanScanStatuses failed: %v", err)
	}
	if compacted != 6 {
		t.Fatalf("expected 6 compacted ACKed clean rows, got %d", compacted)
	}

	// Duplicate ACK idempotency check after compaction.
	if _, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{StatusAcks: acks}); err != nil {
		t.Fatalf("duplicate ACK after compaction failed: %v", err)
	}

	// Restart and verify 2 unACKed pending statuses + 2 findings + 2 retained clean ACKed = 6 rows remain.
	if err := db.CloseWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	reopened := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	remPending, err := reopened.GetPendingScanStatuses(ctx, 100)
	if err != nil || len(remPending) != 2 {
		t.Fatalf("expected 2 unACKed pending statuses preserved across compaction+restart, got %d err=%v", len(remPending), err)
	}
	var totalRows int64
	if err := reopened.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status`).Scan(&totalRows); err != nil {
		t.Fatal(err)
	}
	if totalRows != 6 {
		t.Fatalf("expected 6 total rows (2 unACKed + 2 findings + 2 recent clean ACKed), got %d", totalRows)
	}
}

func TestRetentionPrototype_DuplicateReplayAfterCompactionAndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ret_replay.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}

	devID := db.GetDeviceID()
	genID := db.GetStreamGenerationID()

	// 1. Persist and ACK 4 clean events across two tenants.
	var evs []*events.CanonicalEvent
	for i := 0; i < 4; i++ {
		ten := "tenant-alpha"
		if i >= 2 {
			ten = "tenant-beta"
		}
		evs = append(evs, &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 72000+i),
			TenantID:           ten,
			SiteID:             "site-01",
			DeviceID:           devID,
			StreamGenerationID: genID,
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

	pending, err := db.GetPendingScanStatuses(ctx, 100)
	if err != nil || len(pending) != 4 {
		t.Fatalf("expected 4 pending, got %d err=%v", len(pending), err)
	}
	byTen := map[string][]interfaces.ScanStatusAckTarget{}
	for _, p := range pending {
		sha, _ := p.PayloadSHA256()
		byTen[p.TenantID] = append(byTen[p.TenantID], interfaces.ScanStatusAckTarget{
			StatusID:      p.StatusID,
			PayloadSHA256: sha,
		})
	}
	var acks []ForwarderStatusAck
	for ten, tgts := range byTen {
		acks = append(acks, ForwarderStatusAck{TenantID: ten, DeviceID: devID, Targets: tgts})
	}
	if _, err := db.CommitForwarderBatch(ctx, ForwarderMutationBatch{StatusAcks: acks}); err != nil {
		t.Fatal(err)
	}

	// 2. Compact oldest 2 ACKed clean rows (keepRecent=2).
	compacted, err := db.CompactAckedCleanScanStatuses(ctx, 2, 10)
	if err != nil || compacted != 2 {
		t.Fatalf("expected 2 compacted, got %d err=%v", compacted, err)
	}

	// 3. Restart and replay the compacted source event (same EventID & seq_no) -> must not crash or corrupt watermarks.
	if err := db.CloseWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	reopened := NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := reopened.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	// Replay event[0] (whose detailed scan_status row was compacted): StoreBatch must remain idempotent.
	if _, err := reopened.StoreBatch(ctx, []*events.CanonicalEvent{evs[0]}); err != nil {
		t.Fatalf("replay StoreBatch after compaction: %v", err)
	}
	// Verify watermark contiguous_prefix_seq did not regress.
	sum, err := reopened.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Watermarks) == 0 || sum.Watermarks[0].ContiguousPrefixSeq < 4 {
		t.Fatalf("expected watermark contiguous_prefix_seq >= 4 preserved after compaction+replay, got %+v", sum.Watermarks)
	}
}
