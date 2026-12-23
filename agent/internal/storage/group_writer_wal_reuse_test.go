package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/pkg/events"
)

func TestGroupWriter_WALReuseAfterCheckpoint(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "wal_reuse.db")
	cfg := DefaultGroupWriterConfig()
	cfg.Enabled = true

	st := NewSQLiteStorageWithGroupWriter(dbPath, "tenant-1", 50*1024*1024, cfg)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer func() { _ = st.CloseWithContext(ctx) }()

	makeEv := func(i int) *events.CanonicalEvent {
		return &events.CanonicalEvent{
			EventID:  fmt.Sprintf("ev-wal-%d-%d", i, time.Now().UnixNano()),
			TenantID: "tenant-1",
			DeviceID: st.deviceID,
			Category: "process",
			Severity: "INFO",
		}
	}

	// 1. WAL growth without checkpoint.
	for i := 0; i < 10; i++ {
		if err := st.Store(ctx, makeEv(i)); err != nil {
			t.Fatalf("Store(%d): %v", i, err)
		}
	}
	d1 := st.WriterDiagnostics()
	if d1.Attribution.WALBytesGrownTotal == 0 {
		t.Fatalf("expected WALBytesGrownTotal > 0 before checkpoint, got 0")
	}

	// 2. Explicit truncate checkpoint.
	if _, err := st.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("PRAGMA wal_checkpoint(TRUNCATE): %v", err)
	}

	// 3. Subsequent writes after checkpoint.
	for i := 10; i < 20; i++ {
		if err := st.Store(ctx, makeEv(i)); err != nil {
			t.Fatalf("Store(%d): %v", i, err)
		}
	}
	d2 := st.WriterDiagnostics()
	var sumCombos uint64
	for _, v := range d2.Attribution.TxCombinationCounts {
		sumCombos += v
	}
	if sumCombos != d2.CommitCount {
		t.Fatalf("sum(TxCombinationCounts)=%d != CommitCount=%d", sumCombos, d2.CommitCount)
	}
}
