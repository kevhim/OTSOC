package ingestion

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func makeIngestTestEvent(n int) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", n),
		TenantID:      "tenant-ingest",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
}

func TestIngestion_GroupWriterCoalescingAndRuntimeRollback(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ingest_gw.db")
	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, gwCfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var batchHookCalls, batchHookEvents atomic.Uint64
	eng := NewEngine(db, Config{
		TenantID: "tenant-ingest",
		SiteID:   "site-01",
		OnCommittedBatch: func(c context.Context, committed []*events.CanonicalEvent) {
			batchHookCalls.Add(1)
			batchHookEvents.Add(uint64(len(committed)))
		},
	})

	ch := make(chan *events.CanonicalEvent, 64)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		eng.Run(ctx, ctx, ch)
	}()

	for i := 1; i <= 40; i++ {
		ch <- makeIngestTestEvent(70000 + i)
	}

	// Allow first micro-batch window to commit, then roll back SQLiteGroupWriter dynamically.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if eng.Accounting().CommittedTotal >= 32 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := db.SetGroupWriterEnabled(ctx, false); err != nil {
		t.Fatalf("runtime disable rollback: %v", err)
	}

	for i := 41; i <= 50; i++ {
		ch <- makeIngestTestEvent(70000 + i)
	}
	close(ch)
	wg.Wait()

	acc := eng.Accounting()
	if !acc.IngestionOutcomeReconciled() || acc.IngestedTotal != 50 || acc.CommittedTotal != 50 {
		t.Fatalf("unexpected ingestion accounting reconciliation: %+v", acc)
	}
	bm := eng.BatchMetrics()
	if bm.BatchFlushesTotal == 0 || bm.BatchedEventsTotal == 0 || batchHookCalls.Load() == 0 || batchHookEvents.Load() == 0 {
		t.Fatalf("expected active micro-batch metrics and OnCommittedBatch hook calls, got bm=%+v calls=%d evs=%d", bm, batchHookCalls.Load(), batchHookEvents.Load())
	}
	if bm.MaxAccumulationWaitMS > 200 {
		t.Fatalf("unexpected excessive accumulation wait (%v ms > 200ms)", bm.MaxAccumulationWaitMS)
	}
	if db.WriterEnabled() {
		t.Fatalf("expected WriterEnabled false after runtime rollback")
	}

	var count int
	if err := db.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 50 {
		t.Fatalf("expected 50 durable events across enabled->rollback transition, got %d", count)
	}
}

type mockUncertainBatchStore struct {
	sync.Mutex
	calls  int
	dlqIDs []string
}

func (m *mockUncertainBatchStore) Init(ctx context.Context) error { return nil }
func (m *mockUncertainBatchStore) Store(ctx context.Context, ev *events.CanonicalEvent) error {
	return storage.ErrStoreUncertain
}
func (m *mockUncertainBatchStore) StoreBatch(ctx context.Context, evs []*events.CanonicalEvent) ([]error, error) {
	m.Lock()
	m.calls++
	m.Unlock()
	errs := make([]error, len(evs))
	for i := range errs {
		errs[i] = storage.ErrStoreUncertain
	}
	return errs, nil
}
func (m *mockUncertainBatchStore) GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error) {
	return nil, nil
}
func (m *mockUncertainBatchStore) RemoveEvent(ctx context.Context, eventID string) error { return nil }
func (m *mockUncertainBatchStore) MarkFailed(ctx context.Context, eventID string, retryAfter int, err error) error {
	return nil
}
func (m *mockUncertainBatchStore) MoveToDLQ(ctx context.Context, event *events.CanonicalEvent, failureType, failureReason string) error {
	m.Lock()
	m.dlqIDs = append(m.dlqIDs, event.EventID)
	m.Unlock()
	return nil
}
func (m *mockUncertainBatchStore) GetDeviceID() string { return "dev-1" }
func (m *mockUncertainBatchStore) Close() error        { return nil }
func (m *mockUncertainBatchStore) WriterEnabled() bool { return true }
func (m *mockUncertainBatchStore) WriterMode() string  { return storage.WriterModeSQLiteGroupWriter }
func (m *mockUncertainBatchStore) WriterDiagnostics() storage.GroupWriterDiagnostics {
	return storage.GroupWriterDiagnostics{Enabled: true, Active: true}
}
func (m *mockUncertainBatchStore) FlushGroupWriter(ctx context.Context) error { return nil }
func (m *mockUncertainBatchStore) PreStorageCloseFlush(ctx context.Context, bridge *storage.ExternalLossBridge) error {
	return nil
}
func (m *mockUncertainBatchStore) CloseWithContext(ctx context.Context) error { return nil }

func TestIngestion_GroupWriterUncertainCommitRoutesToDLQAndReconciles(t *testing.T) {
	ctx := context.Background()
	store := &mockUncertainBatchStore{}
	eng := NewEngine(store, Config{
		TenantID:           "tenant-u",
		SiteID:             "site-1",
		RetryDelay:         time.Millisecond,
		EmergencySpillPath: filepath.Join(t.TempDir(), "spill.log"),
	})
	ch := make(chan *events.CanonicalEvent, 8)
	for i := 1; i <= 3; i++ {
		ch <- makeIngestTestEvent(71000 + i)
	}
	close(ch)
	eng.Run(ctx, ctx, ch)

	acc := eng.Accounting()
	if !acc.IngestionOutcomeReconciled() || acc.RecoveredDLQTotal != 3 || acc.IngestedTotal != 3 {
		t.Fatalf("expected 3 uncertain batch items recovered cleanly to DLQ, got %+v", acc)
	}
}
