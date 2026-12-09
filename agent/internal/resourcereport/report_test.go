package resourcereport

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestConfig_InvalidOptions(t *testing.T) {
	// Duration <= 0
	err := ValidateConfig(Config{
		ReportPath: "test.json",
		Duration:   0,
		Interval:   time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "duration must be greater than 0") {
		t.Fatalf("expected duration error, got: %v", err)
	}

	// Interval < 100ms
	err = ValidateConfig(Config{
		ReportPath: "test.json",
		Duration:   time.Second,
		Interval:   50 * time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "at least 100ms") {
		t.Fatalf("expected interval minimum error, got: %v", err)
	}

	// Interval > Duration
	err = ValidateConfig(Config{
		ReportPath: "test.json",
		Duration:   time.Second,
		Interval:   2 * time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "must not exceed duration") {
		t.Fatalf("expected interval exceed duration error, got: %v", err)
	}

	// Expected samples exceeds MaxSamples
	err = ValidateConfig(Config{
		ReportPath: "test.json",
		Duration:   10 * time.Second,
		Interval:   100 * time.Millisecond, // 100 samples
		MaxSamples: 50,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds configured sample limit") {
		t.Fatalf("expected sample limit error, got: %v", err)
	}
}

func TestConfig_RefuseOverwrite(t *testing.T) {
	tmpDir := t.TempDir()
	existingFile := filepath.Join(tmpDir, "report.json")
	if err := os.WriteFile(existingFile, []byte("{}"), 0600); err != nil {
		t.Fatalf("failed to create existing file: %v", err)
	}

	err := ValidateConfig(Config{
		ReportPath: existingFile,
		Duration:   time.Second,
		Interval:   time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected already exists error, got: %v", err)
	}
}

func TestConfig_ProtectedFileConflicts(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "agent.db")
	idPath := filepath.Join(tmpDir, "identity.json")
	cfgPath := filepath.Join(tmpDir, "agent.json")
	spillPath := filepath.Join(tmpDir, "agent_emergency_spill.log")

	cases := []struct {
		name       string
		reportPath string
	}{
		{"DB Conflict", dbPath},
		{"WAL Conflict", dbPath + "-wal"},
		{"SHM Conflict", dbPath + "-shm"},
		{"Identity Conflict", idPath},
		{"Config Conflict", cfgPath},
		{"Emergency Spill Conflict", spillPath},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateConfig(Config{
				ReportPath:         tc.reportPath,
				Duration:           time.Second,
				Interval:           time.Second,
				DBPath:             dbPath,
				IdentityPath:       idPath,
				ConfigPath:         cfgPath,
				EmergencySpillPath: spillPath,
			})
			if err == nil || !strings.Contains(err.Error(), "conflicts with protected persistence file") {
				t.Fatalf("expected persistence conflict error for %s, got: %v", tc.reportPath, err)
			}
		})
	}
}

func TestConfig_WatchedDirectoryConflict(t *testing.T) {
	tmpDir := t.TempDir()
	watchedDir := filepath.Join(tmpDir, "monitored")
	if err := os.MkdirAll(watchedDir, 0755); err != nil {
		t.Fatalf("failed to mkdir: %v", err)
	}

	insideReport := filepath.Join(watchedDir, "nested", "report.json")

	err := ValidateConfig(Config{
		ReportPath:   insideReport,
		Duration:     time.Second,
		Interval:     time.Second,
		WatchedPaths: []string{watchedDir},
	})
	if err == nil || !strings.Contains(err.Error(), "inside watched directory") {
		t.Fatalf("expected watched directory rejection error, got: %v", err)
	}
}

func TestReport_MissingMetricsRemainNull(t *testing.T) {
	tmpDir := t.TempDir()
	reportPath := filepath.Join(tmpDir, "report.json")

	cfg := Config{
		ReportPath: reportPath,
		Profile:    "test-nulls",
		Duration:   time.Second,
		Interval:   time.Second,
	}

	reporter := NewReporter(cfg, []RuleInfo{
		{RuleID: "TEST-001", Version: "1.0", Severity: "LOW"},
	})

	// Add sample with null metrics
	reporter.AddSample(Sample{
		SampleIndex:      1,
		Timestamp:        time.Now().UTC().Format(time.RFC3339),
		CPUPercent:       nil, // Unavailable / not ready
		RSSBytes:         nil, // Unavailable
		PersistenceBytes: nil, // Unavailable
		GovernorState:    "NORMAL",
	})

	rep, err := reporter.Finalize("MEASUREMENT_COMPLETE")
	if err != nil {
		t.Fatalf("finalize failed: %v", err)
	}
	if rep.Summary.TotalSamples != 1 {
		t.Fatalf("expected 1 sample, got %d", rep.Summary.TotalSamples)
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("failed to read report file: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("invalid json: %v", err)
	}

	samples := parsed["samples"].([]interface{})
	sample0 := samples[0].(map[string]interface{})

	// Check null fields
	if sample0["cpu_percent"] != nil {
		t.Fatalf("expected cpu_percent to be null, got: %v", sample0["cpu_percent"])
	}
	if sample0["rss_bytes"] != nil {
		t.Fatalf("expected rss_bytes to be null, got: %v", sample0["rss_bytes"])
	}
	if sample0["persistence_bytes"] != nil {
		t.Fatalf("expected persistence_bytes to be null, got: %v", sample0["persistence_bytes"])
	}
	if sample0["queue_oldest_event_age_seconds"] != nil {
		t.Fatalf("expected queue_oldest_event_age_seconds to be null, got: %v", sample0["queue_oldest_event_age_seconds"])
	}
}

func TestReport_OutputByteLimit(t *testing.T) {
	tmpDir := t.TempDir()
	reportPath := filepath.Join(tmpDir, "report.json")

	cfg := Config{
		ReportPath:     reportPath,
		Duration:       time.Second,
		Interval:       time.Second,
		MaxOutputBytes: 100, // Very small byte limit
	}

	reporter := NewReporter(cfg, nil)
	reporter.AddSample(Sample{
		SampleIndex:   1,
		Timestamp:     time.Now().UTC().Format(time.RFC3339),
		GovernorState: "NORMAL",
	})

	_, err := reporter.Finalize("MEASUREMENT_COMPLETE")
	if err == nil || !strings.Contains(err.Error(), "exceeds output limit") {
		t.Fatalf("expected byte limit exceeded error, got: %v", err)
	}
	if reporter.reportingErrors != 1 {
		t.Fatalf("expected 1 reporting error, got %d", reporter.reportingErrors)
	}
}

func TestShutdownCoordinator_TimerSignalOverlap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	drainTimeout := 200 * time.Millisecond
	coord := NewShutdownCoordinator(cancel, drainCancel, drainTimeout)

	var drainStartedCount int32
	coord.onDrainStart = func() {
		atomic.AddInt32(&drainStartedCount, 1)
	}

	// Trigger from multiple concurrent sources (e.g. signal + timer expiry)
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		coord.Trigger("SIGNAL_INTERRUPT")
	}()
	go func() {
		defer wg.Done()
		coord.Trigger("MEASUREMENT_COMPLETE")
	}()
	go func() {
		defer wg.Done()
		coord.Trigger("SIGNAL_INTERRUPT")
	}()
	wg.Wait()

	// Verify cancel() was invoked
	select {
	case <-ctx.Done():
		// Expected
	default:
		t.Fatalf("expected ctx to be canceled")
	}

	// Wait for drain timeout
	time.Sleep(300 * time.Millisecond)

	// Verify drainCtx was canceled
	select {
	case <-drainCtx.Done():
		// Expected
	default:
		t.Fatalf("expected drainCtx to be canceled after timeout")
	}

	// Verify drain timer was started exactly once
	if atomic.LoadInt32(&drainStartedCount) != 1 {
		t.Fatalf("expected drain deadline timer to start exactly once, started %d times", drainStartedCount)
	}

	if !coord.TimerFired() {
		t.Fatalf("expected coord.TimerFired() to be true")
	}
}

func TestShutdownCoordinator_PendingIngestionDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	drainTimeout := 200 * time.Millisecond
	coord := NewShutdownCoordinator(cancel, drainCancel, drainTimeout)

	// Ingestion channel with 5 pending items
	ch := make(chan int, 5)
	for i := 1; i <= 5; i++ {
		ch <- i
	}
	close(ch)

	coord.Trigger("MEASUREMENT_COMPLETE")

	if ctx.Err() == nil {
		t.Fatalf("expected ctx to be canceled by Trigger")
	}

	var drained []int
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			select {
			case item, ok := <-ch:
				if !ok {
					return
				}
				drained = append(drained, item)
			case <-drainCtx.Done():
				return
			}
		}
	}()

	select {
	case <-done:
		if len(drained) != 5 {
			t.Fatalf("expected 5 items drained, got %d", len(drained))
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for pending ingestion drain")
	}
}

func TestReport_EventAccounting(t *testing.T) {
	tmpDir := t.TempDir()
	reportPath := filepath.Join(tmpDir, "report_accounting.json")

	cfg := Config{
		ReportPath: reportPath,
		Profile:    "test-accounting",
		Duration:   time.Second,
		Interval:   time.Second,
	}

	reporter := NewReporter(cfg, nil)

	ageVal := 0.45
	bpVal := uint64(3)
	reporter.AddSample(Sample{
		SampleIndex:                1,
		Timestamp:                  time.Now().UTC().Format(time.RFC3339),
		GovernorState:              "NORMAL",
		QueueOldestEventAgeSeconds: &ageVal,
		BackpressureEventsTotal:    &bpVal,
	})

	accounting := &EventAccountingSummary{
		IngestedTotal:           100,
		CommittedTotal:          90,
		ForwardedTotal:          85,
		FailedBeforeCommitTotal: 5,
		RecoveredDLQTotal:       3,
		SpilledDiskTotal:        1,
		DroppedTotal:            1,
		BackpressureEventsTotal: 3,
		ReconciliationValid:     true,
	}
	reporter.SetAccounting(accounting)

	rep, err := reporter.Finalize("MEASUREMENT_COMPLETE")
	if err != nil {
		t.Fatalf("finalize failed: %v", err)
	}

	if rep.Summary.EventAccounting == nil {
		t.Fatalf("expected EventAccounting in Summary, got nil")
	}
	if !rep.Summary.EventAccounting.ReconciliationValid {
		t.Fatalf("expected ReconciliationValid to be true")
	}
	if rep.Summary.EventAccounting.IngestedTotal != 100 {
		t.Fatalf("expected IngestedTotal 100, got %d", rep.Summary.EventAccounting.IngestedTotal)
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("failed to read report: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("invalid json: %v", err)
	}

	summary := parsed["summary"].(map[string]interface{})
	accMap := summary["event_accounting"].(map[string]interface{})
	if accMap["ingested_total"].(float64) != 100 {
		t.Fatalf("expected json ingested_total 100, got %v", accMap["ingested_total"])
	}
	if accMap["reconciliation_valid"].(bool) != true {
		t.Fatalf("expected json reconciliation_valid true")
	}

	samples := parsed["samples"].([]interface{})
	sample0 := samples[0].(map[string]interface{})
	if sample0["queue_oldest_event_age_seconds"].(float64) != 0.45 {
		t.Fatalf("expected queue_oldest_event_age_seconds 0.45, got %v", sample0["queue_oldest_event_age_seconds"])
	}
	if sample0["backpressure_events_total"].(float64) != 3 {
		t.Fatalf("expected backpressure_events_total 3, got %v", sample0["backpressure_events_total"])
	}
}

func TestInspectDurableStorage(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test_inspect.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open sqlite: %v", err)
	}
	defer db.Close()

	schema := `
	CREATE TABLE events (
		event_id TEXT PRIMARY KEY,
		device_id TEXT NOT NULL,
		seq_no INTEGER NOT NULL,
		severity TEXT NOT NULL,
		payload TEXT NOT NULL,
		state TEXT NOT NULL
	);
	CREATE TABLE dead_letter_queue (
		event_id TEXT PRIMARY KEY,
		device_id TEXT NOT NULL,
		seq_no INTEGER NOT NULL,
		payload TEXT NOT NULL,
		failure_type TEXT NOT NULL,
		failure_reason TEXT NOT NULL
	);
	`
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("failed to create schema: %v", err)
	}

	// Insert: 2 regular events (1 pending, 1 sent), 1 finding (pending), 1 DLQ event
	_, err = db.Exec(`
	INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES
		('ev-1', 'dev-1', 1, 'INFO', '{"category":"process","action":"EXEC"}', 'PENDING'),
		('ev-2', 'dev-1', 2, 'INFO', '{"category":"filesystem","action":"WRITE"}', 'SENT'),
		('ev-3', 'dev-1', 3, 'CRITICAL', '{"category":"detection/finding","rule_id":"R1"}', 'PENDING');
	INSERT INTO dead_letter_queue (event_id, device_id, seq_no, payload, failure_type, failure_reason) VALUES
		('ev-dlq-1', 'dev-1', 4, '{"category":"network"}', 'http_400', 'bad request');
	`)
	if err != nil {
		t.Fatalf("failed to insert test data: %v", err)
	}

	initialBacklog := uint64(5)
	snap := InspectDurableStorage(db, &initialBacklog)

	if snap.InitialBacklogPendingEvents == nil || *snap.InitialBacklogPendingEvents != 5 {
		t.Fatalf("expected InitialBacklogPendingEvents 5, got %v", snap.InitialBacklogPendingEvents)
	}
	if snap.DurablePendingEvents == nil || *snap.DurablePendingEvents != 2 { // ev-1 and ev-3
		t.Fatalf("expected DurablePendingEvents 2, got %v", snap.DurablePendingEvents)
	}
	if snap.DurableTotalEvents == nil || *snap.DurableTotalEvents != 3 {
		t.Fatalf("expected DurableTotalEvents 3, got %v", snap.DurableTotalEvents)
	}
	if snap.DurableDLQEvents == nil || *snap.DurableDLQEvents != 1 {
		t.Fatalf("expected DurableDLQEvents 1, got %v", snap.DurableDLQEvents)
	}
	if snap.DerivedFindingsEvents == nil || *snap.DerivedFindingsEvents != 1 {
		t.Fatalf("expected DerivedFindingsEvents 1, got %v", snap.DerivedFindingsEvents)
	}
	if snap.SourceTelemetryEvents == nil || *snap.SourceTelemetryEvents != 2 {
		t.Fatalf("expected SourceTelemetryEvents 2, got %v", snap.SourceTelemetryEvents)
	}
	if snap.PrunedEventsTotal != nil {
		t.Fatalf("expected PrunedEventsTotal to be nil (unsupported), got %v", snap.PrunedEventsTotal)
	}
	if snap.SequenceLedgerRows != nil || snap.SequenceWatermarkBlocked != nil {
		t.Fatalf("expected nil sequence ledger snapshot fields when tables absent, got %+v", snap)
	}
}

func TestInspectDurableStorage_SequenceLedgerBlockage(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_seq_inspect.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE events (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL);
		CREATE TABLE dead_letter_queue (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, payload TEXT NOT NULL, failure_type TEXT NOT NULL, failure_reason TEXT NOT NULL);
		CREATE TABLE detection_status_watermarks (device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, contiguous_prefix_seq INTEGER NOT NULL, scanned_total INTEGER NOT NULL, pruned_unscanned_total INTEGER NOT NULL, non_scannable_total INTEGER NOT NULL, PRIMARY KEY (device_id, stream_generation_id));
		CREATE TABLE detection_sequence_states (device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_no INTEGER NOT NULL, tenant_id TEXT NOT NULL, source_event_id TEXT NOT NULL, disposition TEXT NOT NULL, scan_status TEXT NOT NULL, PRIMARY KEY (device_id, stream_generation_id, seq_no));
		CREATE TABLE detection_sequence_gaps (device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL, seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, disposition TEXT NOT NULL, PRIMARY KEY (device_id, stream_generation_id, seq_start));
		INSERT INTO detection_status_watermarks VALUES ('dev-1', 'gen-1', 1, 1, 0, 0);
		INSERT INTO detection_sequence_states VALUES
			('dev-1', 'gen-1', 2, 't1', 'e2', 'PENDING_SCAN', ''),
			('dev-1', 'gen-1', 3, 't1', 'e3', 'SCANNED', 'COMPLETE_NO_FINDINGS'),
			('dev-1', 'gen-1', 4, 't1', 'e4', 'NON_SCANNABLE', '');
		INSERT INTO detection_sequence_gaps VALUES ('dev-legacy', 'gen-legacy', 5, 104, 'LEGACY_UNRESOLVED');
	`)
	if err != nil {
		t.Fatal(err)
	}

	snap := InspectDurableStorage(db, nil)
	if snap.SequenceLedgerRows == nil || *snap.SequenceLedgerRows != 3 ||
		snap.SequencePendingScanRows == nil || *snap.SequencePendingScanRows != 1 ||
		snap.SequenceOutOfPrefixBlocked == nil || *snap.SequenceOutOfPrefixBlocked != 2 ||
		snap.SequenceLegacyGapSequences == nil || *snap.SequenceLegacyGapSequences != 100 ||
		snap.SequenceWatermarkBlocked == nil || !*snap.SequenceWatermarkBlocked {
		t.Fatalf("unexpected sequence ledger inspection snapshot: %+v", snap)
	}
}

type orderRecordingStopper struct {
	label  string
	mu     *sync.Mutex
	events *[]string
}

func (s *orderRecordingStopper) Stop() error {
	s.mu.Lock()
	*s.events = append(*s.events, s.label)
	s.mu.Unlock()
	return nil
}

type orderRecordingStorage struct {
	mu         *sync.Mutex
	events     *[]string
	closed     atomic.Bool
	closeCalls atomic.Int32
	inspectFn  func(ctx context.Context) (*storage.RetentionReadinessReport, error)
}

func (s *orderRecordingStorage) Init(context.Context) error                          { return nil }
func (s *orderRecordingStorage) Store(context.Context, *events.CanonicalEvent) error { return nil }
func (s *orderRecordingStorage) GetPendingEvents(context.Context, int) ([]*events.CanonicalEvent, error) {
	return nil, nil
}
func (s *orderRecordingStorage) RemoveEvent(context.Context, string) error            { return nil }
func (s *orderRecordingStorage) MarkFailed(context.Context, string, int, error) error { return nil }
func (s *orderRecordingStorage) MoveToDLQ(context.Context, *events.CanonicalEvent, string, string) error {
	return nil
}
func (s *orderRecordingStorage) GetDeviceID() string { return "mock-device-secret-id" }
func (s *orderRecordingStorage) Close() error {
	s.closed.Store(true)
	s.closeCalls.Add(1)
	s.mu.Lock()
	*s.events = append(*s.events, "storage.close")
	s.mu.Unlock()
	return nil
}
func (s *orderRecordingStorage) InspectRetentionReadiness(ctx context.Context) (*storage.RetentionReadinessReport, error) {
	if s.closed.Load() {
		return nil, errors.New("storage already closed before InspectRetentionReadiness")
	}
	s.mu.Lock()
	*s.events = append(*s.events, "inspect_retention_readiness")
	s.mu.Unlock()
	if s.inspectFn != nil {
		return s.inspectFn(ctx)
	}
	return &storage.RetentionReadinessReport{}, nil
}

func TestSummarizeRetentionReadiness_ScalarOnlyAndNoIdentifiersOrArrays(t *testing.T) {
	if SummarizeRetentionReadiness(nil) != nil {
		t.Fatal("expected nil report to summarize to nil")
	}

	rt := reflect.TypeOf(RetentionReadinessSummary{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		switch f.Type.Kind() {
		case reflect.Bool, reflect.Int, reflect.Int64, reflect.String:
		default:
			t.Fatalf("RetentionReadinessSummary field %s has forbidden non-scalar kind %s", f.Name, f.Type.Kind())
		}
	}

	raw := &storage.RetentionReadinessReport{
		TenantScope:           "secret-tenant-xyz",
		DeviceID:              "secret-device-abc",
		StreamGenerationID:    "11111111-2222-3333-4444-555555555555",
		PolicyConfigured:      false,
		LiveCompactionActive:  false,
		PendingGatedDecisions: []string{"gate-a", "gate-b"},
		SchemaReconciliation: storage.RetentionSchemaReconciliation{
			CompactionSchemaPresent:   false,
			RequiresAdditiveOrRebuild: true,
			ReconciliationNotes:       []string{"internal note"},
		},
		ScanStatuses: storage.ScanStatusReadinessReport{
			TotalRows:                15,
			TotalEstimatedBytes:      4096,
			AckedRows:                10,
			UnackedRows:              5,
			UnattributedStreamRows:   1,
			EligibleUnderPolicyRows:  0,
			EligibleUnderPolicyBytes: 0,
			ByClass: storage.ScanStatusClassBreakdown{
				ProtectedTotal: storage.StatusClassReadiness{Rows: 4, EstimatedBytes: 1200},
			},
			Pressure: storage.ProtectedCapacityPressure{
				StoragePressureState:   "OK",
				ProtectedCapConfigured: false,
				Saturated:              false,
			},
			TenantBreakdown: []storage.TenantScanStatusReadiness{{TenantID: "secret-tenant-xyz", TotalRows: 15}},
		},
		SequenceLedger: storage.SequenceLedgerReadinessReport{
			SequenceLedgerMigrated: true,
			RowsAboveWatermark:     3,
			PendingScanRows:        2,
			LegacyUnresolvedRows:   1,
			TerminalRows:           0,
			UnresolvedGapCount:     1,
			UnresolvedGapSequences: 8,
			Blocked:                true,
			BlockReason:            "LEGACY_GAP_RAW_DETAIL",
			BlockedStreamsCount:    1,
			GapSpans: []storage.SequenceGapSpan{
				{DeviceID: "secret-device-abc", StreamGenerationID: "gen", SeqStart: 1, SeqEnd: 8, GapReason: "raw-gap"},
			},
		},
		FindingEvidence: storage.FindingEvidenceReadinessReport{
			ActiveRefs:                    7,
			ActiveEstimatedBytes:          1400,
			TerminalRefs:                  2,
			TerminalEstimatedBytes:        400,
			TerminalRefCap:                256,
			EvidenceRefsSaturated:         false,
			TerminalPoolAtOrAboveCap:      false,
			FindingsWithPrunedSourceCount: 1,
			PrunedSourceFindings: []storage.PrunedSourceFindingRef{
				{FindingEventID: "secret-finding-id", SourceEventID: "secret-source-ev-id", TenantID: "secret-tenant-xyz"},
			},
		},
	}

	sum := SummarizeRetentionReadiness(raw)
	if sum == nil {
		t.Fatal("expected non-nil summary")
	}
	if sum.PendingGatedDecisionsCount != 2 || sum.ScanStatusTotalRows != 15 || sum.ProtectedStatusRows != 4 ||
		sum.SequenceUnresolvedGapSeqs != 8 || !sum.SequenceWatermarkBlocked || sum.EvidenceActiveRefs != 7 {
		t.Fatalf("unexpected summarized fields: %+v", sum)
	}

	b, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	js := string(b)
	for _, forbidden := range []string{
		"secret-tenant-xyz", "secret-device-abc", "11111111-2222-3333-4444-555555555555",
		"secret-finding-id", "secret-source-ev-id", "LEGACY_GAP_RAW_DETAIL", "internal note", "[",
	} {
		if strings.Contains(js, forbidden) {
			t.Fatalf("serialized RetentionReadinessSummary leaked raw/unbounded data %q: %s", forbidden, js)
		}
	}

	// Legitimate zero-valued report serializes distinctly as non-nil object.
	zeroSum := SummarizeRetentionReadiness(&storage.RetentionReadinessReport{})
	if zeroSum == nil || zeroSum.ScanStatusTotalRows != 0 {
		t.Fatalf("expected non-nil zero summary, got %+v", zeroSum)
	}
}

func TestExecuteShutdown_RetentionReadinessLifecycleZeroSuccessAndByteLimit(t *testing.T) {
	tmpDir := t.TempDir()
	reportPath := filepath.Join(tmpDir, "lifecycle_readiness_report.json")

	var mu sync.Mutex
	var eventsOrder []string
	mockDB := &orderRecordingStorage{
		mu:     &mu,
		events: &eventsOrder,
		inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("expected bounded deadline on shutdown readiness inspection context")
			}
			return &storage.RetentionReadinessReport{
				SchemaReconciliation: storage.RetentionSchemaReconciliation{RequiresAdditiveOrRebuild: true},
			}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	_, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()
	coord := NewShutdownCoordinator(cancel, drainCancel, 2*time.Second)
	coord.Trigger("MEASUREMENT_COMPLETE")

	repCfg := Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}
	reporter := NewReporter(repCfg, nil)

	err := ExecuteShutdown(ShutdownParams{
		Context:       ctx,
		ShutdownCoord: coord,
		Collectors:    []interfaces.Stopper{&orderRecordingStopper{label: "collector.stop", mu: &mu, events: &eventsOrder}},
		Forwarder:     &orderRecordingStopper{label: "forwarder.stop", mu: &mu, events: &eventsOrder},
		MeasureJoin: func() error {
			mu.Lock()
			eventsOrder = append(eventsOrder, "measure.join")
			mu.Unlock()
			return nil
		},
		PreStorageCloseFlush: func(context.Context) error {
			mu.Lock()
			eventsOrder = append(eventsOrder, "pre_storage_flush")
			mu.Unlock()
			return nil
		},
		Storage:  mockDB,
		Reporter: reporter,
	})
	if err != nil {
		t.Fatalf("expected clean shutdown, got %v", err)
	}

	wantOrder := []string{"collector.stop", "forwarder.stop", "measure.join", "pre_storage_flush", "inspect_retention_readiness", "storage.close"}
	if !reflect.DeepEqual(eventsOrder, wantOrder) {
		t.Fatalf("shutdown lifecycle ordering mismatch:\ngot:  %v\nwant: %v", eventsOrder, wantOrder)
	}
	if mockDB.closeCalls.Load() != 1 {
		t.Fatalf("expected single Storage.Close call, got %d", mockDB.closeCalls.Load())
	}

	rawBytes, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read written report: %v", err)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal(rawBytes, &parsed); err != nil {
		t.Fatal(err)
	}
	summary := parsed["summary"].(map[string]interface{})
	if summary["reporting_errors"].(float64) != 0 {
		t.Fatalf("expected 0 reporting_errors, got %v", summary["reporting_errors"])
	}
	storageObj := summary["event_accounting"].(map[string]interface{})["storage"].(map[string]interface{})
	readinessObj, ok := storageObj["retention_readiness"].(map[string]interface{})
	if !ok || readinessObj == nil {
		t.Fatalf("expected retention_readiness object for legitimate zero metrics, got %#v", storageObj["retention_readiness"])
	}
	if readinessObj["scan_status_total_rows"].(float64) != 0 || readinessObj["requires_additive_or_rebuild"] != true {
		t.Fatalf("unexpected zero readiness payload: %+v", readinessObj)
	}
	if _, hasPruned := storageObj["pruned_events_total"]; !hasPruned || storageObj["pruned_events_total"] != nil {
		t.Fatalf("expected preserved pruned_events_total: null, got %#v", storageObj["pruned_events_total"])
	}

	// Verify DefaultMaxOutputBytes remains unchanged and tight OutputByteLimit still rejects without bypassing limit,
	// and exclusive-create (O_EXCL) refuses overwriting the existing report file.
	if repParsed := parsed["manifest"].(map[string]interface{})["output_byte_limit"].(float64); repParsed != float64(DefaultMaxOutputBytes) {
		t.Fatalf("expected unchanged DefaultMaxOutputBytes (%d), got %v", DefaultMaxOutputBytes, repParsed)
	}
	if _, overwriteErr := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil).Finalize("MEASUREMENT_COMPLETE"); overwriteErr == nil || !strings.Contains(overwriteErr.Error(), "exclusively") {
		t.Fatalf("expected O_EXCL exclusive-create refusal on existing report path, got %v", overwriteErr)
	}
	tightPath := filepath.Join(tmpDir, "tight_limit_report.json")
	tightReporter := NewReporter(Config{ReportPath: tightPath, Duration: time.Second, Interval: time.Second, MaxOutputBytes: 400}, nil)
	mockDB2 := &orderRecordingStorage{mu: &sync.Mutex{}, events: &[]string{}}
	ctx2, cancel2 := context.WithCancel(context.Background())
	_, dc2 := context.WithCancel(context.Background())
	defer dc2()
	coord2 := NewShutdownCoordinator(cancel2, dc2, time.Second)
	coord2.Trigger("MEASUREMENT_COMPLETE")
	if tightErr := ExecuteShutdown(ShutdownParams{
		Context:       ctx2,
		ShutdownCoord: coord2,
		Storage:       mockDB2,
		Reporter:      tightReporter,
	}); tightErr == nil || !strings.Contains(tightErr.Error(), "exceeds output limit") {
		t.Fatalf("expected output byte limit enforcement error without widening ceiling, got %v", tightErr)
	}
	if _, statErr := os.Stat(tightPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected no report written when exceeding tight output byte cap, statErr=%v", statErr)
	}
}

func TestExecuteShutdown_RetentionReadinessFailureTimeoutAndExpiredContext(t *testing.T) {
	cases := []struct {
		name        string
		timeout     time.Duration
		expiredCtx  bool
		inspectFn   func(ctx context.Context) (*storage.RetentionReadinessReport, error)
		forbidden   string
		maxDuration time.Duration
	}{
		{
			name: "sql_error_omits_summary_and_closes_storage",
			inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				return nil, errors.New("SQLITE_BUSY: SELECT * FROM detection_scan_status failed on C:\\secret\\agent.db")
			},
			forbidden:   "SQLITE_BUSY",
			maxDuration: 2 * time.Second,
		},
		{
			name:    "timeout_does_not_hang_shutdown",
			timeout: 40 * time.Millisecond,
			inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			forbidden:   "deadline",
			maxDuration: 500 * time.Millisecond,
		},
		{
			name:       "expired_context_does_not_fabricate_zeros",
			expiredCtx: true,
			inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				t.Error("expected expired RetentionReadinessContext to abort before invoking inspector")
				return &storage.RetentionReadinessReport{}, nil
			},
			maxDuration: 2 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			reportPath := filepath.Join(tmpDir, "failure_report.json")
			var mu sync.Mutex
			var eventsOrder []string
			mockDB := &orderRecordingStorage{mu: &mu, events: &eventsOrder, inspectFn: tc.inspectFn}

			ctx, cancel := context.WithCancel(context.Background())
			_, drainCancel := context.WithCancel(context.Background())
			defer drainCancel()
			coord := NewShutdownCoordinator(cancel, drainCancel, 2*time.Second)
			coord.Trigger("SIGNAL_INTERRUPT")

			var readinessCtx context.Context
			if tc.expiredCtx {
				var cCancel context.CancelFunc
				readinessCtx, cCancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cCancel()
			}

			reporter := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)
			start := time.Now()
			err := ExecuteShutdown(ShutdownParams{
				Context:                   ctx,
				ShutdownCoord:             coord,
				Storage:                   mockDB,
				RetentionReadinessContext: readinessCtx,
				RetentionReadinessTimeout: tc.timeout,
				Reporter:                  reporter,
			})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("inspection failure must not abort shutdown/close/report write, got %v", err)
			}
			if elapsed > tc.maxDuration {
				t.Fatalf("shutdown exceeded max duration %v (took %v)", tc.maxDuration, elapsed)
			}
			if mockDB.closeCalls.Load() != 1 || !mockDB.closed.Load() {
				t.Fatalf("expected Storage.Close() to execute normally on inspection failure")
			}

			data, rErr := os.ReadFile(reportPath)
			if rErr != nil {
				t.Fatalf("expected finalized report file despite inspection error: %v", rErr)
			}
			if tc.forbidden != "" && strings.Contains(string(data), tc.forbidden) {
				t.Fatalf("report leaked raw internal error text %q", tc.forbidden)
			}

			var rep Report
			if err := json.Unmarshal(data, &rep); err != nil {
				t.Fatal(err)
			}
			if rep.Summary.ReportingErrors != 1 {
				t.Fatalf("expected ReportingErrors=1 on unavailable readiness, got %d", rep.Summary.ReportingErrors)
			}
			if rep.Summary.EventAccounting == nil || rep.Summary.EventAccounting.Storage.RetentionReadiness != nil {
				t.Fatalf("expected RetentionReadiness to be nil (never fabricated zeros), got %+v", rep.Summary.EventAccounting)
			}
			var rawMap map[string]interface{}
			_ = json.Unmarshal(data, &rawMap)
			stMap := rawMap["summary"].(map[string]interface{})["event_accounting"].(map[string]interface{})["storage"].(map[string]interface{})
			if _, exists := stMap["retention_readiness"]; exists {
				t.Fatalf("unavailable retention_readiness must be omitted from JSON, got %#v", stMap["retention_readiness"])
			}
		})
	}
}

type nonInspectorStorage struct {
	closed     atomic.Bool
	closeCalls atomic.Int32
}

func (s *nonInspectorStorage) Init(context.Context) error                          { return nil }
func (s *nonInspectorStorage) Store(context.Context, *events.CanonicalEvent) error { return nil }
func (s *nonInspectorStorage) GetPendingEvents(context.Context, int) ([]*events.CanonicalEvent, error) {
	return nil, nil
}
func (s *nonInspectorStorage) RemoveEvent(context.Context, string) error            { return nil }
func (s *nonInspectorStorage) MarkFailed(context.Context, string, int, error) error { return nil }
func (s *nonInspectorStorage) MoveToDLQ(context.Context, *events.CanonicalEvent, string, string) error {
	return nil
}
func (s *nonInspectorStorage) GetDeviceID() string { return "non-inspector-dev" }
func (s *nonInspectorStorage) Close() error {
	s.closed.Store(true)
	s.closeCalls.Add(1)
	return nil
}

type funcReadinessInspector struct {
	fn func(ctx context.Context) (*storage.RetentionReadinessReport, error)
}

func (f *funcReadinessInspector) InspectRetentionReadiness(ctx context.Context) (*storage.RetentionReadinessReport, error) {
	return f.fn(ctx)
}

func TestSummarizeRetentionReadiness_StoragePressureSanitization(t *testing.T) {
	allowed := []string{"", "OK", "PRUNING", "EMERGENCY", "NORMAL"}
	for _, state := range allowed {
		if got := sanitizeStoragePressureState(state); got != state {
			t.Fatalf("expected allowed pressure state %q to be preserved, got %q", state, got)
		}
	}

	unsafe := []string{"DEGRADED", "SELECT * FROM sqlite_master", "bad\nstate", strings.Repeat("X", 256)}
	for _, state := range unsafe {
		if got := sanitizeStoragePressureState(state); got != "UNKNOWN" {
			t.Fatalf("expected unsafe pressure state %q to map to UNKNOWN, got %q", state, got)
		}
	}

	sum := SummarizeRetentionReadiness(&storage.RetentionReadinessReport{
		ScanStatuses: storage.ScanStatusReadinessReport{
			Pressure: storage.ProtectedCapacityPressure{
				StoragePressureState: "ARBITRARY_SECRET_STATE",
			},
		},
	})
	if sum == nil || sum.StoragePressureState != "UNKNOWN" {
		t.Fatalf("expected sanitized pressure state UNKNOWN, got %+v", sum)
	}
}

func TestExecuteShutdown_RetentionReadinessNilReportPrecedenceNonInspectorAndTypedNil(t *testing.T) {
	// 1. Inspector returning (nil, nil) omits readiness, increments ReportingErrors once, closes storage, writes report.
	t.Run("nil_report_nil_error", func(t *testing.T) {
		tmpDir := t.TempDir()
		reportPath := filepath.Join(tmpDir, "nil_report.json")
		mockDB := &orderRecordingStorage{
			mu:     &sync.Mutex{},
			events: &[]string{},
			inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				return nil, nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		_, dc := context.WithCancel(context.Background())
		defer dc()
		coord := NewShutdownCoordinator(cancel, dc, time.Second)
		coord.Trigger("MEASUREMENT_COMPLETE")
		rep := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

		if err := ExecuteShutdown(ShutdownParams{
			Context:       ctx,
			ShutdownCoord: coord,
			Storage:       mockDB,
			Reporter:      rep,
		}); err != nil {
			t.Fatalf("expected clean shutdown despite (nil, nil) readiness report, got %v", err)
		}
		if !mockDB.closed.Load() {
			t.Fatal("expected Storage.Close() to execute")
		}
		data, rErr := os.ReadFile(reportPath)
		if rErr != nil {
			t.Fatalf("expected report file written: %v", rErr)
		}
		var parsed Report
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if parsed.Summary.ReportingErrors != 1 || parsed.Summary.ShutdownOutcome != "MEASUREMENT_COMPLETE" {
			t.Fatalf("expected ReportingErrors=1 and preserved ShutdownOutcome, got %+v", parsed.Summary)
		}
		if parsed.Summary.EventAccounting.Storage.RetentionReadiness != nil {
			t.Fatalf("expected omitted nil RetentionReadiness, got %+v", parsed.Summary.EventAccounting.Storage.RetentionReadiness)
		}
	})

	// 2. Explicit RetentionReadinessInspector takes precedence over Storage implementing RetentionReadinessInspector.
	t.Run("explicit_inspector_precedence", func(t *testing.T) {
		tmpDir := t.TempDir()
		reportPath := filepath.Join(tmpDir, "precedence_report.json")
		var storageInspectCalls, explicitCalls atomic.Int32
		mockDB := &orderRecordingStorage{
			mu:     &sync.Mutex{},
			events: &[]string{},
			inspectFn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				storageInspectCalls.Add(1)
				return &storage.RetentionReadinessReport{}, nil
			},
		}
		explicit := &funcReadinessInspector{
			fn: func(ctx context.Context) (*storage.RetentionReadinessReport, error) {
				explicitCalls.Add(1)
				return &storage.RetentionReadinessReport{
					ScanStatuses: storage.ScanStatusReadinessReport{TotalRows: 99},
				}, nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		_, dc := context.WithCancel(context.Background())
		defer dc()
		coord := NewShutdownCoordinator(cancel, dc, time.Second)
		coord.Trigger("MEASUREMENT_COMPLETE")
		rep := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

		if err := ExecuteShutdown(ShutdownParams{
			Context:                     ctx,
			ShutdownCoord:               coord,
			Storage:                     mockDB,
			RetentionReadinessInspector: explicit,
			Reporter:                    rep,
		}); err != nil {
			t.Fatalf("expected clean shutdown, got %v", err)
		}
		if explicitCalls.Load() != 1 || storageInspectCalls.Load() != 0 {
			t.Fatalf("expected explicit inspector precedence (explicit=%d, storage=%d)",
				explicitCalls.Load(), storageInspectCalls.Load())
		}
		data, err := os.ReadFile(reportPath)
		if err != nil {
			t.Fatal(err)
		}
		var parsed Report
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if parsed.Summary.ReportingErrors != 0 || parsed.Summary.EventAccounting.Storage.RetentionReadiness == nil ||
			parsed.Summary.EventAccounting.Storage.RetentionReadiness.ScanStatusTotalRows != 99 {
			t.Fatalf("expected explicit readiness summary rows=99, got %+v", parsed.Summary)
		}
	})

	// 3. Non-inspector non-nil Storage marks readiness unavailable and increments ReportingErrors once.
	t.Run("non_inspector_storage", func(t *testing.T) {
		tmpDir := t.TempDir()
		reportPath := filepath.Join(tmpDir, "non_inspector_report.json")
		nonInsp := &nonInspectorStorage{}
		ctx, cancel := context.WithCancel(context.Background())
		_, dc := context.WithCancel(context.Background())
		defer dc()
		coord := NewShutdownCoordinator(cancel, dc, time.Second)
		coord.Trigger("MEASUREMENT_COMPLETE")
		rep := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

		if err := ExecuteShutdown(ShutdownParams{
			Context:       ctx,
			ShutdownCoord: coord,
			Storage:       nonInsp,
			Reporter:      rep,
		}); err != nil {
			t.Fatalf("expected clean shutdown with non-inspector storage, got %v", err)
		}
		if nonInsp.closeCalls.Load() != 1 || !nonInsp.closed.Load() {
			t.Fatal("expected non-inspector Storage.Close() to execute")
		}
		data, err := os.ReadFile(reportPath)
		if err != nil {
			t.Fatal(err)
		}
		var parsed Report
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if parsed.Summary.ReportingErrors != 1 || parsed.Summary.EventAccounting.Storage.RetentionReadiness != nil {
			t.Fatalf("expected ReportingErrors=1 and nil RetentionReadiness for non-inspector storage, got %+v", parsed.Summary)
		}
	})

	// 4. Nil Storage & nil Inspector means no storage was expected: ReportingErrors stays 0.
	t.Run("nil_storage_no_error", func(t *testing.T) {
		tmpDir := t.TempDir()
		reportPath := filepath.Join(tmpDir, "nil_storage_report.json")
		ctx, cancel := context.WithCancel(context.Background())
		_, dc := context.WithCancel(context.Background())
		defer dc()
		coord := NewShutdownCoordinator(cancel, dc, time.Second)
		coord.Trigger("MEASUREMENT_COMPLETE")
		rep := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

		if err := ExecuteShutdown(ShutdownParams{
			Context:       ctx,
			ShutdownCoord: coord,
			Reporter:      rep,
		}); err != nil {
			t.Fatalf("expected clean shutdown with nil storage, got %v", err)
		}
		data, err := os.ReadFile(reportPath)
		if err != nil {
			t.Fatal(err)
		}
		var parsed Report
		if err := json.Unmarshal(data, &parsed); err != nil {
			t.Fatal(err)
		}
		if parsed.Summary.ReportingErrors != 0 || parsed.Summary.EventAccounting.Storage.RetentionReadiness != nil {
			t.Fatalf("expected ReportingErrors=0 and nil RetentionReadiness when no storage expected, got %+v", parsed.Summary)
		}
	})

	// 5. Typed-nil Storage and typed-nil RetentionReadinessInspector do not panic and report unavailable once.
	t.Run("typed_nil_interfaces_no_panic", func(t *testing.T) {
		tmpDir := t.TempDir()
		reportPath1 := filepath.Join(tmpDir, "typed_nil_storage.json")
		var typedNilSQLite *storage.SQLiteStorage
		ctx, cancel := context.WithCancel(context.Background())
		_, dc := context.WithCancel(context.Background())
		defer dc()
		coord := NewShutdownCoordinator(cancel, dc, time.Second)
		coord.Trigger("MEASUREMENT_COMPLETE")
		rep1 := NewReporter(Config{ReportPath: reportPath1, Duration: time.Second, Interval: time.Second}, nil)

		if err := ExecuteShutdown(ShutdownParams{
			Context:       ctx,
			ShutdownCoord: coord,
			Storage:       typedNilSQLite,
			Reporter:      rep1,
		}); err != nil {
			t.Fatalf("expected no panic/error on typed-nil Storage, got %v", err)
		}
		data1, err := os.ReadFile(reportPath1)
		if err != nil {
			t.Fatal(err)
		}
		var parsed1 Report
		_ = json.Unmarshal(data1, &parsed1)
		if parsed1.Summary.ReportingErrors != 1 || parsed1.Summary.EventAccounting.Storage.RetentionReadiness != nil {
			t.Fatalf("expected ReportingErrors=1 and nil readiness for typed-nil Storage, got %+v", parsed1.Summary)
		}

		reportPath2 := filepath.Join(tmpDir, "typed_nil_inspector.json")
		var typedNilInsp *orderRecordingStorage
		rep2 := NewReporter(Config{ReportPath: reportPath2, Duration: time.Second, Interval: time.Second}, nil)
		if err := ExecuteShutdown(ShutdownParams{
			Context:                     ctx,
			ShutdownCoord:               coord,
			RetentionReadinessInspector: typedNilInsp,
			Reporter:                    rep2,
		}); err != nil {
			t.Fatalf("expected no panic/error on typed-nil Inspector, got %v", err)
		}
		data2, err := os.ReadFile(reportPath2)
		if err != nil {
			t.Fatal(err)
		}
		var parsed2 Report
		_ = json.Unmarshal(data2, &parsed2)
		if parsed2.Summary.ReportingErrors != 1 || parsed2.Summary.EventAccounting.Storage.RetentionReadiness != nil {
			t.Fatalf("expected ReportingErrors=1 and nil readiness for typed-nil Inspector, got %+v", parsed2.Summary)
		}
	})
}

func TestExecuteShutdown_StopsSupervisorBeforeStorageFlushAndClose(t *testing.T) {
	tmpDir := t.TempDir()
	reportPath := filepath.Join(tmpDir, "supervisor_shutdown_order.json")

	var mu sync.Mutex
	var order []string
	mockDB := &orderRecordingStorage{
		mu:     &mu,
		events: &order,
	}

	ctx, cancel := context.WithCancel(context.Background())
	_, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()
	coord := NewShutdownCoordinator(cancel, drainCancel, time.Second)
	coord.Trigger("SIGINT")

	rep := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

	if err := ExecuteShutdown(ShutdownParams{
		Context:       ctx,
		ShutdownCoord: coord,
		Collectors:    []interfaces.Stopper{&orderRecordingStopper{label: "collector.stop", mu: &mu, events: &order}},
		Forwarder:     &orderRecordingStopper{label: "forwarder.stop", mu: &mu, events: &order},
		MeasureJoin: func() error {
			mu.Lock()
			order = append(order, "measure.join")
			mu.Unlock()
			return nil
		},
		SupervisorStop: func() error {
			mu.Lock()
			order = append(order, "supervisor.stop")
			mu.Unlock()
			return nil
		},
		PreStorageCloseFlush: func(context.Context) error {
			mu.Lock()
			order = append(order, "pre_storage_flush")
			mu.Unlock()
			return nil
		},
		Storage:  mockDB,
		Reporter: rep,
	}); err != nil {
		t.Fatalf("expected clean shutdown, got %v", err)
	}

	wantOrder := []string{"collector.stop", "forwarder.stop", "measure.join", "supervisor.stop", "pre_storage_flush", "inspect_retention_readiness", "storage.close"}
	if !reflect.DeepEqual(order, wantOrder) {
		t.Fatalf("shutdown ordering violated:\ngot:  %v\nwant: %v", order, wantOrder)
	}
}
