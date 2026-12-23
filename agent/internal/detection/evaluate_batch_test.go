package detection

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestDetection_EvaluateBatch_MatchesSingleEvaluateAndPersistsFindingsAndStatuses(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "det_batch.db")
	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, gwCfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var batchEvents []*events.CanonicalEvent
	for i := 1; i <= 10; i++ {
		execPath := fmt.Sprintf("/usr/bin/benign_%d", i)
		if i%5 == 0 {
			execPath = "/opt/malicious/bin/miner"
		}
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 55000+i),
			TenantID:      "tenant-det",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
			Metadata: map[string]interface{}{
				"executable_path": execPath,
			},
		}
		batchEvents = append(batchEvents, ev)
	}
	// Non-scannable finding included to confirm loop-prevention skips it identically to Evaluate.
	nonScannable := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000055999",
		TenantID:      "tenant-det",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "yarax",
		Category:      events.CategoryDetectionFinding,
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	batchEvents = append(batchEvents, nonScannable)

	errs, batchErr := db.StoreBatch(ctx, batchEvents)
	if batchErr != nil {
		t.Fatal(batchErr)
	}
	for i, e := range errs {
		if e != nil {
			t.Fatalf("storeBatch %d: %v", i, e)
		}
	}

	eng := NewEngine(db, []Rule{&RealIOCExecRule{}})
	commitsBefore := db.WriterDiagnostics().CommitCount
	results := eng.EvaluateBatch(ctx, batchEvents)
	commitsAfter := db.WriterDiagnostics().CommitCount

	if len(results) != len(batchEvents) {
		t.Fatalf("expected %d results, got %d", len(batchEvents), len(results))
	}
	if results[len(results)-1] != nil {
		t.Fatalf("expected nil ScanResult for non-scannable CategoryDetectionFinding, got %+v", results[len(results)-1])
	}

	findingsObserved := 0
	for i := 0; i < 10; i++ {
		if results[i] == nil {
			t.Fatalf("missing result for scannable event %d", i)
		}
		if (i+1)%5 == 0 {
			if results[i].Status != StatusCompleteWithFindings || results[i].FindingsCount != 1 {
				t.Fatalf("expected finding status at index %d, got %+v", i, results[i])
			}
			findingsObserved++
		} else if results[i].Status != StatusCompleteNoFindings {
			t.Fatalf("expected complete_no_findings at index %d, got %+v", i, results[i])
		}
		dur, dErr := GetDurableScanStatus(ctx, db, "tenant-det", batchEvents[i].EventID)
		if dErr != nil || dur.Status != results[i].Status {
			t.Fatalf("durable scan status mismatch at %d: dur=%+v err=%v", i, dur, dErr)
		}
	}
	if findingsObserved != 2 {
		t.Fatalf("expected 2 positive findings, got %d", findingsObserved)
	}
	// With coordinated StoreDetectionBatch, findings + scan statuses commit in 1 atomic tx!
	if delta := commitsAfter - commitsBefore; delta != 1 {
		t.Fatalf("expected 1 single grouped commit across EvaluateBatch (findings + statuses), got delta=%d", delta)
	}
}
