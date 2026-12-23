package resourcereport

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestExecuteShutdown_GroupWriterFlushDiagnosticsAndQueueWaitMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "shutdown_gw.db")
	sidecarPath := filepath.Join(tmpDir, "sidecar.json")
	reportPath := filepath.Join(tmpDir, "gw_report.json")

	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, gwCfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}

	eq := eventqueue.New(64)
	bridge := storage.NewExternalLossBridge(db, sidecarPath)
	bridge.Start(ctx)

	eng := ingestion.NewEngine(db, ingestion.Config{TenantID: "tenant-rep", SiteID: "site-rep"})
	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		eng.Run(ctx, drainCtx, eq.Out())
	}()

	for i := 1; i <= 15; i++ {
		if err := eq.Enqueue(ctx, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 90000+i),
			TenantID:      "tenant-rep",
			SiteID:        "site-rep",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Wait briefly until events drain through EventQueue + ingestion.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if eng.Accounting().CommittedTotal >= 15 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	coord := NewShutdownCoordinator(cancel, drainCancel, 3*time.Second)
	coord.Trigger("MEASUREMENT_COMPLETE")
	reporter := NewReporter(Config{ReportPath: reportPath, Duration: time.Second, Interval: time.Second}, nil)

	err := ExecuteShutdown(ShutdownParams{
		Context:       ctx,
		ShutdownCoord: coord,
		EventQueue:    eq,
		IngestWait:    &ingestWg,
		PreStorageCloseFlush: func(flushCtx context.Context) error {
			return db.PreStorageCloseFlush(flushCtx, bridge)
		},
		Storage: db,
		RawDB:   db.GetDB(),
		IngestionAccounting: func() ingestion.IngestionOutcomeAccounting {
			return eng.Accounting()
		},
		ForwarderAccounting: func() forwarder.ForwarderAccounting {
			return forwarder.ForwarderAccounting{}
		},
		Reporter: reporter,
	})
	if err != nil {
		t.Fatalf("ExecuteShutdown with group writer failed: %v", err)
	}

	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatal(err)
	}
	accObj := parsed["summary"].(map[string]interface{})["event_accounting"].(map[string]interface{})
	storageObj := accObj["storage"].(map[string]interface{})
	if storageObj["writer_mode"] != storage.WriterModeSQLiteGroupWriter {
		t.Fatalf("expected writer_mode=%q, got %#v", storage.WriterModeSQLiteGroupWriter, storageObj["writer_mode"])
	}
	gwObj, ok := storageObj["group_writer"].(map[string]interface{})
	if !ok || gwObj == nil {
		t.Fatalf("expected group_writer diagnostics in report, got %#v", storageObj["group_writer"])
	}
	if gwObj["shutdown_attempted"] != true || gwObj["shutdown_incomplete"] != false {
		t.Fatalf("expected clean shutdown diagnostics in final report, got %#v", gwObj)
	}
	qObj := accObj["queue"].(map[string]interface{})
	if qObj["queue_wait_max_ms"] == nil {
		t.Fatalf("expected independent queue_wait_max_ms telemetry in queue summary, got %#v", qObj)
	}
}
