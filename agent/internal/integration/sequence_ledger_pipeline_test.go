package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/resourcereport"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestIntegration_SequenceLedger_FullIngestionDetectionForwarderAndBlockage(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seq_pipeline_e2e.db")
	db := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	healthCh := make(chan *health.Signal, 32)
	hm := health.NewManager("dev-init", "tenant-prod", "site-01", healthCh)
	db.SetHealthNotifier(hm)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	deviceID := db.GetDeviceID()
	genID := db.GetStreamGenerationID()

	// 1. Ingestion + Detection sequential evaluation on a matching IOC event:
	//    seq=1 (source telemetry) triggers finding seq=2 (NON_SCANNABLE), then source becomes SCANNED,
	//    advancing contiguous_prefix_seq 0 -> 2 (scanned_total=1, non_scannable_total=1)!
	detEngine := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
	var skipNextScan atomic.Bool
	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID: "tenant-prod",
		SiteID:   "substation-east",
		AssetID:  "hmi-01",
		DeviceID: deviceID,
		OnCommitted: func(cctx context.Context, committedEv *events.CanonicalEvent) {
			if skipNextScan.Load() {
				return
			}
			detEngine.Evaluate(cctx, committedEv)
		},
	})

	ev1 := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/exec",
		Severity:      "INFO",
		Metadata:      map[string]interface{}{"executable_path": "/opt/malicious/bin/miner"},
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if outcome := ingestEngine.ProcessEvent(ctx, ctx, ev1); outcome != ingestion.OutcomeCommitted {
		t.Fatalf("expected OutcomeCommitted, got %s", outcome)
	}

	sum1, err := db.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum1.Watermarks) != 1 || sum1.Watermarks[0].ContiguousPrefixSeq != 2 ||
		sum1.Watermarks[0].ScannedTotal != 1 || sum1.Watermarks[0].NonScannableTotal != 1 || sum1.Blocked {
		t.Fatalf("expected contiguous advance W=2 (scanned=1, non_scannable=1), got %+v", sum1)
	}

	// 2. Simulate ev2 forwarded (HTTP 202 RemoveEvent) while skipping local scan -> must stay PENDING_SCAN and block ev3!
	var returnBadRequest atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if returnBadRequest.Load() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("schema error"))
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	// Drain initial events first via HTTP 202.
	fwdCtx, fwdCancel := context.WithCancel(ctx)
	defer fwdCancel()
	fwd := forwarder.NewForwarder(srv.URL, "tenant-prod", db)
	if err := fwd.Start(fwdCtx); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, func() bool {
		snap := resourcereport.InspectDurableStorage(db.GetDB(), nil)
		return snap.DurablePendingEvents != nil && *snap.DurablePendingEvents == 0
	}, 4*time.Second, "expected initial ev1 and finding forwarded via HTTP 202")
	_ = fwd.Stop()

	skipNextScan.Store(true)
	ev2Unscanned := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/exec",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if outcome := ingestEngine.ProcessEvent(ctx, ctx, ev2Unscanned); outcome != ingestion.OutcomeCommitted {
		t.Fatalf("expected ev2 committed, got %s", outcome)
	}

	skipNextScan.Store(false)
	ev3ScannedDLQ := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		OccurredAt:    time.Now().UTC(),
		Source:        "process",
		Category:      "process/exec",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if outcome := ingestEngine.ProcessEvent(ctx, ctx, ev3ScannedDLQ); outcome != ingestion.OutcomeCommitted {
		t.Fatalf("expected ev3 committed, got %s", outcome)
	}

	// Remove ev2 via HTTP 202 (leaving it unscanned!) and reject ev3 via HTTP 400 (moving to DLQ!).
	if err := db.RemoveEvent(ctx, ev2Unscanned.EventID); err != nil {
		t.Fatal(err)
	}
	returnBadRequest.Store(true)
	fwd2Ctx, fwd2Cancel := context.WithCancel(ctx)
	defer fwd2Cancel()
	fwd2 := forwarder.NewForwarder(srv.URL, "tenant-prod", db)
	if err := fwd2.Start(fwd2Ctx); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, func() bool {
		snap := resourcereport.InspectDurableStorage(db.GetDB(), nil)
		return snap.DurableDLQEvents != nil && *snap.DurableDLQEvents == 1
	}, 4*time.Second, "expected ev3 moved to DLQ after HTTP 400")
	_ = fwd2.Stop()

	d2, _, _ := db.GetSequenceDisposition(ctx, deviceID, genID, ev2Unscanned.SeqNo)
	d3, st3, _ := db.GetSequenceDisposition(ctx, deviceID, genID, ev3ScannedDLQ.SeqNo)
	if d2 != storage.SequenceDispositionPendingScan || d3 != storage.SequenceDispositionScanned || st3 != string(detection.StatusCompleteNoFindings) {
		t.Fatalf("expected ev2=PENDING_SCAN (after HTTP 202 RemoveEvent) and ev3=SCANNED (after DLQ), got d2=%q d3=%q st3=%q", d2, d3, st3)
	}

	snapBlocked := resourcereport.InspectDurableStorage(db.GetDB(), nil)
	if snapBlocked.SequenceWatermarkBlocked == nil || !*snapBlocked.SequenceWatermarkBlocked ||
		snapBlocked.SequenceOutOfPrefixBlocked == nil || *snapBlocked.SequenceOutOfPrefixBlocked != 1 {
		t.Fatalf("expected resource report blockage visibility in pipeline, got %+v", snapBlocked)
	}

	// Drain healthCh and verify SEQUENCE_PREFIX_BLOCKED was surfaced.
	var sawBlocked bool
	for {
		select {
		case sig := <-healthCh:
			if sig != nil && sig.State == health.StorageStatePrefixBlocked {
				sawBlocked = true
			}
		default:
			goto checkedHealth
		}
	}
checkedHealth:
	if !sawBlocked {
		t.Fatalf("expected health channel to receive SEQUENCE_PREFIX_BLOCKED signal during blocked pipeline")
	}

	// Complete real scan on ev2 -> unblocks watermark contiguously through seq 4!
	detEngine.Evaluate(ctx, ev2Unscanned)
	sumFinal, _ := db.InspectSequenceLedger(ctx)
	if sumFinal.Blocked || sumFinal.Watermarks[0].ContiguousPrefixSeq != 4 ||
		sumFinal.Watermarks[0].ScannedTotal != 3 || sumFinal.Watermarks[0].NonScannableTotal != 1 {
		t.Fatalf("expected final contiguous advance W=4 (scanned=3, non_scannable=1), got %+v", sumFinal)
	}
}
