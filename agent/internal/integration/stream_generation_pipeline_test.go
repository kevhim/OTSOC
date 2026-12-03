package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type capturedServerProducer struct {
	mu     sync.Mutex
	events []*events.CanonicalEvent
}

func (p *capturedServerProducer) Publish(ctx context.Context, ev *events.CanonicalEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := *ev
	p.events = append(p.events, &cp)
	return nil
}

func (p *capturedServerProducer) snapshot() []*events.CanonicalEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*events.CanonicalEvent, len(p.events))
	copy(out, p.events)
	return out
}

// Test 5 + End-to-End Propagation:
// Endpoint SQLite identity -> ingestion.Engine (distinct AssetID) -> SQLite persistence ->
// local detection finding -> Forwarder retries across 503 AND mid-backlog generation reset ->
// HTTP /v1/ingest contract validation & decode, verifying queued events keep original generation across retries.
func TestIntegration_StreamGenerationPropagation_AndRetryStabilityAcrossReset(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "agent_e2e_stream.db")
	db := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	deviceID := db.GetDeviceID()
	gen1 := db.GetStreamGenerationID()
	const customAssetID = "ot-hmi-asset-07"

	producer := &capturedServerProducer{}

	var acceptRequests atomic.Bool
	acceptRequests.Store(false)
	var transientFailures atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !acceptRequests.Load() {
			transientFailures.Add(1)
			http.Error(w, "temporary outage", http.StatusServiceUnavailable)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v1/ingest" {
			http.Error(w, "bad route", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read err", http.StatusBadRequest)
			return
		}
		var ev events.CanonicalEvent
		if err := json.Unmarshal(body, &ev); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if r.URL.Query().Get("tenant_id") != ev.TenantID {
			http.Error(w, "tenant mismatch", http.StatusBadRequest)
			return
		}
		ev.ReceivedAt = time.Now().UTC()
		if err := ev.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = producer.Publish(r.Context(), &ev)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	detEngine := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID: "tenant-prod",
		SiteID:   "substation-east",
		AssetID:  customAssetID,
		DeviceID: deviceID,
		OnCommitted: func(cctx context.Context, committedEv *events.CanonicalEvent) {
			detEngine.Evaluate(cctx, committedEv)
		},
	})

	// 1. Ingest a telemetry event that triggers RealIOCExecRule (produces finding in gen1 as seq=2).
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
		t.Fatalf("expected OutcomeCommitted for ev1, got %s", outcome)
	}
	if ev1.DeviceID != deviceID || ev1.AssetID != customAssetID || ev1.StreamGenerationID != gen1 || ev1.SeqNo != 1 {
		t.Fatalf("ev1 identity mismatch: %+v (want dev=%q asset=%q gen=%q seq=1)", ev1, deviceID, customAssetID, gen1)
	}

	// 2. Start Forwarder while server returns HTTP 503; force at least one retry attempt.
	fwdCtx, fwdCancel := context.WithCancel(ctx)
	defer fwdCancel()
	fwd := forwarder.NewForwarder(srv.URL, "tenant-prod", db)
	if err := fwd.Start(fwdCtx); err != nil {
		t.Fatal(err)
	}
	defer fwd.Stop()

	waitForCondition(t, func() bool {
		return transientFailures.Load() >= 1
	}, 3*time.Second, "expected initial HTTP 503 retry failure before recovery")

	// 3. Perform an explicit generation reset while ev1 and derived finding remain queued in SQLite!
	oldGen, gen2, err := db.ResetStreamGeneration(ctx, "simulated_recovery_rotation")
	if err != nil {
		t.Fatal(err)
	}
	if oldGen != gen1 || gen2 == gen1 {
		t.Fatalf("unexpected generation rotation: old=%q new=%q", oldGen, gen2)
	}

	// 4. Ingest a post-reset event under gen2 (seq_no=1 under gen2).
	evPostReset := &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		OccurredAt:    time.Now().UTC(),
		Source:        "network",
		Category:      "network/connection",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if outcome := ingestEngine.ProcessEvent(ctx, ctx, evPostReset); outcome != ingestion.OutcomeCommitted {
		t.Fatalf("expected OutcomeCommitted for post-reset event, got %s", outcome)
	}
	if evPostReset.StreamGenerationID != gen2 || evPostReset.SeqNo != 1 || evPostReset.DeviceID != deviceID {
		t.Fatalf("post-reset event wrong identity: %+v (want dev=%q gen=%q seq=1)", evPostReset, deviceID, gen2)
	}

	// 5. Heal upstream and advance clock past backoff so queued retries execute cleanly.
	db.SetClock(func() time.Time {
		return time.Now().UTC().Add(10 * time.Minute)
	})
	acceptRequests.Store(true)
	fwd.Wakeup()

	waitForCondition(t, func() bool {
		return len(producer.snapshot()) == 3
	}, 5*time.Second, "expected source ev1 + finding + post-reset event delivered to central ingest API")

	delivered := producer.snapshot()
	byID := make(map[string]*events.CanonicalEvent, len(delivered))
	var findingEv *events.CanonicalEvent
	for _, d := range delivered {
		byID[d.EventID] = d
		if d.Category == "detection/finding" {
			findingEv = d
		}
	}

	// Pre-reset ev1 and its derived finding MUST still carry gen1 (never mutated to gen2 on retry!).
	gotEv1 := byID[ev1.EventID]
	if gotEv1 == nil || gotEv1.DeviceID != deviceID || gotEv1.AssetID != customAssetID || gotEv1.StreamGenerationID != gen1 || gotEv1.SeqNo != 1 {
		t.Fatalf("retried ev1 lost original stream identity: %+v (want dev=%q asset=%q gen=%q seq=1)", gotEv1, deviceID, customAssetID, gen1)
	}
	if findingEv == nil || findingEv.DeviceID != deviceID || findingEv.StreamGenerationID != gen1 || findingEv.SeqNo != 2 {
		t.Fatalf("derived finding lost original gen1 stream identity: %+v", findingEv)
	}
	gotPost := byID[evPostReset.EventID]
	if gotPost == nil || gotPost.DeviceID != deviceID || gotPost.StreamGenerationID != gen2 || gotPost.SeqNo != 1 {
		t.Fatalf("post-reset event did not carry gen2: %+v", gotPost)
	}
}
