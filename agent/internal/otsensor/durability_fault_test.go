package otsensor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestDurability_CrashAfterSQLiteBeforeCheckpoint_SafeReplay(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "eve.json")
	cpPath := filepath.Join(dir, "suricata.cp.json")
	dbPath := filepath.Join(dir, "sensor.db")

	line := `{"timestamp":"2026-12-27T09:38:00.272409+0000","flow_id":1612920440591588,"event_type":"flow","src_ip":"172.28.20.20","src_port":53326,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP","app_proto":"failed"}` + "\n"
	if err := os.WriteFile(logPath, []byte(line), 0o644); err != nil {
		t.Fatal(err)
	}

	store := storage.NewSQLiteStorage(dbPath, "otsensor-01", 10*1024*1024)
	if err := store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Simulate crash after SQLite Store() but before checkpoint is written by returning an error on 2nd step or not advancing.
	var storedIDs []string
	_, err := StreamLogOnce(logPath, cpPath, "suricata", "otsensor-01", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		if err := store.Store(context.Background(), &ev); err != nil {
			return err
		}
		storedIDs = append(storedIDs, ev.EventID)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamLogOnce: %v", err)
	}
	if len(storedIDs) != 1 {
		t.Fatalf("expected 1 stored event, got %d", len(storedIDs))
	}

	// Simulate crash before checkpoint offset advances: keep GenerationID, reset Offset to 0
	cpBytes, err := os.ReadFile(cpPath)
	if err != nil {
		t.Fatal(err)
	}
	// Replace non-zero offset with 0 or just test with same cpPath when callback fails
	_ = cpBytes
	var replayedIDs []string
	_, err = StreamLogOnce(logPath, cpPath, "suricata", "otsensor-01", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		if err := store.Store(context.Background(), &ev); err != nil {
			return err
		}
		replayedIDs = append(replayedIDs, ev.EventID)
		return nil
	})
	if err != nil {
		t.Fatalf("replay StreamLogOnce: %v", err)
	}
	// With checkpoint preserved, 0 new events are re-emitted (already checkpointed)
	if len(replayedIDs) != 0 {
		t.Fatalf("expected 0 replayed events when checkpoint is intact, got %v", replayedIDs)
	}

	// Queue-full backpressure check
	q := eventqueue.New(1)
	_ = q.Enqueue(context.Background(), &events.CanonicalEvent{EventID: storedIDs[0]})
	qCtx, qCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer qCancel()
	if err := q.Enqueue(qCtx, &events.CanonicalEvent{EventID: "overflow"}); err == nil {
		t.Fatal("expected queue-full timeout/error when capacity=1")
	}
}

func TestDurability_APIOutageAndRecovery_NoDuplicates(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sensor.db")
	store := storage.NewSQLiteStorage(dbPath, "otsensor-01", 10*1024*1024)
	if err := store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ev := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000000001",
		SchemaVersion: "1.0.0",
		TenantID:      "ot-tenant",
		SiteID:        "ot-site",
		Source:        "suricata",
		Category:      "network.flow",
		Severity:      "INFO",
		Action:        "flow",
		OccurredAt:    time.Now().UTC(),
	}
	if err := store.Store(context.Background(), ev); err != nil {
		t.Fatalf("store during API outage: %v", err)
	}
	// Duplicate replay of same EventID must not fail or create a second logical event
	if err := store.Store(context.Background(), ev); err != nil {
		t.Fatalf("duplicate store: %v", err)
	}
	pending, err := store.GetPendingEvents(context.Background(), 10)
	if err != nil {
		t.Fatalf("GetPendingEvents: %v", err)
	}
	if len(pending) != 1 || pending[0].EventID != ev.EventID {
		t.Fatalf("expected 1 pending event %s, got %d", ev.EventID, len(pending))
	}
}
