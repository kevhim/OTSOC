package inventory

import (
	"context"
	"runtime"
	"testing"
	"time"

	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestInventoryCollector_ValidSnapshot(t *testing.T) {
	cfg := &config.Config{
		TenantID: "tenant-1",
		SiteID:   "site-1",
	}

	col := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 5)
	ctx := context.Background()

	if err := col.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}
	defer col.Stop()

	select {
	case ev := <-out:
		// 1. Check Event Identity
		if ev.EventID == "" {
			t.Errorf("Expected EventID to be generated, got empty")
		}

		// 2. SeqNo must remain unassigned
		if ev.SeqNo != 0 {
			t.Errorf("Expected SeqNo to be 0 (unassigned), got %d", ev.SeqNo)
		}

		// 3. Category/Action
		if ev.Category != "inventory" {
			t.Errorf("Expected category inventory, got %s", ev.Category)
		}
		if ev.Action != "INVENTORY_SNAPSHOT" {
			t.Errorf("Expected action INVENTORY_SNAPSHOT, got %s", ev.Action)
		}

		// 4. Metadata
		if osVal, ok := ev.Metadata["os"]; !ok || osVal != runtime.GOOS {
			t.Errorf("Expected os %s, got %v", runtime.GOOS, osVal)
		}
		if _, ok := ev.Metadata["num_cpu"]; !ok {
			t.Errorf("Expected num_cpu in metadata")
		}
		if _, ok := ev.Metadata["interfaces"]; !ok {
			t.Errorf("Expected interfaces in metadata")
		}

		// 5. OccurredAt semantics
		if ev.OccurredAt.IsZero() {
			t.Errorf("Expected occurred_at to be populated")
		}

	case <-time.After(1 * time.Second):
		t.Fatalf("Timeout waiting for INVENTORY_SNAPSHOT")
	}
}

func TestInventoryCollector_IntervalDisabled(t *testing.T) {
	cfg := &config.Config{
		TenantID:          "tenant-1",
		SiteID:            "site-1",
		InventoryInterval: "disabled",
	}

	col := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 5)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := col.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}
	defer col.Stop()

	// Should get initial snapshot
	select {
	case <-out:
		// success
	case <-time.After(1 * time.Second):
		t.Fatalf("Timeout waiting for initial snapshot")
	}

	// Should NOT get another one in disabled state
	select {
	case <-out:
		t.Fatalf("Received unexpected second snapshot when interval is disabled")
	case <-time.After(100 * time.Millisecond):
		// success
	}
}

func TestInventoryCollector_ShutdownWhileBlocked(t *testing.T) {
	cfg := &config.Config{
		TenantID: "tenant-1",
	}

	col := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent) // Unbuffered channel
	ctx := context.Background()

	if err := col.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}

	// Wait to ensure it blocks
	time.Sleep(100 * time.Millisecond)

	// Stop while blocked
	stopDone := make(chan struct{})
	go func() {
		col.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// Success
	case <-time.After(2 * time.Second):
		t.Fatalf("Stop hung")
	}
}

func TestInventoryCollector_ResourceAdaptation(t *testing.T) {
	cfg := &config.Config{
		TenantID: "tenant-1",
		SiteID:   "site-1",
	}
	col := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 5)
	ctx := context.Background()

	// 1. In StateEmergency, snapshot is skipped
	col.SetResourceState("EMERGENCY")
	col.takeSnapshot(ctx, out)
	select {
	case ev := <-out:
		t.Fatalf("unexpected snapshot emitted during EMERGENCY mode: %v", ev)
	default:
		// Expected: skipped
	}
	if col.SkippedCyclesTotal() != 1 {
		t.Fatalf("expected skippedCycles to be 1, got %d", col.SkippedCyclesTotal())
	}

	// 2. In StateNormal, snapshot is collected
	col.SetResourceState("NORMAL")
	col.takeSnapshot(ctx, out)
	select {
	case ev := <-out:
		if ev.Category != "inventory" {
			t.Errorf("expected category inventory, got %s", ev.Category)
		}
	default:
		t.Fatal("expected snapshot to be emitted in NORMAL mode")
	}
}

type invLossSpy struct {
	recs []interfaces.ExternalLossRecord
}

func (s *invLossSpy) ReportExternalDrop(rec interfaces.ExternalLossRecord) {
	s.recs = append(s.recs, rec)
}

func TestInventoryCollector_ExternalLossSinkThrottledDrops(t *testing.T) {
	col := NewCollector(&config.Config{
		TenantID:          "tenant-inv",
		SiteID:            "site-1",
		InventoryInterval: "15ms",
	})
	spy := &invLossSpy{}
	col.SetExternalLossSink(spy)

	out := make(chan *events.CanonicalEvent, 8)
	col.SetResourceState("EMERGENCY")
	col.takeSnapshot(context.Background(), out)
	if len(spy.recs) != 1 || spy.recs[0].LossKind != "COLLECTOR_THROTTLED" || spy.recs[0].LossReason != "governor_emergency_throttle" {
		t.Fatalf("expected COLLECTOR_THROTTLED for inventory EMERGENCY, got %+v", spy.recs)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	col.SetResourceState("NORMAL")
	unbuffered := make(chan *events.CanonicalEvent)
	col.takeSnapshot(cancelCtx, unbuffered)
	if len(spy.recs) != 2 || spy.recs[1].LossKind != "EXTERNAL_QUEUE_DROP" || spy.recs[1].LossReason != "collector_shutdown_channel_discard" || spy.recs[1].EventID == "" {
		t.Fatalf("expected EXTERNAL_QUEUE_DROP on inventory shutdown channel discard, got %+v", spy.recs)
	}
}
