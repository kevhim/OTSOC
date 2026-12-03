package filesystem

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func TestFilesystemCollector_Integration(t *testing.T) {
	// Create a temporary directory to monitor
	tmpDir := t.TempDir()

	cfg := &config.Config{
		TenantID:     "tenant-1",
		SiteID:       "site-1",
		MonitorPaths: []string{tmpDir},
	}

	collector := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 100)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := collector.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}
	defer collector.Stop()

	// Give it a moment to start watching
	time.Sleep(100 * time.Millisecond)

	// Action 1: Create a file
	testFile := filepath.Join(tmpDir, "test.txt")
	err := os.WriteFile(testFile, []byte("hello"), 0644)
	if err != nil {
		t.Fatalf("Failed to create file: %v", err)
	}

	// Action 2: Modify a file
	err = os.WriteFile(testFile, []byte("hello world"), 0644)
	if err != nil {
		t.Fatalf("Failed to modify file: %v", err)
	}

	// Action 3: Rename a file
	renamedFile := filepath.Join(tmpDir, "test_renamed.txt")
	err = os.Rename(testFile, renamedFile)
	if err != nil {
		t.Fatalf("Failed to rename file: %v", err)
	}

	// Action 4: Delete a file
	err = os.Remove(renamedFile)
	if err != nil {
		t.Fatalf("Failed to remove file: %v", err)
	}

	// Collect events with a timeout
	collected := make(map[string]int)

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

loop:
	for {
		select {
		case ev := <-out:
			if ev.Category != "filesystem" {
				t.Errorf("Expected category 'filesystem', got %s", ev.Category)
			}
			if ev.TenantID != cfg.TenantID || ev.SiteID != cfg.SiteID {
				t.Errorf("Tenant/Site mismatch")
			}
			collected[ev.Action]++
			if collected["FILE_CREATE"] >= 1 &&
				collected["FILE_MODIFY"] >= 1 &&
				collected["FILE_RENAME"] >= 1 &&
				collected["FILE_DELETE"] >= 1 {
				// Got all expected event types
				break loop
			}
		case <-timer.C:
			t.Logf("Timeout waiting for events. Collected so far: %v", collected)
			break loop
		}
	}

	if collected["FILE_CREATE"] < 1 {
		t.Errorf("Missing FILE_CREATE event")
	}
	if collected["FILE_MODIFY"] < 1 {
		t.Errorf("Missing FILE_MODIFY event")
	}
	if collected["FILE_RENAME"] < 1 {
		t.Errorf("Missing FILE_RENAME event")
	}
	if collected["FILE_DELETE"] < 1 {
		t.Errorf("Missing FILE_DELETE event")
	}
}

func TestFilesystemCollector_FailuresAndMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Inaccessible / Missing Path Test
	missingPath := filepath.Join(tmpDir, "does_not_exist")
	cfg := &config.Config{
		TenantID:     "tenant-1",
		SiteID:       "site-1",
		MonitorPaths: []string{missingPath, tmpDir}, // valid path alongside invalid
	}

	collector := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 10)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Should not panic or fail start, just gracefully skip missingPath
	if err := collector.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}
	defer collector.Stop()
	time.Sleep(100 * time.Millisecond)

	// 2. Size = 0 Metadata Test
	zeroFile := filepath.Join(tmpDir, "zero.txt")
	os.WriteFile(zeroFile, []byte(""), 0644)

	// 3. Metadata Unavailable Test (Rapid delete before stat)
	// fsnotify might emit CREATE, but we delete it so fast stat fails.
	// Since this is a race condition, we'll try it a few times if we don't get it.
	go func() {
		for i := 0; i < 5; i++ {
			rapidFile := filepath.Join(tmpDir, fmt.Sprintf("rapid_%d.txt", i))
			os.WriteFile(rapidFile, []byte("rapid"), 0644)
			os.Remove(rapidFile)
			time.Sleep(10 * time.Millisecond)
		}
	}()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	foundZeroSize := false
	foundMissingMetadata := false

loop:
	for {
		select {
		case ev := <-out:
			if ev.Metadata["file_path"] == zeroFile && ev.Action == "FILE_CREATE" {
				if sizeVal, ok := ev.Metadata["size"]; ok {
					var s float64
					switch v := sizeVal.(type) {
					case int64:
						s = float64(v)
					case float64:
						s = v
					case int:
						s = float64(v)
					}
					if s == 0 {
						foundZeroSize = true
					}
				}
			}

			if strings.Contains(ev.Metadata["file_path"].(string), "rapid_") {
				t.Logf("Received rapidFile event: Action=%s, Metadata=%v", ev.Action, ev.Metadata)
				if ev.Action == "FILE_CREATE" || ev.Action == "FILE_MODIFY" {
					if _, ok := ev.Metadata["size"]; !ok {
						foundMissingMetadata = true
					}
				}
			}

			if foundZeroSize && foundMissingMetadata {
				break loop
			}
		case <-timer.C:
			t.Logf("Timeout waiting for specific failure events")
			break loop
		}
	}

	if !foundZeroSize {
		t.Errorf("Did not properly emit size=0 metadata")
	}
	if !foundMissingMetadata {
		t.Errorf("Did not properly handle missing metadata (stat failure)")
	}
}

func TestFilesystemCollector_ShutdownWhileBlocked(t *testing.T) {
	// Create an unbuffered channel to guarantee blocking
	out := make(chan *events.CanonicalEvent)

	cfg := &config.Config{
		MonitorPaths: []string{t.TempDir()},
	}

	col := NewCollector(cfg)
	ctx := context.Background()

	if err := col.Start(ctx, out); err != nil {
		t.Fatalf("Failed to start collector: %v", err)
	}

	// Create a file to trigger an event that will block on the unbuffered out channel
	testFile := filepath.Join(cfg.MonitorPaths[0], "block_test.txt")
	os.WriteFile(testFile, []byte("block"), 0644)

	// Wait a moment to ensure the collector is blocked in its send loop
	time.Sleep(1500 * time.Millisecond) // Wait >1s to also trigger the health log path

	// Now stop the collector while the channel is still blocked
	stopDone := make(chan struct{})
	go func() {
		col.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// Success, Stop() returned
	case <-time.After(2 * time.Second):
		t.Fatalf("Collector Stop() hung indefinitely while output channel was blocked")
	}
}

func TestFilesystemCollector_ResourceAdaptation(t *testing.T) {
	cfg := &config.Config{
		TenantID: "tenant-1",
		SiteID:   "site-1",
	}
	col := NewCollector(cfg)
	out := make(chan *events.CanonicalEvent, 10)
	ctx := context.Background()

	// 1. In StateNormal: CREATE and WRITE both emit events
	col.SetResourceState("NORMAL")
	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Create}, out)
	select {
	case ev := <-out:
		if ev.Action != "FILE_CREATE" {
			t.Errorf("expected FILE_CREATE in NORMAL mode, got %s", ev.Action)
		}
	default:
		t.Fatal("expected FILE_CREATE to be emitted in NORMAL mode")
	}

	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Write}, out)
	select {
	case ev := <-out:
		if ev.Action != "FILE_MODIFY" {
			t.Errorf("expected FILE_MODIFY in NORMAL mode, got %s", ev.Action)
		}
	default:
		t.Fatal("expected FILE_MODIFY to be emitted in NORMAL mode")
	}

	// 2. Transition to StateResourceSaver: WRITE is throttled, CREATE is admitted
	col.SetResourceState("RESOURCE-SAVER")
	droppedBefore := col.DroppedEventsTotal()
	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Write}, out)
	select {
	case ev := <-out:
		t.Fatalf("expected WRITE to be throttled in RESOURCE-SAVER mode, got %s", ev.Action)
	default:
		// Succeeded: throttled
	}
	if col.DroppedEventsTotal() != droppedBefore+1 {
		t.Errorf("expected dropped count to increment by 1, got %d", col.DroppedEventsTotal())
	}

	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Create}, out)
	select {
	case ev := <-out:
		if ev.Action != "FILE_CREATE" {
			t.Errorf("expected FILE_CREATE in RESOURCE-SAVER mode, got %s", ev.Action)
		}
	default:
		t.Fatal("expected FILE_CREATE to be emitted in RESOURCE-SAVER mode")
	}

	// 3. Transition to StateEmergency: all events are suspended
	col.SetResourceState("EMERGENCY")
	droppedBefore = col.DroppedEventsTotal()
	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Create}, out)
	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Write}, out)
	select {
	case ev := <-out:
		t.Fatalf("expected all events to be suspended in EMERGENCY mode, got %s", ev.Action)
	default:
		// Succeeded: suspended
	}
	if col.DroppedEventsTotal() != droppedBefore+2 {
		t.Errorf("expected dropped count to increment by 2 in EMERGENCY, got %d", col.DroppedEventsTotal())
	}

	// 4. Recovery back to StateNormal: events are admitted again
	col.SetResourceState("NORMAL")
	col.handleEvent(ctx, fsnotify.Event{Name: "test.txt", Op: fsnotify.Create}, out)
	select {
	case ev := <-out:
		if ev.Action != "FILE_CREATE" {
			t.Errorf("expected FILE_CREATE after recovery to NORMAL, got %s", ev.Action)
		}
	default:
		t.Fatal("expected FILE_CREATE to be emitted after recovery to NORMAL")
	}
}

type fsLossSpy struct {
	recs []interfaces.ExternalLossRecord
}

func (s *fsLossSpy) ReportExternalDrop(rec interfaces.ExternalLossRecord) {
	s.recs = append(s.recs, rec)
}

func TestFilesystemCollector_ExternalLossSinkThrottledDrops(t *testing.T) {
	col := NewCollector(&config.Config{TenantID: "tenant-fs", SiteID: "site-1"})
	spy := &fsLossSpy{}
	col.SetExternalLossSink(spy)

	out := make(chan *events.CanonicalEvent, 4)
	ctx := context.Background()

	col.SetResourceState("RESOURCE-SAVER")
	col.handleEvent(ctx, fsnotify.Event{Name: "a.log", Op: fsnotify.Write}, out)

	col.SetResourceState("EMERGENCY")
	col.handleEvent(ctx, fsnotify.Event{Name: "b.log", Op: fsnotify.Create}, out)

	if len(spy.recs) != 2 {
		t.Fatalf("expected 2 reported throttled drops, got %+v", spy.recs)
	}
	if spy.recs[0].TenantID != "tenant-fs" || spy.recs[0].LossReason != "governor_resource_saver_throttle" || spy.recs[0].LossKind != "COLLECTOR_THROTTLED" {
		t.Fatalf("unexpected RESOURCE-SAVER drop record: %+v", spy.recs[0])
	}
	if spy.recs[1].TenantID != "tenant-fs" || spy.recs[1].LossReason != "governor_emergency_throttle" || spy.recs[1].LossKind != "COLLECTOR_THROTTLED" {
		t.Fatalf("unexpected EMERGENCY drop record: %+v", spy.recs[1])
	}

	// Verify shutdown channel discard uses EXTERNAL_QUEUE_DROP (created event lost before queue handoff).
	fullOut := make(chan *events.CanonicalEvent) // unbuffered, no receiver
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	col.SetResourceState("NORMAL")
	col.handleEvent(cancelCtx, fsnotify.Event{Name: "c.log", Op: fsnotify.Create}, fullOut)
	if len(spy.recs) != 3 || spy.recs[2].LossKind != "EXTERNAL_QUEUE_DROP" || spy.recs[2].LossReason != "collector_shutdown_channel_discard" || spy.recs[2].EventID == "" {
		t.Fatalf("expected shutdown channel discard recorded as EXTERNAL_QUEUE_DROP with EventID, got %+v", spy.recs)
	}
}
