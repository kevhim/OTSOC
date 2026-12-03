package health

import (
	"bytes"
	"errors"
	"log"
	"strings"
	"testing"
	"time"
)

func TestHealthManager_Notify_SuccessAndNonBlocking(t *testing.T) {
	ch := make(chan *Signal, 2)
	mgr := NewManager("dev-1", "tenant-1", "site-1", ch)

	sig := &Signal{
		Type:     SignalTypeStoragePruning,
		State:    StorageStatePruning,
		Message:  "pruned 10 old INFO events",
		Metadata: map[string]interface{}{"pruned": 10},
	}
	if err := mgr.Notify(sig); err != nil {
		t.Fatalf("Notify failed unexpectedly: %v", err)
	}
	if mgr.DeliveryFailures() != 0 {
		t.Fatalf("expected 0 delivery failures, got %d", mgr.DeliveryFailures())
	}

	select {
	case got := <-ch:
		if got.Type != SignalTypeStoragePruning || got.State != StorageStatePruning {
			t.Fatalf("unexpected signal: %+v", got)
		}
		if got.OccurredAt.IsZero() {
			t.Fatalf("expected OccurredAt populated")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for notified signal")
	}
}

func TestHealthManager_Notify_FullChannelTracksFailureAndDoesNotBlock(t *testing.T) {
	ch := make(chan *Signal, 1)
	mgr := NewManager("dev-1", "tenant-1", "site-1", ch)

	// Fill channel to capacity.
	if err := mgr.Notify(&Signal{Type: SignalTypeStorageNormal, State: StorageStateNormal}); err != nil {
		t.Fatalf("first Notify failed: %v", err)
	}

	start := time.Now()
	err := mgr.Notify(&Signal{Type: SignalTypeStorageEmergency, State: StorageStateEmergency})
	elapsed := time.Since(start)
	if !errors.Is(err, ErrHealthChannelFull) {
		t.Fatalf("expected ErrHealthChannelFull, got %v", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected non-blocking Notify when channel full, took %v", elapsed)
	}
	if mgr.DeliveryFailures() != 1 {
		t.Fatalf("expected DeliveryFailures() == 1, got %d", mgr.DeliveryFailures())
	}
}

func TestHealthManager_Notify_NilSinkTracksFailure(t *testing.T) {
	mgr := NewManager("dev-1", "tenant-1", "site-1", nil)

	err := mgr.Notify(&Signal{Type: SignalTypeStorageRejected, State: StorageStateRejected})
	if !errors.Is(err, ErrHealthSinkUnavailable) {
		t.Fatalf("expected ErrHealthSinkUnavailable, got %v", err)
	}
	if mgr.DeliveryFailures() != 1 {
		t.Fatalf("expected DeliveryFailures() == 1, got %d", mgr.DeliveryFailures())
	}
}

func TestHealthManager_Notify_SuppressesRepeatedIdenticalErrorLogs(t *testing.T) {
	ch := make(chan *Signal, 1)
	mgr := NewManager("dev-1", "tenant-1", "site-1", ch)
	_ = mgr.Notify(&Signal{Type: SignalTypeStorageNormal, State: StorageStateNormal})

	var buf bytes.Buffer
	oldOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(oldOut)

	for i := 0; i < 15; i++ {
		_ = mgr.Notify(&Signal{Type: SignalTypeStorageEmergency, State: StorageStateEmergency})
	}
	if mgr.DeliveryFailures() != 15 {
		t.Fatalf("expected DeliveryFailures() == 15, got %d", mgr.DeliveryFailures())
	}
	if mgr.SuppressedFailureLogs() != 14 {
		t.Fatalf("expected SuppressedFailureLogs() == 14, got %d", mgr.SuppressedFailureLogs())
	}
	if cnt := strings.Count(buf.String(), "[Health Manager] Failed to deliver health signal"); cnt != 1 {
		t.Fatalf("expected exactly 1 logged failure line across 15 identical failures, got %d:\n%s", cnt, buf.String())
	}
}
