package governor

import (
	"sync"
	"testing"
	"time"
)

type mockCollector struct {
	mu     sync.Mutex
	states []HostResourceState
}

func (m *mockCollector) SetResourceState(state HostResourceState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.states = append(m.states, state)
}

func (m *mockCollector) lastState() HostResourceState {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.states) == 0 {
		return ""
	}
	return m.states[len(m.states)-1]
}

func TestAdaptationManager_Transitions(t *testing.T) {
	mgr := NewAdaptationManager()
	if mgr.CurrentState() != StateNormal {
		t.Fatalf("expected initial state NORMAL, got %v", mgr.CurrentState())
	}

	col1 := &mockCollector{}
	col2 := &mockCollector{}

	mgr.Register(col1)
	mgr.Register(col2)

	// Both should receive initial StateNormal on registration
	if col1.lastState() != StateNormal || col2.lastState() != StateNormal {
		t.Fatalf("expected collectors to receive initial StateNormal")
	}

	// Transition to RESOURCE-SAVER
	mgr.OnTransition(Transition{
		PreviousState: StateNormal,
		NewState:      StateResourceSaver,
		Reason:        "High CPU",
		ObservedAt:    time.Now(),
	})

	if mgr.CurrentState() != StateResourceSaver {
		t.Fatalf("expected state RESOURCE-SAVER, got %v", mgr.CurrentState())
	}
	if col1.lastState() != StateResourceSaver || col2.lastState() != StateResourceSaver {
		t.Fatalf("expected collectors to transition to RESOURCE-SAVER")
	}

	// Transition to EMERGENCY
	mgr.OnTransition(Transition{
		PreviousState: StateResourceSaver,
		NewState:      StateEmergency,
		Reason:        "Critical CPU",
		ObservedAt:    time.Now(),
	})

	if col1.lastState() != StateEmergency || col2.lastState() != StateEmergency {
		t.Fatalf("expected collectors to transition to EMERGENCY")
	}

	// Late registration during EMERGENCY receives EMERGENCY immediately
	col3 := &mockCollector{}
	mgr.Register(col3)
	if col3.lastState() != StateEmergency {
		t.Fatalf("expected late-registered collector to receive current EMERGENCY state")
	}

	// Transition back to NORMAL (recovery)
	mgr.OnTransition(Transition{
		PreviousState: StateEmergency,
		NewState:      StateNormal,
		Reason:        "Recovery complete",
		ObservedAt:    time.Now(),
	})

	if col1.lastState() != StateNormal || col2.lastState() != StateNormal || col3.lastState() != StateNormal {
		t.Fatalf("expected all collectors to recover to NORMAL")
	}
}

func TestAdaptationManager_NilSafe(t *testing.T) {
	mgr := NewAdaptationManager()
	// Should not panic on nil
	mgr.Register(nil)
}
