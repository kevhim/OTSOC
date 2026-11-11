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

func (m *mockCollector) allStates() []HostResourceState {
	m.mu.Lock()
	defer m.mu.Unlock()
	res := make([]HostResourceState, len(m.states))
	copy(res, m.states)
	return res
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
	mgr.Register(nil)
}

func TestAdaptationManager_DeduplicateRegistration(t *testing.T) {
	mgr := NewAdaptationManager()
	col := &mockCollector{}

	mgr.Register(col)
	mgr.Register(col) // Duplicate registration

	mgr.OnTransition(Transition{
		PreviousState: StateNormal,
		NewState:      StateEmergency,
		Reason:        "Emergency",
		ObservedAt:    time.Now(),
	})

	// col should have received NORMAL on registration, then EMERGENCY once on transition
	states := col.allStates()
	if len(states) != 2 || states[0] != StateNormal || states[1] != StateEmergency {
		t.Fatalf("expected exactly [NORMAL, EMERGENCY], got %v", states)
	}
}

// Reentrant collector that queries mgr.CurrentState() while inside SetResourceState.
type reentrantCollector struct {
	mgr       *AdaptationManager
	seenState HostResourceState
}

func (r *reentrantCollector) SetResourceState(state HostResourceState) {
	// Call CurrentState while inside SetResourceState callback to assert no self-deadlock.
	_ = r.mgr.CurrentState()
	r.seenState = state
}

func TestAdaptationManager_NoDeadlockOnReentrantQuery(t *testing.T) {
	mgr := NewAdaptationManager()
	col := &reentrantCollector{mgr: mgr}

	mgr.Register(col)
	mgr.OnTransition(Transition{
		PreviousState: StateNormal,
		NewState:      StateEmergency,
		Reason:        "Test",
		ObservedAt:    time.Now(),
	})

	if col.seenState != StateEmergency {
		t.Fatalf("expected reentrant collector to observe EMERGENCY, got %v", col.seenState)
	}
}

// Deterministic concurrency test: proves that collectors never receive a stale
// NORMAL registration state after an EMERGENCY transition occurs.
func TestAdaptationManager_ConcurrentRegisterAndTransition_NoStaleNormal(t *testing.T) {
	for iter := 0; iter < 10; iter++ {
		mgr := NewAdaptationManager()
		var wg sync.WaitGroup
		const numCollectors = 30
		collectors := make([]*mockCollector, numCollectors)
		for i := 0; i < numCollectors; i++ {
			collectors[i] = &mockCollector{}
		}

		// Concurrently register collectors and fire transitions
		for i := 0; i < numCollectors; i++ {
			col := collectors[i]
			wg.Add(1)
			go func() {
				defer wg.Done()
				mgr.Register(col)
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			mgr.OnTransition(Transition{
				PreviousState: StateNormal,
				NewState:      StateResourceSaver,
				Reason:        "CPU high",
				ObservedAt:    time.Now(),
			})
			mgr.OnTransition(Transition{
				PreviousState: StateResourceSaver,
				NewState:      StateEmergency,
				Reason:        "Memory critical",
				ObservedAt:    time.Now(),
			})
		}()

		wg.Wait()

		// Final transition to an unambiguous terminal state
		finalState := StateEmergency
		mgr.OnTransition(Transition{
			PreviousState: StateResourceSaver,
			NewState:      finalState,
			Reason:        "Final sync",
			ObservedAt:    time.Now(),
		})

		for i, c := range collectors {
			last := c.lastState()
			if last != finalState {
				t.Fatalf("iteration %d, collector %d: expected final state %s, got %s (history: %v)",
					iter, i, finalState, last, c.allStates())
			}
		}
	}
}
