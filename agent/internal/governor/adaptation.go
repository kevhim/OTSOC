package governor

import (
	"sync"
)

// AdaptableCollector represents an optional, non-critical telemetry collector
// that can safely throttle or suspend its collection intensity based on host resource pressure.
// Safety-critical collectors (process lifecycle, network socket tracking, physical USB events)
// MUST NOT implement this interface and MUST NOT be suspended during elevated host pressure.
type AdaptableCollector interface {
	SetResourceState(state HostResourceState)
}

// AdaptationManager coordinates host resource state transitions and propagates
// adaptation directives to all registered non-critical collectors.
//
// Concurrency & Ordering Guarantee:
// All state updates (OnTransition) and initial collector state initializations (Register)
// are strictly serialized via dispatchMu. This eliminates state-ordering races where a
// late-completing Register could otherwise deliver a stale NORMAL state to a collector
// after an EMERGENCY transition has already executed.
//
// Read access to CurrentState() uses a fine-grained RWMutex (stateMu) to remain non-blocking.
type AdaptationManager struct {
	stateMu    sync.RWMutex
	dispatchMu sync.Mutex
	state      HostResourceState
	seq        uint64
	collectors []AdaptableCollector
}

// NewAdaptationManager creates an AdaptationManager initialized to StateNormal.
func NewAdaptationManager() *AdaptationManager {
	return &AdaptationManager{
		state: StateNormal,
	}
}

// Register registers an adaptable non-critical collector. If the manager is already
// in an elevated resource state, the collector is immediately notified of that state.
// Serialized via dispatchMu to guarantee atomic state inspection and delivery.
func (m *AdaptationManager) Register(c AdaptableCollector) {
	if c == nil {
		return
	}
	m.dispatchMu.Lock()
	defer m.dispatchMu.Unlock()

	m.stateMu.Lock()
	for _, existing := range m.collectors {
		if existing == c {
			m.stateMu.Unlock()
			return
		}
	}
	m.collectors = append(m.collectors, c)
	currentState := m.state
	m.stateMu.Unlock()

	c.SetResourceState(currentState)
}

// OnTransition propagates a governor transition to all registered non-critical collectors.
// Serialized via dispatchMu to ensure all collectors receive transitions in strict monotonic sequence.
func (m *AdaptationManager) OnTransition(tr Transition) {
	m.dispatchMu.Lock()
	defer m.dispatchMu.Unlock()

	m.stateMu.Lock()
	m.state = tr.NewState
	m.seq++
	cols := make([]AdaptableCollector, len(m.collectors))
	copy(cols, m.collectors)
	m.stateMu.Unlock()

	for _, c := range cols {
		c.SetResourceState(tr.NewState)
	}
}

// CurrentState returns the current resource state tracked by the manager.
func (m *AdaptationManager) CurrentState() HostResourceState {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.state
}

// TransitionSequence returns the monotonic count of applied transitions.
func (m *AdaptationManager) TransitionSequence() uint64 {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.seq
}
