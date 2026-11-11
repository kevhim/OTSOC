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
// It is fully thread-safe, synchronous, and non-blocking.
type AdaptationManager struct {
	mu         sync.RWMutex
	state      HostResourceState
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
func (m *AdaptationManager) Register(c AdaptableCollector) {
	if c == nil {
		return
	}
	m.mu.Lock()
	currentState := m.state
	m.collectors = append(m.collectors, c)
	m.mu.Unlock()

	c.SetResourceState(currentState)
}

// OnTransition propagates a governor transition to all registered non-critical collectors.
func (m *AdaptationManager) OnTransition(tr Transition) {
	m.mu.Lock()
	m.state = tr.NewState
	cols := make([]AdaptableCollector, len(m.collectors))
	copy(cols, m.collectors)
	m.mu.Unlock()

	for _, c := range cols {
		c.SetResourceState(tr.NewState)
	}
}

// CurrentState returns the current resource state tracked by the manager.
func (m *AdaptationManager) CurrentState() HostResourceState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state
}
