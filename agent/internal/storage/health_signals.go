package storage

import (
	"log"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/agent/internal/health"
)

// storageHealthTracker deduplicates state transitions, prevents log flooding on persistently
// full channels, tracks delivery failures explicitly, retains bounded pending state across
// transient delivery errors or startup before notifier attachment, and guarantees health callbacks
// execute strictly outside SQLite locks.
type storageHealthTracker struct {
	mu                         sync.Mutex
	notifier                   health.Notifier
	currentState               string
	deliveredState             string
	rejectedAlerted            bool
	rejectedPending            bool
	attributionDegradedAlerted bool
	evidenceRefsSatAlerted     bool
	prefixBlockedAlerted       bool
	lastEvidenceLossTotal      int64

	pendingTransition          *health.Signal
	pendingRejected            *health.Signal
	pendingEvidenceLoss        *health.Signal
	pendingAttributionDegraded *health.Signal
	pendingEvidenceRefsSat     *health.Signal
	pendingPrefixBlocked       *health.Signal

	loggedFailureKeys     map[string]bool
	deliveryFailures      atomic.Uint64
	suppressedFailureLogs atomic.Uint64
	lastDeliveryError     string
}

func newStorageHealthTracker() *storageHealthTracker {
	return &storageHealthTracker{
		currentState:      health.StorageStateNormal,
		loggedFailureKeys: make(map[string]bool, 8),
	}
}

func (t *storageHealthTracker) setNotifier(n health.Notifier) {
	t.mu.Lock()
	t.notifier = n
	t.mu.Unlock()
	if n != nil {
		t.flushPending()
	}
}

func (t *storageHealthTracker) state() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.currentState
}

func (t *storageHealthTracker) deliveryFailuresCount() uint64 {
	return t.deliveryFailures.Load()
}

func (t *storageHealthTracker) suppressedFailureLogsCount() uint64 {
	return t.suppressedFailureLogs.Load()
}

func (t *storageHealthTracker) lastError() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastDeliveryError
}

func cloneSignal(sig health.Signal) *health.Signal {
	cp := &health.Signal{
		Type:       sig.Type,
		State:      sig.State,
		Message:    sig.Message,
		OccurredAt: sig.OccurredAt,
	}
	if cp.OccurredAt.IsZero() {
		cp.OccurredAt = time.Now().UTC()
	}
	if len(sig.Metadata) > 0 {
		cp.Metadata = make(map[string]interface{}, len(sig.Metadata))
		for k, v := range sig.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// setPersistedStartupState restores durable pressure and saturation flags on Init() and queues
// startup signals delivered either at Init() exit (if notifier is already wired) or upon SetHealthNotifier().
func (t *storageHealthTracker) setPersistedStartupState(persistedState string, evLossInit int64, attrDegradedInit, devLostInit, evRefsSatInit bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.lastEvidenceLossTotal = evLossInit
	switch persistedState {
	case health.StorageStatePruning:
		t.currentState = health.StorageStatePruning
		t.deliveredState = ""
		t.pendingTransition = cloneSignal(health.Signal{
			Type:       health.SignalTypeStoragePruning,
			State:      health.StorageStatePruning,
			Message:    "startup detected persisted PRUNING storage pressure state",
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"startup_persisted": true,
				"persisted_state":   persistedState,
			},
		})
	case health.StorageStateEmergency:
		t.currentState = health.StorageStateEmergency
		t.deliveredState = ""
		t.pendingTransition = cloneSignal(health.Signal{
			Type:       health.SignalTypeStorageEmergency,
			State:      health.StorageStateEmergency,
			Message:    "startup detected persisted EMERGENCY storage pressure state",
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"startup_persisted": true,
				"persisted_state":   persistedState,
			},
		})
	default:
		t.currentState = health.StorageStateNormal
		t.deliveredState = ""
		t.pendingTransition = nil
	}

	if attrDegradedInit {
		msg := "startup detected degraded telemetry-loss attribution (overflow active)"
		if devLostInit {
			msg = "startup detected degraded telemetry-loss device and tenant/source attribution (global overflow active)"
		}
		t.attributionDegradedAlerted = false
		t.pendingAttributionDegraded = cloneSignal(health.Signal{
			Type:       health.SignalTypeStorageAttributionDegraded,
			State:      health.StorageStateAttributionDegraded,
			Message:    msg,
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"startup_persisted":       true,
				"attribution_degraded":    true,
				"device_attribution_lost": devLostInit,
			},
		})
	} else {
		t.attributionDegradedAlerted = false
		t.pendingAttributionDegraded = nil
	}

	if evRefsSatInit {
		t.evidenceRefsSatAlerted = false
		t.pendingEvidenceRefsSat = cloneSignal(health.Signal{
			Type:       health.SignalTypeStorageEvidenceRefsSat,
			State:      health.StorageStateEvidenceRefsSat,
			Message:    "startup detected saturated finding-evidence reference history (terminal refs compacted)",
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"startup_persisted":       true,
				"evidence_refs_saturated": true,
			},
		})
	} else {
		t.evidenceRefsSatAlerted = false
		t.pendingEvidenceRefsSat = nil
	}
}

func (t *storageHealthTracker) setPersistedPrefixBlocked(sig *health.Signal) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prefixBlockedAlerted = false
	if sig != nil && sig.State == health.StorageStatePrefixBlocked {
		t.pendingPrefixBlocked = cloneSignal(*sig)
	} else {
		t.pendingPrefixBlocked = nil
	}
}

func (t *storageHealthTracker) isPrefixBlocked() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.prefixBlockedAlerted || t.pendingPrefixBlocked != nil
}

func (t *storageHealthTracker) flushPending() {
	t.dispatch(nil)
}

// dispatch merges new candidate signals with any bounded pending state retries and delivers outside all locks.
func (t *storageHealthTracker) dispatch(candidates []health.Signal) {
	t.mu.Lock()
	var queue []health.Signal

	for _, cand := range candidates {
		if cand.OccurredAt.IsZero() {
			cand.OccurredAt = time.Now().UTC()
		}
		switch cand.State {
		case health.StorageStatePruning, health.StorageStateEmergency:
			t.currentState = cand.State
			if t.deliveredState != cand.State {
				t.pendingTransition = cloneSignal(cand)
			} else if t.pendingTransition != nil && t.pendingTransition.State == health.StorageStateRecovered {
				// If a stale RECOVERED retry never went out before re-entering PRUNING/EMERGENCY, keep latest state.
				t.pendingTransition = cloneSignal(cand)
			}
		case health.StorageStateRecovered, health.StorageStateNormal:
			wasActiveDegraded := (t.currentState == health.StorageStatePruning ||
				t.currentState == health.StorageStateEmergency ||
				t.deliveredState == health.StorageStatePruning ||
				t.deliveredState == health.StorageStateEmergency)
			t.currentState = health.StorageStateNormal
			t.rejectedAlerted = false
			t.rejectedPending = false
			t.pendingRejected = nil
			if cand.State == health.StorageStateRecovered && wasActiveDegraded {
				t.pendingTransition = cloneSignal(cand)
			} else if cand.State == health.StorageStateNormal {
				t.pendingTransition = nil
			}
		case health.StorageStateRejected:
			if !t.rejectedAlerted {
				t.rejectedPending = true
				t.pendingRejected = cloneSignal(cand)
			}
		case health.StorageStateEvidenceLoss:
			var evLossTotal int64
			if cand.Metadata != nil {
				switch v := cand.Metadata["evidence_loss_total"].(type) {
				case int64:
					evLossTotal = v
				case int:
					evLossTotal = int64(v)
				}
			}
			if evLossTotal > t.lastEvidenceLossTotal || evLossTotal == 0 {
				t.pendingEvidenceLoss = cloneSignal(cand)
			}
		case health.StorageStateAttributionDegraded:
			if !t.attributionDegradedAlerted {
				t.pendingAttributionDegraded = cloneSignal(cand)
			}
		case health.StorageStateEvidenceRefsSat:
			if !t.evidenceRefsSatAlerted {
				t.pendingEvidenceRefsSat = cloneSignal(cand)
			}
		case health.StorageStatePrefixBlocked:
			if !t.prefixBlockedAlerted {
				t.pendingPrefixBlocked = cloneSignal(cand)
			}
		case health.StorageStatePrefixRecovered:
			wasPrefixBlocked := t.prefixBlockedAlerted || t.pendingPrefixBlocked != nil
			t.prefixBlockedAlerted = false
			if wasPrefixBlocked {
				t.pendingPrefixBlocked = cloneSignal(cand)
			} else {
				t.pendingPrefixBlocked = nil
			}
		default:
			queue = append(queue, cand)
		}
	}

	if t.pendingTransition != nil {
		queue = append(queue, *t.pendingTransition)
	}
	if t.pendingRejected != nil {
		queue = append(queue, *t.pendingRejected)
	}
	if t.pendingEvidenceLoss != nil {
		queue = append(queue, *t.pendingEvidenceLoss)
	}
	if t.pendingAttributionDegraded != nil {
		queue = append(queue, *t.pendingAttributionDegraded)
	}
	if t.pendingEvidenceRefsSat != nil {
		queue = append(queue, *t.pendingEvidenceRefsSat)
	}
	if t.pendingPrefixBlocked != nil {
		queue = append(queue, *t.pendingPrefixBlocked)
	}
	n := t.notifier
	t.mu.Unlock()

	if n == nil || len(queue) == 0 {
		return
	}

	for i := range queue {
		sigCopy := cloneSignal(queue[i])
		err := n.Notify(sigCopy)

		t.mu.Lock()
		if err != nil {
			t.deliveryFailures.Add(1)
			t.lastDeliveryError = err.Error()
			if t.loggedFailureKeys == nil {
				t.loggedFailureKeys = make(map[string]bool, 8)
			}
			failKey := sigCopy.Type + "|" + sigCopy.State + "|" + err.Error()
			if !t.loggedFailureKeys[failKey] {
				t.loggedFailureKeys[failKey] = true
				log.Printf("ERROR: [SQLiteStorage Health] Failed to deliver %s (%s) signal: %v (subsequent identical failures will be counted without repeated log spam)",
					sigCopy.Type, sigCopy.State, err)
			} else {
				t.suppressedFailureLogs.Add(1)
			}
			t.mu.Unlock()
			continue
		}

		t.lastDeliveryError = ""
		sigPrefix := sigCopy.Type + "|" + sigCopy.State + "|"
		for k := range t.loggedFailureKeys {
			if len(k) >= len(sigPrefix) && k[:len(sigPrefix)] == sigPrefix {
				delete(t.loggedFailureKeys, k)
			}
		}
		switch sigCopy.State {
		case health.StorageStatePruning, health.StorageStateEmergency:
			t.deliveredState = sigCopy.State
			if t.pendingTransition != nil && t.pendingTransition.State == sigCopy.State {
				t.pendingTransition = nil
			}
		case health.StorageStateRecovered, health.StorageStateNormal:
			t.deliveredState = health.StorageStateNormal
			t.rejectedAlerted = false
			t.rejectedPending = false
			t.pendingRejected = nil
			if t.pendingTransition != nil && (t.pendingTransition.State == health.StorageStateRecovered || t.pendingTransition.State == health.StorageStateNormal) {
				t.pendingTransition = nil
			}
		case health.StorageStateRejected:
			t.rejectedAlerted = true
			t.rejectedPending = false
			t.pendingRejected = nil
		case health.StorageStateEvidenceLoss:
			var evLossTotal int64
			if sigCopy.Metadata != nil {
				switch v := sigCopy.Metadata["evidence_loss_total"].(type) {
				case int64:
					evLossTotal = v
				case int:
					evLossTotal = int64(v)
				}
			}
			if evLossTotal > t.lastEvidenceLossTotal {
				t.lastEvidenceLossTotal = evLossTotal
			}
			t.pendingEvidenceLoss = nil
		case health.StorageStateAttributionDegraded:
			t.attributionDegradedAlerted = true
			t.pendingAttributionDegraded = nil
		case health.StorageStateEvidenceRefsSat:
			t.evidenceRefsSatAlerted = true
			t.pendingEvidenceRefsSat = nil
		case health.StorageStatePrefixBlocked:
			t.prefixBlockedAlerted = true
			t.pendingPrefixBlocked = nil
		case health.StorageStatePrefixRecovered:
			t.prefixBlockedAlerted = false
			t.pendingPrefixBlocked = nil
		}
		t.mu.Unlock()
	}
}
