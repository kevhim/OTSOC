package health

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const (
	SignalTypeHeartbeat                  = "heartbeat"
	SignalTypeStorageNormal              = "storage_normal"
	SignalTypeStoragePruning             = "storage_pressure_pruning"
	SignalTypeStorageRecovered           = "storage_recovered"
	SignalTypeStorageEmergency           = "storage_emergency"
	SignalTypeStorageRejected            = "storage_rejected_before_commit"
	SignalTypeStorageEvidenceLoss        = "storage_evidence_loss"
	SignalTypeStorageAttributionDegraded = "storage_attribution_degraded"
	SignalTypeStorageEvidenceRefsSat     = "storage_evidence_refs_saturated"
	SignalTypeStoragePrefixBlocked       = "storage_sequence_prefix_blocked"
	SignalTypeStoragePrefixRecovered     = "storage_sequence_prefix_recovered"
	SignalTypeCPUCapacityUnverified      = "cpu_capacity_unverified"
	SignalTypeStorageReadiness           = "governor_storage_readiness"

	StorageStateNormal              = "NORMAL"
	StorageStatePruning             = "PRUNING"
	StorageStateRecovered           = "RECOVERED"
	StorageStateEmergency           = "EMERGENCY"
	StorageStateRejected            = "REJECTED_BEFORE_COMMIT"
	StorageStateEvidenceLoss        = "EVIDENCE_LOSS"
	StorageStateAttributionDegraded = "ATTRIBUTION_DEGRADED"
	StorageStateEvidenceRefsSat     = "EVIDENCE_REFS_SATURATED"
	StorageStatePrefixBlocked       = "SEQUENCE_PREFIX_BLOCKED"
	StorageStatePrefixRecovered     = "SEQUENCE_PREFIX_RECOVERED"

	CPUStateCapacityUnverified       = "CPU_CAPACITY_UNVERIFIED"
	CPUStateCapacityVerified         = "CPU_CAPACITY_VERIFIED"
	StorageReadinessHealthy          = "HEALTHY_EVALUATED"
	StorageReadinessUnconfigured     = "UNCONFIGURED"
	StorageReadinessUnavailable      = "UNAVAILABLE"
	StorageReadinessMalformed        = "MALFORMED_METADATA"
	StorageReadinessMeasurementError = "MEASUREMENT_ERROR"
)

var (
	// ErrHealthChannelFull indicates non-blocking delivery failed because the health channel buffer is full.
	ErrHealthChannelFull = errors.New("health notification channel full")
	// ErrHealthSinkUnavailable indicates the health manager has no configured destination channel.
	ErrHealthSinkUnavailable = errors.New("health notification sink unavailable")
)

// Signal represents an internal health/lifecycle event in the edge agent.
// Heartbeat signals continue to carry Type and OccurredAt; storage pressure signals
// additionally populate State, Message, and bounded diagnostic Metadata.
type Signal struct {
	Type       string
	State      string
	Message    string
	OccurredAt time.Time
	Metadata   map[string]interface{}
}

// Notifier delivers health signals without blocking or writing back into SQLite.
type Notifier interface {
	Notify(sig *Signal) error
}

type Manager struct {
	deviceID         string
	tenantID         string
	siteID           string
	out              chan<- *Signal
	deliveryFailures atomic.Uint64
	suppressedLogs   atomic.Uint64
	failMu           sync.Mutex
	loggedFailKeys   map[string]bool
}

func NewManager(deviceID, tenantID, siteID string, out chan<- *Signal) *Manager {
	return &Manager{
		deviceID: deviceID,
		tenantID: tenantID,
		siteID:   siteID,
		out:      out,
	}
}

func (m *Manager) Start(ctx context.Context) error {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	// In Phase 2A, we just emit a single startup heartbeat immediately,
	// then every 60s.
	m.emitHeartbeat(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			m.emitHeartbeat(ctx)
		}
	}
}

func (m *Manager) emitHeartbeat(ctx context.Context) {
	if m.out == nil {
		return
	}
	sig := &Signal{
		Type:       SignalTypeHeartbeat,
		OccurredAt: time.Now().UTC(),
	}
	select {
	case m.out <- sig:
	case <-ctx.Done():
	}
}

// Notify dispatches a health signal without blocking or performing database operations.
// If the sink channel is full or unavailable, it increments DeliveryFailures, deduplicates
// consecutive identical error log lines, and returns an explicit error so failures are never silent.
func (m *Manager) Notify(sig *Signal) error {
	if sig == nil {
		return fmt.Errorf("nil health signal")
	}
	if m == nil || m.out == nil {
		if m != nil {
			m.deliveryFailures.Add(1)
			m.logDeliveryErrorOnce(sig.Type+"|"+sig.State+"|sink",
				"ERROR: [Health Manager] Cannot deliver health signal (Type=%s, State=%s): %v",
				sig.Type, sig.State, ErrHealthSinkUnavailable)
		}
		return ErrHealthSinkUnavailable
	}
	if sig.OccurredAt.IsZero() {
		sig.OccurredAt = time.Now().UTC()
	}

	select {
	case m.out <- sig:
		m.failMu.Lock()
		delete(m.loggedFailKeys, sig.Type+"|"+sig.State+"|full")
		m.failMu.Unlock()
		return nil
	default:
		m.deliveryFailures.Add(1)
		m.logDeliveryErrorOnce(sig.Type+"|"+sig.State+"|full",
			"ERROR: [Health Manager] Failed to deliver health signal (Type=%s, State=%s): %v (subsequent identical failures suppressed from logs)",
			sig.Type, sig.State, ErrHealthChannelFull)
		return fmt.Errorf("%w: type=%s state=%s", ErrHealthChannelFull, sig.Type, sig.State)
	}
}

func (m *Manager) logDeliveryErrorOnce(key, format string, args ...interface{}) {
	m.failMu.Lock()
	if m.loggedFailKeys == nil {
		m.loggedFailKeys = make(map[string]bool, 8)
	}
	shouldLog := !m.loggedFailKeys[key]
	if shouldLog {
		m.loggedFailKeys[key] = true
	}
	m.failMu.Unlock()
	if shouldLog {
		log.Printf(format, args...)
	} else {
		m.suppressedLogs.Add(1)
	}
}

// DeliveryFailures returns the count of failed non-blocking health signal deliveries.
func (m *Manager) DeliveryFailures() uint64 {
	return m.deliveryFailures.Load()
}

// SuppressedFailureLogs returns the count of duplicate failure log lines suppressed while failing identically.
func (m *Manager) SuppressedFailureLogs() uint64 {
	return m.suppressedLogs.Load()
}

func (m *Manager) DeviceID() string {
	return m.deviceID
}

func (m *Manager) Stop() error {
	return nil
}
