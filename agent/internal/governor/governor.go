package governor

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"redcyberfox/agent/internal/cgroup"
)

// Transition represents an observable state transition.
type Transition struct {
	PreviousState HostResourceState
	NewState      HostResourceState
	Reason        string
	ObservedAt    time.Time
	Signals       ResourceSignals
}

type NowFunc func() time.Time

// StorageEvaluationState classifies the current storage dimension readiness.
type StorageEvaluationState string

const (
	StorageStateHealthyEvaluated StorageEvaluationState = "HEALTHY_EVALUATED"
	StorageStateUnconfigured     StorageEvaluationState = "UNCONFIGURED"
	StorageStateUnavailable      StorageEvaluationState = "UNAVAILABLE"
	StorageStateMalformed        StorageEvaluationState = "MALFORMED_METADATA"
	StorageStateMeasurementError StorageEvaluationState = "MEASUREMENT_ERROR"
)

// DimensionEvalSummary reports which resource dimensions were evaluated during a step.
type DimensionEvalSummary struct {
	CPU     bool
	Memory  bool
	Queue   bool
	Storage bool
}

// DimensionSignals carries per-dimension inputs so CPU, Memory, Queue, and Storage
// can be evaluated independently when another dimension (such as unconfigured storage)
// is unavailable or unconfigured.
type DimensionSignals struct {
	CPUEvaluated         bool
	CPUFailSafeEmergency bool
	CPUFailReason        string
	CPUUtilization       float64
	CPUConfidence        cgroup.CapacityConfidence

	MemoryEvaluated bool
	MemoryRSSBytes  uint64

	StorageEvaluated     bool
	StoragePressure      float64
	StorageBlockRecovery bool

	QueueEvaluated  bool
	QueueSaturation float64

	NetworkState   NetworkState
	SummarySignals ResourceSignals
}

type Governor struct {
	mu                sync.RWMutex
	config            Config
	currentState      HostResourceState
	lastCPUState      HostResourceState
	lastMemState      HostResourceState
	lastStorageState  HostResourceState
	lastQueueState    HostResourceState
	recoveryStartTime time.Time
	nowFunc           NowFunc

	// onTransition is an optional callback fired synchronously upon state transition.
	// It must be bounded, non-blocking, and must not synchronously re-enter Evaluate.
	onTransition func(Transition)
}

func NewGovernor(cfg Config, now NowFunc, onTransition func(Transition)) (*Governor, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	return &Governor{
		config:           cfg,
		currentState:     StateNormal,
		lastCPUState:     StateNormal,
		lastMemState:     StateNormal,
		lastStorageState: StateNormal,
		lastQueueState:   StateNormal,
		nowFunc:          now,
		onTransition:     onTransition,
	}, nil
}

func validateConfig(c Config) error {
	if c.CPUSaverThreshold < 0 || c.CPUSaverThreshold > 100 {
		return errors.New("invalid CPUSaverThreshold")
	}
	if c.CPUEmergencyThreshold <= c.CPUSaverThreshold || c.CPUEmergencyThreshold > 100 {
		return errors.New("invalid CPUEmergencyThreshold")
	}
	if c.CPURecoveryMargin < 0 || c.CPURecoveryMargin >= c.CPUSaverThreshold {
		return errors.New("invalid CPURecoveryMargin")
	}

	if c.MemoryEmergencyBytes <= c.MemorySaverBytes {
		return errors.New("invalid Memory limits")
	}
	if c.MemoryRecoveryMarginBytes >= c.MemorySaverBytes {
		return errors.New("invalid MemoryRecoveryMarginBytes")
	}

	if c.StorageSaverRatio < 0 || c.StorageSaverRatio > 1 {
		return errors.New("invalid StorageSaverRatio")
	}
	if c.StorageEmergencyRatio <= c.StorageSaverRatio || c.StorageEmergencyRatio > 1 {
		return errors.New("invalid StorageEmergencyRatio")
	}
	if c.StorageRecoveryMarginRatio < 0 || c.StorageRecoveryMarginRatio >= c.StorageSaverRatio {
		return errors.New("invalid StorageRecoveryMarginRatio")
	}

	if c.QueueSaverRatio < 0 || c.QueueSaverRatio > 1 {
		return errors.New("invalid QueueSaverRatio")
	}
	if c.QueueEmergencyRatio <= c.QueueSaverRatio || c.QueueEmergencyRatio > 1 {
		return errors.New("invalid QueueEmergencyRatio")
	}
	if c.QueueRecoveryMarginRatio < 0 || c.QueueRecoveryMarginRatio >= c.QueueSaverRatio {
		return errors.New("invalid QueueRecoveryMarginRatio")
	}

	if c.RecoveryDuration <= 0 {
		return errors.New("invalid RecoveryDuration")
	}
	return nil
}

// CurrentState returns the current evaluated host resource state.
func (g *Governor) CurrentState() HostResourceState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.currentState
}

// RecoveryRemaining reports the remaining recovery dwell duration when the
// governor is elevated and healthy signals have already initiated recovery timing.
func (g *Governor) RecoveryRemaining() (time.Duration, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.currentState == StateNormal || g.recoveryStartTime.IsZero() {
		return 0, false
	}
	elapsed := g.nowFunc().Sub(g.recoveryStartTime)
	if elapsed >= g.config.RecoveryDuration {
		return 0, true
	}
	return g.config.RecoveryDuration - elapsed, true
}

// Evaluate takes fresh resource signals, updates internal state, and optionally emits transitions.
func (g *Governor) Evaluate(signals ResourceSignals) {
	g.mu.Lock()
	targetState, reason := g.computeTargetState(signals)
	tr, cb := g.applyTargetStateLocked(targetState, reason, g.nowFunc(), signals)
	g.mu.Unlock()

	if tr != nil && cb != nil {
		cb(*tr)
	}
}

// EvaluateDimensions evaluates each resource dimension independently using valid
// telemetry while preventing unavailable/unconfigured/malformed dimensions from
// disabling healthy dimensions or manufacturing NaN false emergencies.
func (g *Governor) EvaluateDimensions(dims DimensionSignals) {
	g.mu.Lock()
	targetState, reason := g.computeDimensionTargetState(dims)
	tr, cb := g.applyTargetStateLocked(targetState, reason, g.nowFunc(), dims.SummarySignals)
	g.mu.Unlock()

	if tr != nil && cb != nil {
		cb(*tr)
	}
}

func normalizeDimState(s HostResourceState) HostResourceState {
	if s == "" {
		return StateNormal
	}
	return s
}

func (g *Governor) applyTargetStateLocked(targetState HostResourceState, reason string, now time.Time, signals ResourceSignals) (*Transition, func(Transition)) {
	if stateSeverity(targetState) > stateSeverity(g.currentState) {
		// Immediate transition upwards
		return g.transitionLocked(targetState, reason, now, signals)
	} else if stateSeverity(targetState) < stateSeverity(g.currentState) {
		// Attempting to recover downwards
		if g.recoveryStartTime.IsZero() {
			g.recoveryStartTime = now
		} else if now.Sub(g.recoveryStartTime) >= g.config.RecoveryDuration {
			// Recovery condition met
			return g.transitionLocked(targetState, "Recovery duration met: "+reason, now, signals)
		}
	} else {
		// State is stable
		g.recoveryStartTime = time.Time{} // Reset recovery timer if we bump back up to current
	}
	return nil, nil
}

func (g *Governor) computeDimensionTargetState(dims DimensionSignals) (HostResourceState, string) {
	prevCPU := normalizeDimState(g.lastCPUState)
	prevMem := normalizeDimState(g.lastMemState)
	prevStorage := normalizeDimState(g.lastStorageState)
	prevQueue := normalizeDimState(g.lastQueueState)

	cpuState, cpuReason := StateNormal, "Healthy"
	if dims.CPUFailSafeEmergency {
		cpuState = StateEmergency
		if dims.CPUFailReason != "" {
			cpuReason = dims.CPUFailReason
		} else {
			cpuReason = "CPU sampling failure fail-safe"
		}
		g.lastCPUState = cpuState
	} else if dims.CPUEvaluated {
		if math.IsNaN(dims.CPUUtilization) || math.IsInf(dims.CPUUtilization, 0) || dims.CPUUtilization < 0 {
			cpuState = prevCPU
			cpuReason = "CPU held (invalid non-finite sample ignored)"
		} else {
			evalState, evalReason := evalFloat64(
				dims.CPUUtilization,
				g.config.CPUSaverThreshold,
				g.config.CPUEmergencyThreshold,
				g.config.CPURecoveryMargin,
				prevCPU,
				"CPU",
			)
			if (dims.CPUConfidence == cgroup.CapacityUnknown || dims.CPUConfidence == cgroup.CapacityEstimated) && stateSeverity(evalState) < stateSeverity(prevCPU) {
				cpuState = prevCPU
				cpuReason = fmt.Sprintf("CPU recovery held (%s denominator confidence)", dims.CPUConfidence)
			} else {
				cpuState = evalState
				cpuReason = evalReason
				g.lastCPUState = cpuState
			}
		}
	} else {
		cpuState = prevCPU
		cpuReason = "CPU held (sample unavailable)"
	}

	memState, memReason := StateNormal, "Healthy"
	if dims.MemoryEvaluated {
		memState, memReason = evalUint64(
			dims.MemoryRSSBytes,
			g.config.MemorySaverBytes,
			g.config.MemoryEmergencyBytes,
			g.config.MemoryRecoveryMarginBytes,
			prevMem,
			"Memory",
		)
		g.lastMemState = memState
	} else {
		memState = prevMem
		memReason = "Memory held (RSS unavailable)"
	}

	storageState, storageReason := StateNormal, "Healthy"
	if dims.StorageEvaluated {
		if math.IsNaN(dims.StoragePressure) || math.IsInf(dims.StoragePressure, 0) || dims.StoragePressure < 0 {
			storageState = prevStorage
			storageReason = "Storage held (invalid non-finite ratio ignored)"
		} else {
			clamped := dims.StoragePressure
			if clamped > 1.0 {
				clamped = 1.0
			}
			storageState, storageReason = evalFloat64(
				clamped,
				g.config.StorageSaverRatio,
				g.config.StorageEmergencyRatio,
				g.config.StorageRecoveryMarginRatio,
				prevStorage,
				"Storage",
			)
			g.lastStorageState = storageState
		}
	} else if dims.StorageBlockRecovery {
		storageState = prevStorage
		storageReason = "Storage recovery held (measurement unavailable/malformed/error)"
	} else {
		g.lastStorageState = StateNormal
	}

	queueState, queueReason := StateNormal, "Healthy"
	if dims.QueueEvaluated {
		if math.IsNaN(dims.QueueSaturation) || math.IsInf(dims.QueueSaturation, 0) || dims.QueueSaturation < 0 || dims.QueueSaturation > 1.0 {
			queueState = prevQueue
			queueReason = "Queue held (invalid saturation ignored)"
		} else {
			queueState, queueReason = evalFloat64(
				dims.QueueSaturation,
				g.config.QueueSaverRatio,
				g.config.QueueEmergencyRatio,
				g.config.QueueRecoveryMarginRatio,
				prevQueue,
				"Queue",
			)
			g.lastQueueState = queueState
		}
	} else {
		queueState = prevQueue
		queueReason = "Queue held (saturation unavailable)"
	}

	states := []struct {
		s HostResourceState
		r string
	}{
		{cpuState, cpuReason},
		{memState, memReason},
		{storageState, storageReason},
		{queueState, queueReason},
	}

	maxState := StateNormal
	maxReason := "Healthy"
	for _, st := range states {
		if stateSeverity(st.s) > stateSeverity(maxState) {
			maxState = st.s
			maxReason = st.r
		}
	}
	return maxState, maxReason
}

func stateSeverity(s HostResourceState) int {
	switch s {
	case StateNormal:
		return 0
	case StateResourceSaver:
		return 1
	case StateEmergency:
		return 2
	}
	return -1
}

func (g *Governor) transitionLocked(newState HostResourceState, reason string, now time.Time, sigs ResourceSignals) (*Transition, func(Transition)) {
	prev := g.currentState
	g.currentState = newState
	g.recoveryStartTime = time.Time{} // reset

	if g.onTransition == nil {
		return nil, nil
	}
	tr := Transition{
		PreviousState: prev,
		NewState:      newState,
		Reason:        reason,
		ObservedAt:    now,
		Signals:       sigs,
	}
	return &tr, g.onTransition
}

func validateSignals(s ResourceSignals) error {
	if math.IsNaN(s.CPUUtilizationPercent) || s.CPUUtilizationPercent < 0 {
		return errors.New("CPU utilization must be a valid non-negative number")
	}
	if math.IsNaN(s.StoragePressure) || s.StoragePressure < 0 || s.StoragePressure > 1 {
		return errors.New("StoragePressure must be in [0, 1]")
	}
	if math.IsNaN(s.QueueSaturation) || s.QueueSaturation < 0 || s.QueueSaturation > 1 {
		return errors.New("QueueSaturation must be in [0, 1]")
	}
	return nil
}

func (g *Governor) computeTargetState(signals ResourceSignals) (HostResourceState, string) {
	if err := validateSignals(signals); err != nil {
		return StateEmergency, "Invalid signal (fail-safe): " + err.Error()
	}

	// Evaluate each dimension with hysteresis
	cpuState, cpuReason := evalFloat64(signals.CPUUtilizationPercent, g.config.CPUSaverThreshold, g.config.CPUEmergencyThreshold, g.config.CPURecoveryMargin, g.currentState, "CPU")
	memState, memReason := evalUint64(signals.MemoryRSSBytes, g.config.MemorySaverBytes, g.config.MemoryEmergencyBytes, g.config.MemoryRecoveryMarginBytes, g.currentState, "Memory")
	storageState, storageReason := evalFloat64(signals.StoragePressure, g.config.StorageSaverRatio, g.config.StorageEmergencyRatio, g.config.StorageRecoveryMarginRatio, g.currentState, "Storage")
	queueState, queueReason := evalFloat64(signals.QueueSaturation, g.config.QueueSaverRatio, g.config.QueueEmergencyRatio, g.config.QueueRecoveryMarginRatio, g.currentState, "Queue")
	g.lastCPUState = cpuState
	g.lastMemState = memState
	g.lastStorageState = storageState
	g.lastQueueState = queueState

	// Find highest severity state among all signals
	states := []struct {
		s HostResourceState
		r string
	}{
		{cpuState, cpuReason},
		{memState, memReason},
		{storageState, storageReason},
		{queueState, queueReason},
	}

	maxState := StateNormal
	maxReason := "Healthy"

	for _, st := range states {
		if stateSeverity(st.s) > stateSeverity(maxState) {
			maxState = st.s
			maxReason = st.r
		}
	}

	// NOTE: Network status intentionally does NOT force HostResourceState to EMERGENCY.
	// We preserve P0/P1 locally and handle Store-and-Forward logically separate from host resources.

	return maxState, maxReason
}

func evalFloat64(val, saverThresh, emergThresh, margin float64, current HostResourceState, name string) (HostResourceState, string) {
	effEmerg := emergThresh
	effSaver := saverThresh

	if current == StateEmergency {
		effEmerg -= margin
	}
	if current == StateEmergency || current == StateResourceSaver {
		effSaver -= margin
	}

	if val >= effEmerg {
		return StateEmergency, fmt.Sprintf("%s exceeded emergency threshold", name)
	}
	if val >= effSaver {
		return StateResourceSaver, fmt.Sprintf("%s exceeded saver threshold", name)
	}
	return StateNormal, fmt.Sprintf("%s healthy", name)
}

func evalUint64(val, saverThresh, emergThresh, margin uint64, current HostResourceState, name string) (HostResourceState, string) {
	effEmerg := emergThresh
	effSaver := saverThresh

	if current == StateEmergency && effEmerg > margin {
		effEmerg -= margin
	}
	if (current == StateEmergency || current == StateResourceSaver) && effSaver > margin {
		effSaver -= margin
	}

	if val >= effEmerg {
		return StateEmergency, fmt.Sprintf("%s exceeded emergency threshold", name)
	}
	if val >= effSaver {
		return StateResourceSaver, fmt.Sprintf("%s exceeded saver threshold", name)
	}
	return StateNormal, fmt.Sprintf("%s healthy", name)
}
