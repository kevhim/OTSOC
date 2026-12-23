package governor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sync"
	"time"

	"redcyberfox/agent/internal/cgroup"
	"redcyberfox/agent/internal/health"
)

var (
	ErrMissingStorageBudget = errors.New("storage budget is unconfigured or unresolved")
	ErrUnavailableStorage   = errors.New("storage footprint measurement unavailable")
	ErrInvalidQueueCapacity = errors.New("queue capacity must be greater than zero")
	ErrQueueDepthExceedsCap = errors.New("queue depth cannot exceed capacity")
	ErrUnavailableRSS       = errors.New("process memory RSS measurement unavailable")
)

// CoordinatorConfig configures the resource integration coordinator.
type CoordinatorConfig struct {
	// StorageBudgetBytes specifies the authoritative total persistence budget in bytes.
	// If 0, storage pressure calculation is blocked (unresolved).
	StorageBudgetBytes uint64
}

// RuntimeSignals provides the internal in-memory and connectivity telemetry
// gathered from agent runtime components (queues, network).
type RuntimeSignals struct {
	QueueDepth        ValidUint64
	QueueCapacity     ValidUint64
	QueueOldestAgeSec ValidFloat64
	NetworkState      NetworkState
}

// StepResult represents the outcome of a deterministic coordination step.
type StepResult struct {
	Ready               bool                      // false if initial baseline is still being established
	Evaluated           bool                      // true if governor evaluation was invoked
	Signals             ResourceSignals           // constructed signals snapshot
	GovernorState       HostResourceState         // state after evaluation
	StorageBlocked      bool                      // true if storage pressure could not be evaluated
	StorageState        StorageEvaluationState    // classification of storage readiness
	StorageEvaluated    bool                      // true if storage dimension was evaluated
	CPUConfidence       cgroup.CapacityConfidence // denominator confidence for Linux cgroup CPU resolution
	CPUAuthoritative    bool                      // true only when CPU denominator is authoritative/known
	CPUCapacityCores    float64                   // effective CPU denominator cores if known/estimated/unknown
	CPUCapacitySource   string                    // provenance source of resolved CPU denominator
	EvaluatedDimensions DimensionEvalSummary      // per-dimension evaluation summary
	Error               error                     // explicit error encountered during integration
}

// Coordinator deterministically wires OS telemetry, runtime queue state, and
// connectivity signals into the Governor and GovernorMetrics on demand.
// It executes synchronously and contains no background goroutines, tickers, or hidden polling.
type Coordinator struct {
	mu                     sync.Mutex
	provider               OSResourceProvider
	governor               *Governor
	metrics                *GovernorMetrics
	config                 CoordinatorConfig
	nowFunc                NowFunc
	cpuInitDone            bool
	healthNotifier         health.Notifier
	lastHealthCPUState     string
	lastHealthStorageState StorageEvaluationState
}

// SetHealthNotifier attaches an optional non-blocking health notifier used to
// report deduplicated CPU capacity confidence and storage readiness blind spots.
func (c *Coordinator) SetHealthNotifier(n health.Notifier) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if isNilHealthNotifier(n) {
		c.healthNotifier = nil
		return
	}
	c.healthNotifier = n
}

func isNilHealthNotifier(n health.Notifier) bool {
	if n == nil {
		return true
	}
	v := reflect.ValueOf(n)
	switch v.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan:
		return v.IsNil()
	}
	return false
}

// NewCoordinator creates a new deterministic integration coordinator.
func NewCoordinator(
	provider OSResourceProvider,
	gov *Governor,
	metrics *GovernorMetrics,
	cfg CoordinatorConfig,
	now NowFunc,
) (*Coordinator, error) {
	if provider == nil {
		return nil, errors.New("provider must not be nil")
	}
	if now == nil {
		now = time.Now
	}
	return &Coordinator{
		provider: provider,
		governor: gov,
		metrics:  metrics,
		config:   cfg,
		nowFunc:  now,
	}, nil
}

// CalculateStoragePressure computes the storage pressure ratio (0.0 to 1.0)
// from observed usedBytes against the authoritative configured budget.
// If budgetBytes is 0, it returns ErrMissingStorageBudget and an invalid measurement.
// It never invents a denominator, defaults to 50 MiB, or silently falls back to zero.
func CalculateStoragePressure(usedBytes ValidUint64, budgetBytes uint64) (ValidFloat64, error) {
	if budgetBytes == 0 {
		return ValidFloat64{Valid: false}, ErrMissingStorageBudget
	}
	if !usedBytes.Valid {
		return ValidFloat64{Valid: false}, nil
	}
	ratio := float64(usedBytes.Value) / float64(budgetBytes)
	if ratio > 1.0 {
		ratio = 1.0
	}
	return ValidFloat64{Valid: true, Value: ratio}, nil
}

// CalculateQueueSaturation computes queue saturation (0.0 to 1.0) from depth and capacity.
// If capacity is 0 or invalid, it returns ErrInvalidQueueCapacity and an invalid measurement.
// If depth exceeds capacity, it returns ErrQueueDepthExceedsCap and an invalid measurement.
func CalculateQueueSaturation(depth, capacity ValidUint64) (ValidFloat64, error) {
	if !capacity.Valid || capacity.Value == 0 {
		return ValidFloat64{Valid: false}, ErrInvalidQueueCapacity
	}
	if !depth.Valid {
		return ValidFloat64{Valid: false}, nil
	}
	if depth.Value > capacity.Value {
		return ValidFloat64{Valid: false}, ErrQueueDepthExceedsCap
	}
	return ValidFloat64{Valid: true, Value: float64(depth.Value) / float64(capacity.Value)}, nil
}

// Step performs one deterministic, on-demand integration step:
// 1. Checks context cancellation.
// 2. Samples OS telemetry from the provider.
// 3. Updates GovernorMetrics while preserving validity/presence semantics.
// 4. Manages CPU baseline establishment vs genuine subsequent failure.
// 5. Calculates storage pressure against the authoritative budget (blocked if 0).
// 6. Calculates queue saturation guarding invalid capacity.
// 7. Evaluates the Governor if baseline initialization is ready.
func (c *Coordinator) Step(ctx context.Context, runtimeSigs RuntimeSignals) (StepResult, error) {
	select {
	case <-ctx.Done():
		return StepResult{}, ctx.Err()
	default:
	}

	c.mu.Lock()

	var result StepResult
	var stepErr error

	// 1. Sample OS Provider
	rawCPU, _, cpuErr := c.provider.SampleCPU(ctx)
	rawMem, _, memErr := c.provider.SampleMemory(ctx)
	rawUsedBytes, rawWriteBytesSec, _, storageErr := c.provider.SampleStorage(ctx)

	// Guard against provider calls completing after context cancellation:
	// never mutate metrics or trigger spurious fail-safe emergencies during shutdown cancellation.
	if cancelErr := ctx.Err(); cancelErr != nil {
		result.Error = cancelErr
		if c.governor != nil {
			result.GovernorState = c.governor.CurrentState()
		}
		c.mu.Unlock()
		return result, cancelErr
	}

	// 2. Resolve CPU measurement validity (Requirement 1 & 2)
	var cpuMetric ValidFloat64
	var cpuVal float64 = math.NaN()
	var cpuWarmup bool
	var cpuFailSafe bool
	var cpuEvaluated bool

	if cpuErr != nil {
		// If SampleCPU returns an error, CPU metric must be unavailable regardless of Valid flag or value.
		// Never accept a CPU value when the provider returned an error.
		// Do not mark initialization complete merely because a failed call returned an invalid measurement.
		cpuMetric = ValidFloat64{Valid: false}
		cpuVal = math.NaN()
		if c.cpuInitDone {
			cpuFailSafe = true
		}
		stepErr = errors.Join(stepErr, cpuErr)
	} else if !c.cpuInitDone {
		// Only treat the initial unavailable, error-free CPU sample as expected baseline establishment.
		if !rawCPU.Valid {
			c.cpuInitDone = true
			cpuWarmup = true
			cpuMetric = ValidFloat64{Valid: false}
			cpuVal = math.NaN()
		} else if math.IsNaN(rawCPU.Value) || math.IsInf(rawCPU.Value, 0) || rawCPU.Value < 0 {
			c.cpuInitDone = true
			cpuMetric = ValidFloat64{Valid: false}
			cpuVal = math.NaN()
			stepErr = errors.Join(stepErr, errors.New("invalid non-finite or negative initial CPU measurement"))
		} else {
			// Provider was already primed with baseline error-free
			c.cpuInitDone = true
			cpuMetric = rawCPU
			cpuVal = rawCPU.Value
			cpuEvaluated = true
		}
	} else {
		// Already initialized: subsequent sample
		if !rawCPU.Valid {
			// Genuine subsequent failure (e.g. invalid measurement)
			cpuMetric = ValidFloat64{Valid: false}
			cpuVal = math.NaN()
			cpuFailSafe = true
			stepErr = errors.Join(stepErr, errors.New("CPU measurement became unavailable after initialization"))
		} else if math.IsNaN(rawCPU.Value) || math.IsInf(rawCPU.Value, 0) || rawCPU.Value < 0 {
			cpuMetric = ValidFloat64{Valid: false}
			cpuVal = math.NaN()
			stepErr = errors.Join(stepErr, errors.New("invalid non-finite or negative CPU measurement ignored"))
		} else {
			cpuMetric = rawCPU
			cpuVal = rawCPU.Value
			cpuEvaluated = true
		}
	}

	cpuCap := CPUCapacityMetadata{Confidence: cgroup.CapacityKnown}
	hasCapProv := false
	if capProv, ok := c.provider.(CPUCapacityProvider); ok {
		hasCapProv = true
		cpuCap = capProv.LastCPUCapacity()
		if cpuCap.Confidence == "" {
			cpuCap.Confidence = cgroup.CapacityUnknown
		}
	}
	result.CPUConfidence = cpuCap.Confidence
	result.CPUAuthoritative = cpuCap.Confidence == cgroup.CapacityKnown
	result.CPUCapacityCores = cpuCap.EffectiveCores
	result.CPUCapacitySource = cpuCap.Source

	// 3. Resolve Memory RSS measurement validity (Requirement 1 & 2)
	var memMetric ValidUint64
	var memVal uint64
	var memInvalid bool

	if memErr != nil {
		// If SampleMemory returns an error, RSS metric must be unavailable regardless of Valid flag or value.
		memMetric = ValidUint64{Valid: false}
		memInvalid = true
		stepErr = errors.Join(stepErr, memErr)
	} else if !rawMem.Valid {
		// Measurement unavailable error-free
		memMetric = ValidUint64{Valid: false}
		memInvalid = true
		stepErr = errors.Join(stepErr, ErrUnavailableRSS)
	} else {
		memMetric = rawMem
		memVal = rawMem.Value
	}

	// 4. Resolve Storage measurement validity & 4-state StorageBlocked classification (Design 3)
	var storageMetricUsed ValidUint64
	var storageMetricWrite ValidFloat64
	var storageVal float64 = math.NaN()
	var storageBlockRecovery bool
	var storageDiagErr error

	if storageErr != nil {
		// If SampleStorage returns an error, both storage-used and write-I/O-rate metrics must be unavailable.
		storageMetricUsed = ValidUint64{Valid: false}
		storageMetricWrite = ValidFloat64{Valid: false}
		stepErr = errors.Join(stepErr, storageErr)
	} else {
		storageMetricUsed = rawUsedBytes
		storageMetricWrite = rawWriteBytesSec
	}

	storagePressure, spErr := CalculateStoragePressure(storageMetricUsed, c.config.StorageBudgetBytes)
	switch {
	case c.config.StorageBudgetBytes == 0:
		result.StorageBlocked = true
		result.StorageState = StorageStateUnconfigured
		result.StorageEvaluated = false
		storageBlockRecovery = false
		storageVal = math.NaN()
		if spErr != nil {
			storageDiagErr = spErr
		} else {
			storageDiagErr = ErrMissingStorageBudget
		}
		stepErr = errors.Join(stepErr, storageDiagErr)
	case storageErr != nil && errors.Is(storageErr, ErrMalformedStorageMetadata):
		result.StorageBlocked = true
		result.StorageState = StorageStateMalformed
		result.StorageEvaluated = false
		storageBlockRecovery = true
		storageDiagErr = storageErr
		storageVal = math.NaN()
	case storageErr != nil:
		result.StorageBlocked = true
		result.StorageState = StorageStateMeasurementError
		result.StorageEvaluated = false
		storageBlockRecovery = true
		storageDiagErr = storageErr
		storageVal = math.NaN()
	case !storageMetricUsed.Valid || spErr != nil || !storagePressure.Valid || math.IsNaN(storagePressure.Value) || math.IsInf(storagePressure.Value, 0) || storagePressure.Value < 0:
		result.StorageBlocked = true
		result.StorageEvaluated = false
		storageBlockRecovery = true
		storageVal = math.NaN()
		if storagePressure.Valid && (math.IsNaN(storagePressure.Value) || math.IsInf(storagePressure.Value, 0) || storagePressure.Value < 0) {
			result.StorageState = StorageStateMalformed
			storageDiagErr = ErrMalformedStorageMetadata
			stepErr = errors.Join(stepErr, storageDiagErr)
		} else {
			result.StorageState = StorageStateUnavailable
			if spErr != nil {
				storageDiagErr = spErr
			} else {
				storageDiagErr = ErrUnavailableStorage
			}
			stepErr = errors.Join(stepErr, storageDiagErr)
		}
	default:
		result.StorageBlocked = false
		result.StorageState = StorageStateHealthyEvaluated
		result.StorageEvaluated = true
		storageVal = storagePressure.Value
	}

	// 5. Resolve Queue signals and calculate saturation
	queueDepthMetric := runtimeSigs.QueueDepth
	queueCapMetric := runtimeSigs.QueueCapacity
	queueAgeMetric := runtimeSigs.QueueOldestAgeSec

	var queueVal float64 = math.NaN()
	var queueEvaluated bool
	queueSat, qErr := CalculateQueueSaturation(queueDepthMetric, queueCapMetric)
	if qErr != nil {
		queueVal = math.NaN()
		stepErr = errors.Join(stepErr, qErr)
	} else if queueSat.Valid && !math.IsNaN(queueSat.Value) && !math.IsInf(queueSat.Value, 0) && queueSat.Value >= 0 && queueSat.Value <= 1 {
		queueVal = queueSat.Value
		queueEvaluated = true
	} else {
		queueVal = math.NaN()
	}

	// 6. Feed metrics from the exact same validated measurement results (Requirement 2)
	if c.metrics != nil {
		cpuGaugeMetric := cpuMetric
		if hasCapProv && cpuCap.Confidence == cgroup.CapacityUnknown {
			// Never expose an unknown-denominator CPU sample in MetricsSnapshot as a valid healthy percentage.
			cpuGaugeMetric = ValidFloat64{Valid: false}
		}
		if err := c.metrics.UpdateCPU(cpuGaugeMetric); err != nil {
			stepErr = errors.Join(stepErr, err)
		}
		c.metrics.UpdateCPUCapacity(cpuCap)
		c.metrics.UpdateMemory(memMetric)
		if err := c.metrics.UpdateDisk(storageMetricUsed, storageMetricWrite); err != nil {
			stepErr = errors.Join(stepErr, err)
		}
		c.metrics.UpdateStorageStatus(result.StorageState, result.StorageBlocked, storageDiagErr)
		if err := c.metrics.UpdateQueue(queueDepthMetric, queueCapMetric, queueAgeMetric); err != nil {
			stepErr = errors.Join(stepErr, err)
		}
	}

	// 7. Network State
	netState := runtimeSigs.NetworkState
	if netState == "" {
		netState = NetworkUnknown
	}

	// 8. Construct signals for governor evaluation from same validated measurements
	signals := ResourceSignals{
		CPUUtilizationPercent: cpuVal,
		MemoryRSSBytes:        memVal,
		StoragePressure:       storageVal,
		QueueSaturation:       queueVal,
		NetworkState:          netState,
	}

	result.Signals = signals
	result.Error = stepErr

	if c.governor != nil {
		result.GovernorState = c.governor.CurrentState()
	}

	notifier := c.healthNotifier
	pendingSignals := c.collectHealthSignalsLocked(notifier, hasCapProv, result, cpuCap, storageDiagErr)

	// Determine readiness and evaluation:
	// - cpuWarmup: not ready, wait for first baseline sample
	// - !c.cpuInitDone (CPU API failed during init): not ready, do not evaluate
	// - memInvalid: not ready, do not evaluate with fabricated 0 RSS (unless CPU failed post-init)
	if !cpuFailSafe && (cpuWarmup || !c.cpuInitDone || memInvalid) {
		result.Ready = false
		result.Evaluated = false
		c.mu.Unlock()
		emitHealthSignals(notifier, pendingSignals)
		return result, stepErr
	}

	result.Ready = true

	// Design 3: evaluate CPU, Memory, Queue independently even when StorageBlocked is true
	// (Unconfigured / Unavailable / Malformed / MeasurementError), never converting
	// missing storage into zero or NaN emergency conditions.
	dims := DimensionSignals{
		CPUEvaluated:         cpuEvaluated,
		CPUFailSafeEmergency: cpuFailSafe,
		CPUFailReason:        "CPU measurement failed after initialization",
		CPUUtilization:       cpuVal,
		CPUConfidence:        cpuCap.Confidence,
		MemoryEvaluated:      !memInvalid,
		MemoryRSSBytes:       memVal,
		StorageEvaluated:     result.StorageEvaluated,
		StoragePressure:      storageVal,
		StorageBlockRecovery: storageBlockRecovery,
		QueueEvaluated:       queueEvaluated,
		QueueSaturation:      queueVal,
		NetworkState:         netState,
		SummarySignals:       signals,
	}
	result.EvaluatedDimensions = DimensionEvalSummary{
		CPU:     cpuEvaluated || cpuFailSafe,
		Memory:  !memInvalid,
		Queue:   queueEvaluated,
		Storage: result.StorageEvaluated,
	}

	if c.governor != nil {
		c.governor.EvaluateDimensions(dims)
		result.Evaluated = true
		result.GovernorState = c.governor.CurrentState()
	}

	c.mu.Unlock()
	emitHealthSignals(notifier, pendingSignals)
	return result, stepErr
}

func (c *Coordinator) collectHealthSignalsLocked(
	notifier health.Notifier,
	hasCapProv bool,
	result StepResult,
	cpuCap CPUCapacityMetadata,
	storageErr error,
) []*health.Signal {
	if notifier == nil {
		return nil
	}
	now := c.nowFunc().UTC()
	var signals []*health.Signal

	if hasCapProv {
		desiredCPU := health.CPUStateCapacityVerified
		if cpuCap.Confidence != cgroup.CapacityKnown {
			desiredCPU = health.CPUStateCapacityUnverified
		}
		if desiredCPU != c.lastHealthCPUState {
			if desiredCPU == health.CPUStateCapacityUnverified || c.lastHealthCPUState == health.CPUStateCapacityUnverified {
				signals = append(signals, &health.Signal{
					Type:       health.SignalTypeCPUCapacityUnverified,
					State:      desiredCPU,
					Message:    fmt.Sprintf("CPU denominator confidence=%s source=%s effective_cores=%.3f", cpuCap.Confidence, cpuCap.Source, cpuCap.EffectiveCores),
					OccurredAt: now,
					Metadata: map[string]interface{}{
						"confidence":      string(cpuCap.Confidence),
						"effective_cores": cpuCap.EffectiveCores,
						"source":          cpuCap.Source,
					},
				})
			}
			c.lastHealthCPUState = desiredCPU
		}
	}

	if result.StorageState != "" && result.StorageState != c.lastHealthStorageState {
		emitStorage := result.StorageState != StorageStateHealthyEvaluated || c.lastHealthStorageState != ""
		c.lastHealthStorageState = result.StorageState
		if emitStorage {
			msg := fmt.Sprintf("governor storage readiness state=%s blocked=%v", result.StorageState, result.StorageBlocked)
			if storageErr != nil {
				msg = fmt.Sprintf("%s: %v", msg, storageErr)
			}
			signals = append(signals, &health.Signal{
				Type:       health.SignalTypeStorageReadiness,
				State:      string(result.StorageState),
				Message:    msg,
				OccurredAt: now,
				Metadata: map[string]interface{}{
					"storage_blocked":      result.StorageBlocked,
					"storage_budget_bytes": c.config.StorageBudgetBytes,
				},
			})
		}
	}

	return signals
}

func emitHealthSignals(notifier health.Notifier, signals []*health.Signal) {
	if notifier == nil {
		return
	}
	for _, sig := range signals {
		_ = notifier.Notify(sig)
	}
}
