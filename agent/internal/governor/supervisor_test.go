package governor

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/cgroup"
)

type scriptableProvider struct {
	mu      sync.Mutex
	cpuFn   func(ctx context.Context) (ValidFloat64, time.Time, error)
	memFn   func(ctx context.Context) (ValidUint64, time.Time, error)
	storeFn func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error)
	capFn   func() CPUCapacityMetadata
}

func (p *scriptableProvider) SampleCPU(ctx context.Context) (ValidFloat64, time.Time, error) {
	p.mu.Lock()
	fn := p.cpuFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ValidFloat64{Valid: true, Value: 10.0}, time.Now(), nil
}

func (p *scriptableProvider) SampleMemory(ctx context.Context) (ValidUint64, time.Time, error) {
	p.mu.Lock()
	fn := p.memFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ValidUint64{Valid: true, Value: 50 * 1024 * 1024}, time.Now(), nil
}

func (p *scriptableProvider) SampleStorage(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
	p.mu.Lock()
	fn := p.storeFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return ValidUint64{Valid: true, Value: 5 * 1024 * 1024}, ValidFloat64{Valid: true, Value: 128}, time.Now(), nil
}

func (p *scriptableProvider) LastCPUCapacity() CPUCapacityMetadata {
	p.mu.Lock()
	fn := p.capFn
	p.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return CPUCapacityMetadata{Confidence: cgroup.CapacityKnown, EffectiveCores: 2.0, Source: "cgroupv2_quota"}
}

func defaultProdTestConfig(recovery time.Duration) Config {
	return Config{
		CPUSaverThreshold:          80,
		CPUEmergencyThreshold:      90,
		CPURecoveryMargin:          5,
		MemorySaverBytes:           200 * 1024 * 1024,
		MemoryEmergencyBytes:       300 * 1024 * 1024,
		MemoryRecoveryMarginBytes:  10 * 1024 * 1024,
		StorageSaverRatio:          0.7,
		StorageEmergencyRatio:      0.9,
		StorageRecoveryMarginRatio: 0.05,
		QueueSaverRatio:            0.7,
		QueueEmergencyRatio:        0.9,
		QueueRecoveryMarginRatio:   0.05,
		RecoveryDuration:           recovery,
	}
}

func healthyRuntimeSigs() RuntimeSignals {
	return RuntimeSignals{
		QueueDepth:        ValidUint64{Valid: true, Value: 0},
		QueueCapacity:     ValidUint64{Valid: true, Value: 200},
		QueueOldestAgeSec: ValidFloat64{Valid: false},
		NetworkState:      NetworkUnknown,
	}
}

func TestCoordinator_CPUConfidencePropagation(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	var cpuVal atomic.Int64 // percent * 100
	cpuVal.Store(2000)
	var conf atomic.Value
	conf.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityKnown,
		EffectiveCores: 2.0,
		Source:         "cgroupv2_quota",
	})
	var returnNaN atomic.Bool
	var failCPU atomic.Bool

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			if failCPU.Load() {
				return ValidFloat64{}, now, errors.New("proc stat unreadable")
			}
			if returnNaN.Load() {
				return ValidFloat64{Valid: true, Value: math.NaN()}, now, nil
			}
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, now, nil
		},
		capFn: func() CPUCapacityMetadata {
			return conf.Load().(CPUCapacityMetadata)
		},
	}

	metrics := NewGovernorMetrics(clock)
	gov, err := NewGovernor(defaultProdTestConfig(30*time.Second), clock, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, clock)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Authoritative (CapacityKnown): propagates to StepResult & MetricsSnapshot
	res, stepErr := coord.Step(context.Background(), healthyRuntimeSigs())
	if !errors.Is(stepErr, ErrMissingStorageBudget) {
		t.Fatalf("expected ErrMissingStorageBudget diagnostics alongside independent eval, got %v", stepErr)
	}
	if res.CPUConfidence != cgroup.CapacityKnown || !res.CPUAuthoritative || res.CPUCapacityCores != 2.0 || res.CPUCapacitySource != "cgroupv2_quota" {
		t.Fatalf("unexpected authoritative metadata: %+v", res)
	}
	snap := metrics.Snapshot()
	if snap.CPUConfidence != cgroup.CapacityKnown || !snap.CPUAuthoritative || snap.CPUCapacityCores != 2.0 {
		t.Fatalf("unexpected metrics CPU confidence snapshot: %+v", snap)
	}

	// 2. Estimated (CapacityEstimated): conservative escalation & non-authoritative provenance
	conf.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityEstimated,
		EffectiveCores: 2.0,
		Source:         "gomaxprocs_runtime_estimated_fallback",
	})
	cpuVal.Store(9200)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.CPUConfidence != cgroup.CapacityEstimated || res.CPUAuthoritative {
		t.Fatalf("expected non-authoritative CapacityEstimated, got %+v", res)
	}
	if res.GovernorState != StateEmergency {
		t.Fatalf("expected StateEmergency on 92%% CPU under CapacityEstimated, got %s", res.GovernorState)
	}

	// 3. Unknown (CapacityUnknown): must hold existing elevation (block premature recovery)
	conf.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityUnknown,
		EffectiveCores: 16.0,
		Source:         "runtime_num_cpu_fallback",
	})
	cpuVal.Store(1200) // appears 12% on 16-core fallback
	now = now.Add(40 * time.Second)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.CPUConfidence != cgroup.CapacityUnknown || res.CPUAuthoritative {
		t.Fatalf("expected CapacityUnknown metadata, got %+v", res)
	}
	if res.GovernorState != StateEmergency {
		t.Fatalf("expected CapacityUnknown to hold StateEmergency recovery rather than clearing from unverified denominator, got %s", res.GovernorState)
	}

	// 4. Authoritative recovery once cgroup metadata recovers
	conf.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityKnown,
		EffectiveCores: 2.0,
		Source:         "cgroupv2_quota",
	})
	now = now.Add(5 * time.Second)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs()) // starts recovery clock
	now = now.Add(31 * time.Second)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateNormal {
		t.Fatalf("expected recovery to StateNormal once authoritative denominator restored, got %s", res.GovernorState)
	}

	// 5. Starting in NORMAL with CapacityUnknown or unexpected NaN must NOT emit false EMERGENCY
	returnNaN.Store(true)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateNormal {
		t.Fatalf("expected NaN sample under clean state not to trigger false emergency, got %s", res.GovernorState)
	}
	returnNaN.Store(false)

	// 6. Genuine SampleCPU runtime failure after init triggers fail-safe EMERGENCY
	failCPU.Store(true)
	res, stepErr = coord.Step(context.Background(), healthyRuntimeSigs())
	if stepErr == nil || res.GovernorState != StateEmergency {
		t.Fatalf("expected fail-safe StateEmergency on SampleCPU error after baseline, state=%s err=%v", res.GovernorState, stepErr)
	}
}

func TestCoordinator_FourStateStorageBlocked(t *testing.T) {
	now := time.Date(2026, 12, 9, 11, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	var cpuVal atomic.Int64
	cpuVal.Store(1500)
	var storFn atomic.Value
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: true, Value: 10 * 1024 * 1024}, ValidFloat64{Valid: true, Value: 0}, now, nil
	})

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, now, nil
		},
		storeFn: func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
			return storFn.Load().(func(context.Context) (ValidUint64, ValidFloat64, time.Time, error))(ctx)
		},
	}

	// Part A: State 1 - Unconfigured (StorageBudgetBytes == 0)
	govUnconf, _ := NewGovernor(defaultProdTestConfig(30*time.Second), clock, nil)
	coordUnconf, _ := NewCoordinator(prov, govUnconf, nil, CoordinatorConfig{StorageBudgetBytes: 0}, clock)
	cpuVal.Store(8500)
	resUnconf, errUnconf := coordUnconf.Step(context.Background(), healthyRuntimeSigs())
	if !errors.Is(errUnconf, ErrMissingStorageBudget) || !resUnconf.StorageBlocked || resUnconf.StorageState != StorageStateUnconfigured {
		t.Fatalf("expected StorageStateUnconfigured + ErrMissingStorageBudget, got state=%s err=%v", resUnconf.StorageState, errUnconf)
	}
	if resUnconf.GovernorState != StateResourceSaver {
		t.Fatalf("unconfigured storage must NOT disable CPU/Mem/Queue evaluation; expected RESOURCE-SAVER at 85%% CPU, got %s", resUnconf.GovernorState)
	}
	cpuVal.Store(1000)
	now = now.Add(1 * time.Second)
	_, _ = coordUnconf.Step(context.Background(), healthyRuntimeSigs())
	now = now.Add(31 * time.Second)
	resUnconf, _ = coordUnconf.Step(context.Background(), healthyRuntimeSigs())
	if resUnconf.GovernorState != StateNormal {
		t.Fatalf("expected CPU recovery to StateNormal when StorageBudgetBytes == 0, got %s", resUnconf.GovernorState)
	}

	// Part B: States 2, 3, 4 with configured budget (50 MiB)
	budget := uint64(50 * 1024 * 1024)
	govConf, _ := NewGovernor(defaultProdTestConfig(30*time.Second), clock, nil)
	coordConf, _ := NewCoordinator(prov, govConf, nil, CoordinatorConfig{StorageBudgetBytes: budget}, clock)

	// State 2: Unavailable (!Valid, nil err) -> no NaN emergency; CPU still governs independently
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: false}, ValidFloat64{Valid: false}, now, nil
	})
	res, err := coordConf.Step(context.Background(), healthyRuntimeSigs())
	if !errors.Is(err, ErrUnavailableStorage) || res.StorageState != StorageStateUnavailable || !res.StorageBlocked {
		t.Fatalf("expected StorageStateUnavailable, got state=%s err=%v", res.StorageState, err)
	}
	if res.GovernorState != StateNormal {
		t.Fatalf("unavailable storage must NOT cause false emergency from StateNormal, got %s", res.GovernorState)
	}

	// State 3: Malformed metadata (ErrMalformedStorageMetadata) -> no zero/NaN emergency
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{}, ValidFloat64{}, now, errors.Join(ErrMalformedStorageMetadata, errors.New("storage path is a directory"))
	})
	res, err = coordConf.Step(context.Background(), healthyRuntimeSigs())
	if !errors.Is(err, ErrMalformedStorageMetadata) || res.StorageState != StorageStateMalformed || !res.StorageBlocked {
		t.Fatalf("expected StorageStateMalformed, got state=%s err=%v", res.StorageState, err)
	}
	if res.GovernorState != StateNormal {
		t.Fatalf("malformed storage metadata must NOT fabricate NaN emergency from StateNormal, got %s", res.GovernorState)
	}

	// State 4: Runtime measurement error != ErrMalformedStorageMetadata
	runtimeErr := errors.New("stat transient i/o timeout")
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{}, ValidFloat64{}, now, runtimeErr
	})
	res, err = coordConf.Step(context.Background(), healthyRuntimeSigs())
	if !errors.Is(err, runtimeErr) || res.StorageState != StorageStateMeasurementError || !res.StorageBlocked {
		t.Fatalf("expected StorageStateMeasurementError, got state=%s err=%v", res.StorageState, err)
	}
	// Elevate storage first -> verify malformed/unavailable holds prior storage elevation cleanly
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: true, Value: 48 * 1024 * 1024}, ValidFloat64{Valid: true, Value: 0}, now, nil
	})
	res, _ = coordConf.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateEmergency || res.StorageState != StorageStateHealthyEvaluated {
		t.Fatalf("expected StateEmergency at 96%% storage usage, got state=%s storageState=%s", res.GovernorState, res.StorageState)
	}
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: false}, ValidFloat64{Valid: false}, now, nil
	})
	now = now.Add(40 * time.Second)
	res, _ = coordConf.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateEmergency {
		t.Fatalf("unavailable storage after storage elevation must block premature recovery, got %s", res.GovernorState)
	}
}

func newTestSupervisorHarness(
	t *testing.T,
	prov OSResourceProvider,
	supCfg SupervisorConfig,
	govRecovery time.Duration,
	sigsFn func() RuntimeSignals,
) (*Supervisor, *Governor, *GovernorMetrics, <-chan StepResult) {
	t.Helper()
	metrics := NewGovernorMetrics(time.Now)
	gov, err := NewGovernor(defaultProdTestConfig(govRecovery), time.Now, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Step(context.Background(), healthyRuntimeSigs()); err != nil && !errors.Is(err, ErrMissingStorageBudget) {
		t.Fatalf("initial baseline step failed: %v", err)
	}

	stepCh := make(chan StepResult, 64)
	supCfg.RuntimeSignalsFunc = func() RuntimeSignals {
		if sigsFn != nil {
			return sigsFn()
		}
		return healthyRuntimeSigs()
	}
	userOnStep := supCfg.OnStep
	supCfg.OnStep = func(res StepResult, err error) {
		if userOnStep != nil {
			userOnStep(res, err)
		}
		select {
		case stepCh <- res:
		default:
		}
	}

	sup, err := NewSupervisor(coord, supCfg)
	if err != nil {
		t.Fatal(err)
	}
	return sup, gov, metrics, stepCh
}

func TestSupervisor_CPUPressureEmptyQueueLatency(t *testing.T) {
	var cpuVal atomic.Int64
	cpuVal.Store(1000)

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, time.Now(), nil
		},
	}

	sup, gov, _, stepCh := newTestSupervisorHarness(t, prov, SupervisorConfig{
		NormalCooldown:          50 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      60 * time.Millisecond,
		RecoveryDuration:        40 * time.Millisecond,
	}, 40*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	// Empty queue + zero edge triggers -> apply CPU emergency pressure and measure detection latency.
	injectedAt := time.Now()
	cpuVal.Store(9500)

	deadline := time.After(2 * time.Second)
	var detectedAt time.Time
	for {
		select {
		case res := <-stepCh:
			if res.GovernorState == StateEmergency {
				detectedAt = time.Now()
				goto done
			}
		case <-deadline:
			t.Fatalf("timed out waiting for supervisor ceiling to detect CPU pressure with empty queue; state=%s", gov.CurrentState())
		}
	}
done:
	latency := detectedAt.Sub(injectedAt)
	stats := sup.Stats()
	t.Logf("CPU pressure w/ empty queue empirical detection latency: %v (ceiling=%v, beats=%d)", latency, 60*time.Millisecond, stats.SupervisoryBeats)
	if latency > 500*time.Millisecond || stats.SupervisoryBeats == 0 {
		t.Fatalf("unexpected detection latency or beat count: latency=%v beats=%d", latency, stats.SupervisoryBeats)
	}
}

func TestSupervisor_MemoryPressureEmptyQueueLatency(t *testing.T) {
	var rss atomic.Uint64
	rss.Store(50 * 1024 * 1024)

	prov := &scriptableProvider{
		memFn: func(ctx context.Context) (ValidUint64, time.Time, error) {
			return ValidUint64{Valid: true, Value: rss.Load()}, time.Now(), nil
		},
	}

	sup, gov, _, stepCh := newTestSupervisorHarness(t, prov, SupervisorConfig{
		NormalCooldown:          50 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      60 * time.Millisecond,
		RecoveryDuration:        40 * time.Millisecond,
	}, 40*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	injectedAt := time.Now()
	rss.Store(320 * 1024 * 1024) // > 300 MiB Emergency

	deadline := time.After(2 * time.Second)
	for {
		select {
		case res := <-stepCh:
			if res.GovernorState == StateEmergency {
				latency := time.Since(injectedAt)
				t.Logf("Memory RSS pressure w/ empty queue empirical detection latency: %v (ceiling=%v)", latency, 60*time.Millisecond)
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for RSS pressure detection with empty queue; state=%s", gov.CurrentState())
		}
	}
}

func TestSupervisor_StorageUnavailableAndMalformedUnderSupervisor(t *testing.T) {
	var storErr atomic.Value
	prov := &scriptableProvider{
		storeFn: func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
			if e, ok := storErr.Load().(error); ok && e != nil {
				return ValidUint64{}, ValidFloat64{}, time.Now(), e
			}
			return ValidUint64{Valid: false}, ValidFloat64{Valid: false}, time.Now(), nil
		},
	}

	metrics := NewGovernorMetrics(time.Now)
	gov, _ := NewGovernor(defaultProdTestConfig(40*time.Millisecond), time.Now, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	coord, _ := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 50 * 1024 * 1024}, time.Now)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs())

	var lastStates []StorageEvaluationState
	var mu sync.Mutex
	sup, err := NewSupervisor(coord, SupervisorConfig{
		NormalCooldown:          20 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      40 * time.Millisecond,
		RecoveryDuration:        30 * time.Millisecond,
		RuntimeSignalsFunc:      healthyRuntimeSigs,
		OnStep: func(res StepResult, _ error) {
			mu.Lock()
			lastStates = append(lastStates, res.StorageState)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	storErr.Store(errors.Join(ErrMalformedStorageMetadata, errors.New("corrupt sidecar")))
	time.Sleep(120 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if gov.CurrentState() != StateNormal || len(lastStates) == 0 {
		t.Fatalf("expected StateNormal and recorded malformed storage steps, state=%s steps=%v", gov.CurrentState(), lastStates)
	}
	if lastStates[len(lastStates)-1] != StorageStateMalformed {
		t.Fatalf("expected StorageStateMalformed, got %s", lastStates[len(lastStates)-1])
	}
}

func TestSupervisor_RecoveryAfterPressureDisappears(t *testing.T) {
	var cpuVal atomic.Int64
	cpuVal.Store(9400)

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, time.Now(), nil
		},
	}

	sup, gov, _, stepCh := newTestSupervisorHarness(t, prov, SupervisorConfig{
		NormalCooldown:          30 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      400 * time.Millisecond, // deliberately longer than RecoveryDuration
		RecoveryDuration:        40 * time.Millisecond,
	}, 40*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	sup.TryTrigger("initial_emergency", true)
	deadline := time.After(2 * time.Second)
	for gov.CurrentState() != StateEmergency {
		select {
		case <-stepCh:
		case <-deadline:
			t.Fatalf("never entered StateEmergency; state=%s", gov.CurrentState())
		}
	}

	// Drop pressure while leaving event queue empty; one-shot recovery timer must drive recovery.
	cpuVal.Store(1000)
	sup.TryTrigger("pressure_cleared", false)

	recoveredAt := make(chan time.Time, 1)
	go func() {
		dl := time.After(3 * time.Second)
		for {
			if gov.CurrentState() == StateNormal {
				recoveredAt <- time.Now()
				return
			}
			select {
			case <-stepCh:
			case <-dl:
				return
			}
		}
	}()

	select {
	case ts := <-recoveredAt:
		_ = ts
		if sup.Stats().RecoveryTimersFired == 0 {
			t.Fatalf("expected one-shot recovery timer to execute recovery, stats=%+v", sup.Stats())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for one-shot recovery timer back to StateNormal, state=%s stats=%+v", gov.CurrentState(), sup.Stats())
	}
}

func TestSupervisor_CoalescedNotifications(t *testing.T) {
	prov := &scriptableProvider{}
	sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
		NormalCooldown:          150 * time.Millisecond,
		EmergencyBypassCooldown: 40 * time.Millisecond,
		SupervisoryCeiling:      500 * time.Millisecond,
	}, 40*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	const totalAttempts = 5000
	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < totalAttempts/10; i++ {
				sup.TryTrigger("burst", false)
			}
		}()
	}
	wg.Wait()
	time.Sleep(40 * time.Millisecond)

	stats := sup.Stats()
	if stats.TriggerAttempts != totalAttempts {
		t.Fatalf("expected %d trigger attempts, got %d", totalAttempts, stats.TriggerAttempts)
	}
	if stats.Coalesced == 0 {
		t.Fatalf("expected non-zero coalesced burst count, stats=%+v", stats)
	}
	if stats.StepsExecuted > 5 {
		t.Fatalf("expected strictly bounded steps under cooldown/coalescing, got %d", stats.StepsExecuted)
	}
}

func TestSupervisor_SlowCollectorAndNoConcurrentStep(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var cpuVal atomic.Int64
	cpuVal.Store(9500)

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			inFlight.Add(-1)
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, time.Now(), nil
		},
	}

	metrics := NewGovernorMetrics(time.Now)
	var slowAdapt atomic.Int32
	adapt := NewAdaptationManager()
	adapt.Register(&mockAdaptCollector{delay: 10 * time.Millisecond, hits: &slowAdapt})

	gov, _ := NewGovernor(defaultProdTestConfig(50*time.Millisecond), time.Now, func(tr Transition) {
		metrics.RecordTransition(tr)
		adapt.OnTransition(tr)
	})
	coord, _ := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs())

	sup, err := NewSupervisor(coord, SupervisorConfig{
		NormalCooldown:          20 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      35 * time.Millisecond,
		RecoveryDuration:        40 * time.Millisecond,
		RuntimeSignalsFunc:      healthyRuntimeSigs,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		sup.TryTrigger("slow_collector_stress", i%2 == 0)
		time.Sleep(2 * time.Millisecond)
	}
	if err := sup.Stop(); err != nil {
		t.Fatal(err)
	}
	if maxInFlight.Load() > 1 {
		t.Fatalf("detected concurrent Coordinator.Step execution: maxInFlight=%d", maxInFlight.Load())
	}
	if slowAdapt.Load() == 0 {
		t.Fatal("expected slow collector adaptation notification to fire")
	}
}

type mockAdaptCollector struct {
	delay time.Duration
	hits  *atomic.Int32
}

func (m *mockAdaptCollector) SetResourceState(state HostResourceState) {
	time.Sleep(m.delay)
	m.hits.Add(1)
}

func TestSupervisor_ContextCancellationAndShutdownDuringActiveStep(t *testing.T) {
	// Subtest 1: parent context cancellation exits cleanly without goroutine leak.
	t.Run("context_cancellation_no_leak", func(t *testing.T) {
		baseline := runtime.NumGoroutine()
		prov := &scriptableProvider{}
		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          20 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      50 * time.Millisecond,
		}, 40*time.Millisecond, nil)

		ctx, cancel := context.WithCancel(context.Background())
		if err := sup.Start(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()

		deadline := time.Now().Add(2 * time.Second)
		for sup.Stats().Running && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if err := sup.Stop(); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		if after := runtime.NumGoroutine(); after > baseline+3 {
			t.Fatalf("potential goroutine leak after cancel/stop: before=%d after=%d", baseline, after)
		}
	})

	// Subtest 2: Stop() interrupts and joins an in-flight active Coordinator.Step() with zero post-stop steps.
	t.Run("shutdown_during_active_step", func(t *testing.T) {
		stepEntered := make(chan struct{})
		var postStopCalls atomic.Int32
		var stoppedFlag atomic.Bool

		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				if stoppedFlag.Load() {
					postStopCalls.Add(1)
				}
				select {
				case <-stepEntered:
				default:
					if postStopCalls.Load() == 0 {
						// Only block once after initial baseline step completes.
					}
				}
				return ValidFloat64{Valid: true, Value: 10.0}, time.Now(), nil
			},
		}

		// Use blocking on step 2 (first supervisor step) after baseline has run.
		var supStepNum atomic.Int32
		prov.cpuFn = func(ctx context.Context) (ValidFloat64, time.Time, error) {
			n := supStepNum.Add(1)
			if n == 2 {
				close(stepEntered)
				<-ctx.Done()
				return ValidFloat64{}, time.Time{}, ctx.Err()
			}
			if stoppedFlag.Load() {
				postStopCalls.Add(1)
			}
			return ValidFloat64{Valid: true, Value: 10.0}, time.Now(), nil
		}

		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          10 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      50 * time.Millisecond,
		}, 40*time.Millisecond, nil)

		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		sup.TryTrigger("enter_blocking_step", true)

		select {
		case <-stepEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for supervisor to enter active Step()")
		}

		if err := sup.Stop(); err != nil {
			t.Fatal(err)
		}
		stoppedFlag.Store(true)
		sup.TryTrigger("post_stop_must_ignore", true)
		time.Sleep(40 * time.Millisecond)

		if postStopCalls.Load() != 0 {
			t.Fatalf("observed %d Coordinator.Step provider calls after Stop() returned", postStopCalls.Load())
		}
	})
}

func TestSupervisor_RepeatedEmergencyBypassAndDeferredRetry(t *testing.T) {
	var cpuVal atomic.Int64
	cpuVal.Store(2000)
	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuVal.Load()) / 100.0}, time.Now(), nil
		},
	}

	sup, gov, _, stepCh := newTestSupervisorHarness(t, prov, SupervisorConfig{
		NormalCooldown:          5 * time.Second,
		EmergencyBypassCooldown: 40 * time.Millisecond,
		SupervisoryCeiling:      5 * time.Second,
		RecoveryDuration:        5 * time.Second,
	}, 5*time.Second, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	// 1. Trigger initial normal step at 20% CPU
	sup.TryTrigger("first_normal", false)
	select {
	case <-stepCh:
	case <-time.After(time.Second):
		t.Fatal("initial step did not run")
	}

	// 2. Immediately (< 40ms bypass cooldown) fire repeated urgent emergency bursts with CPU=95%
	cpuVal.Store(9500)
	for i := 0; i < 5; i++ {
		sup.TryTrigger("rapid_urgent", true)
		time.Sleep(2 * time.Millisecond)
	}

	deadline := time.After(2 * time.Second)
	for gov.CurrentState() != StateEmergency {
		select {
		case <-stepCh:
		case <-deadline:
			t.Fatalf("deferred urgent emergency bypass did not execute within timeout; stats=%+v", sup.Stats())
		}
	}
	stats := sup.Stats()
	if stats.UrgentDeferred == 0 || stats.UrgentBypasses == 0 {
		t.Fatalf("expected bounded deferred retry + bypass execution under rapid emergencies, got stats=%+v", stats)
	}
}

func TestSupervisor_DefaultTimingsAnd30sCeilingConfig(t *testing.T) {
	prov := &scriptableProvider{}
	gov, _ := NewGovernor(defaultProdTestConfig(30*time.Second), time.Now, nil)
	coord, _ := NewCoordinator(prov, gov, nil, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	sup, err := NewSupervisor(coord, SupervisorConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if sup.cfg.NormalCooldown != 10*time.Second {
		t.Fatalf("expected 10s NormalCooldown default, got %v", sup.cfg.NormalCooldown)
	}
	if sup.cfg.EmergencyBypassCooldown != 2*time.Second {
		t.Fatalf("expected 2s EmergencyBypassCooldown default, got %v", sup.cfg.EmergencyBypassCooldown)
	}
	if sup.cfg.SupervisoryCeiling != 30*time.Second {
		t.Fatalf("expected 30s SupervisoryCeiling default, got %v", sup.cfg.SupervisoryCeiling)
	}
	if sup.cfg.RecoveryDuration != 30*time.Second {
		t.Fatalf("expected 30s RecoveryDuration default, got %v", sup.cfg.RecoveryDuration)
	}
}

func BenchmarkSupervisor_SteadyStateOverhead(b *testing.B) {
	prov := &scriptableProvider{}
	gov, _ := NewGovernor(defaultProdTestConfig(30*time.Second), time.Now, nil)
	metrics := NewGovernorMetrics(time.Now)
	coord, _ := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs())

	sup, err := NewSupervisor(coord, SupervisorConfig{
		RuntimeSignalsFunc: healthyRuntimeSigs,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		b.Fatal(err)
	}
	defer sup.Stop()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sup.TryTrigger("steady_state_hint", false)
	}
	b.StopTimer()
}
