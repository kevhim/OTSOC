package governor

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/cgroup"
	"redcyberfox/agent/internal/health"
)

type auditHealthRecorder struct {
	mu      sync.Mutex
	signals []health.Signal
}

func (r *auditHealthRecorder) Notify(sig *health.Signal) error {
	if sig == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.signals = append(r.signals, *sig)
	return nil
}

func (r *auditHealthRecorder) snapshot() []health.Signal {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]health.Signal, len(r.signals))
	copy(out, r.signals)
	return out
}

func (r *auditHealthRecorder) countTypeState(sigType, state string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.signals {
		if s.Type == sigType && s.State == state {
			n++
		}
	}
	return n
}

func TestAudit_CPUConfidenceRecoveryAndHealthSignals(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	var cpuPct atomic.Int64 // scaled *100
	cpuPct.Store(9400)
	var capMeta atomic.Value
	capMeta.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityKnown,
		EffectiveCores: 2.0,
		Source:         "cgroupv2_quota",
	})

	prov := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuPct.Load()) / 100.0}, now, nil
		},
		capFn: func() CPUCapacityMetadata {
			return capMeta.Load().(CPUCapacityMetadata)
		},
	}

	metrics := NewGovernorMetrics(clock)
	gov, err := NewGovernor(defaultProdTestConfig(30*time.Second), clock, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 50 * 1024 * 1024}, clock)
	if err != nil {
		t.Fatal(err)
	}

	var typedNilHealth *auditHealthRecorder
	coord.SetHealthNotifier(typedNilHealth) // must safely ignore typed nil without panic
	rec := &auditHealthRecorder{}
	coord.SetHealthNotifier(rec)

	// 1. Escalate to EMERGENCY under CapacityKnown
	res, err := coord.Step(context.Background(), healthyRuntimeSigs())
	if err != nil {
		t.Fatalf("unexpected step error under known confidence + healthy storage: %v", err)
	}
	if res.GovernorState != StateEmergency || !res.CPUAuthoritative {
		t.Fatalf("expected StateEmergency + authoritative CPU, got %+v", res)
	}

	// 2. Cgroup metadata becomes unavailable with validated GOMAXPROCS -> CapacityEstimated:
	//    MUST NOT permit unsafe premature recovery when CPU drops!
	capMeta.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityEstimated,
		EffectiveCores: 4.0,
		Source:         "gomaxprocs_runtime_estimated_fallback",
	})
	cpuPct.Store(1000)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	now = now.Add(40 * time.Second)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateEmergency {
		t.Fatalf("CapacityEstimated must prevent unsafe premature recovery from StateEmergency; got %s", res.GovernorState)
	}
	if rec.countTypeState(health.SignalTypeCPUCapacityUnverified, health.CPUStateCapacityUnverified) != 1 {
		t.Fatalf("expected 1 deduplicated CPU_CAPACITY_UNVERIFIED signal, got %+v", rec.snapshot())
	}

	// 3. CapacityUnknown MUST hide skewed raw CPU from MetricsSnapshot.AgentCPUPercent.Valid
	//    and hold existing elevation cleanly without clearing EMERGENCY or flooding health.
	capMeta.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityUnknown,
		EffectiveCores: 16.0,
		Source:         "runtime_num_cpu_fallback",
	})
	cpuPct.Store(628) // 6.28% skew under 16 cores
	now = now.Add(40 * time.Second)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateEmergency {
		t.Fatalf("expected CapacityUnknown to hold StateEmergency, got %s", res.GovernorState)
	}
	snapUnknown := metrics.Snapshot()
	if snapUnknown.AgentCPUPercent.Valid {
		t.Fatalf("unknown CPU capacity must NOT present skewed CPU%% as Valid=true in MetricsSnapshot: %+v", snapUnknown.AgentCPUPercent)
	}
	if snapUnknown.CPUConfidence != cgroup.CapacityUnknown || snapUnknown.CPUAuthoritative || !snapUnknown.TelemetryDegraded {
		t.Fatalf("expected unknown non-authoritative degraded metrics snapshot, got %+v", snapUnknown)
	}
	if rec.countTypeState(health.SignalTypeCPUCapacityUnverified, health.CPUStateCapacityUnverified) != 1 {
		t.Fatalf("expected deduplicated CPU_CAPACITY_UNVERIFIED count=1 across unverified states, got %+v", rec.snapshot())
	}

	// 4. Authoritative CapacityKnown restored -> emits CPU_CAPACITY_VERIFIED once and recovers normally.
	capMeta.Store(CPUCapacityMetadata{
		Confidence:     cgroup.CapacityKnown,
		EffectiveCores: 2.0,
		Source:         "cgroupv2_quota",
	})
	cpuPct.Store(800)
	now = now.Add(5 * time.Second)
	_, _ = coord.Step(context.Background(), healthyRuntimeSigs()) // starts recovery timer
	now = now.Add(31 * time.Second)
	res, _ = coord.Step(context.Background(), healthyRuntimeSigs())
	if res.GovernorState != StateNormal || !res.CPUAuthoritative {
		t.Fatalf("expected recovery to StateNormal once CapacityKnown restored, got %+v", res)
	}
	if rec.countTypeState(health.SignalTypeCPUCapacityUnverified, health.CPUStateCapacityVerified) != 1 {
		t.Fatalf("expected CPU_CAPACITY_VERIFIED signal once authoritative capacity returned, got %+v", rec.snapshot())
	}
	snapHealthy := metrics.Snapshot()
	if !snapHealthy.AgentCPUPercent.Valid || snapHealthy.TelemetryDegraded {
		t.Fatalf("expected valid CPU%% and TelemetryDegraded=false after recovery, got %+v", snapHealthy)
	}
}

func TestAudit_FourStateStorageHealthAndMetrics(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 30, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	var storFn atomic.Value
	prov := &scriptableProvider{
		storeFn: func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
			return storFn.Load().(func(context.Context) (ValidUint64, ValidFloat64, time.Time, error))(ctx)
		},
	}

	// 1. UNCONFIGURED (budget == 0)
	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: true, Value: 1024}, ValidFloat64{Valid: true, Value: 0}, now, nil
	})
	mUnconf := NewGovernorMetrics(clock)
	govUnconf, _ := NewGovernor(defaultProdTestConfig(30*time.Second), clock, nil)
	cUnconf, _ := NewCoordinator(prov, govUnconf, mUnconf, CoordinatorConfig{StorageBudgetBytes: 0}, clock)
	recUnconf := &auditHealthRecorder{}
	cUnconf.SetHealthNotifier(recUnconf)

	_, _ = cUnconf.Step(context.Background(), healthyRuntimeSigs())
	_, _ = cUnconf.Step(context.Background(), healthyRuntimeSigs())
	snap := mUnconf.Snapshot()
	if snap.StorageState != StorageStateUnconfigured || !snap.StorageBlocked || !snap.TelemetryDegraded {
		t.Fatalf("expected unconfigured degraded storage metrics, got %+v", snap)
	}
	if recUnconf.countTypeState(health.SignalTypeStorageReadiness, health.StorageReadinessUnconfigured) != 1 {
		t.Fatalf("expected single deduplicated UNCONFIGURED health signal, got %+v", recUnconf.snapshot())
	}

	// 2. UNAVAILABLE / MALFORMED_METADATA / MEASUREMENT_ERROR / HEALTHY_EVALUATED
	mConf := NewGovernorMetrics(clock)
	govConf, _ := NewGovernor(defaultProdTestConfig(30*time.Second), clock, nil)
	cConf, _ := NewCoordinator(prov, govConf, mConf, CoordinatorConfig{StorageBudgetBytes: 50 * 1024 * 1024}, clock)
	recConf := &auditHealthRecorder{}
	cConf.SetHealthNotifier(recConf)

	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: false}, ValidFloat64{Valid: false}, now, nil
	})
	_, _ = cConf.Step(context.Background(), healthyRuntimeSigs())
	if s := mConf.Snapshot(); s.StorageState != StorageStateUnavailable || !s.StorageBlocked || !s.TelemetryDegraded {
		t.Fatalf("unavailable storage must set TelemetryDegraded=true, got %+v", s)
	}

	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{}, ValidFloat64{}, now, errors.Join(ErrMalformedStorageMetadata, errors.New("corrupt header"))
	})
	_, _ = cConf.Step(context.Background(), healthyRuntimeSigs())
	if s := mConf.Snapshot(); s.StorageState != StorageStateMalformed || !s.StorageBlocked || !s.TelemetryDegraded {
		t.Fatalf("malformed storage must set TelemetryDegraded=true, got %+v", s)
	}

	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{}, ValidFloat64{}, now, errors.New("disk I/O timeout")
	})
	_, _ = cConf.Step(context.Background(), healthyRuntimeSigs())
	if s := mConf.Snapshot(); s.StorageState != StorageStateMeasurementError || !s.StorageBlocked || !s.TelemetryDegraded {
		t.Fatalf("measurement error storage must set TelemetryDegraded=true, got %+v", s)
	}

	storFn.Store(func(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
		return ValidUint64{Valid: true, Value: 5 * 1024 * 1024}, ValidFloat64{Valid: true, Value: 0}, now, nil
	})
	_, _ = cConf.Step(context.Background(), healthyRuntimeSigs())
	if s := mConf.Snapshot(); s.StorageState != StorageStateHealthyEvaluated || s.StorageBlocked || s.TelemetryDegraded {
		t.Fatalf("healthy storage must clear TelemetryDegraded, got %+v", s)
	}

	for _, st := range []string{
		health.StorageReadinessUnavailable,
		health.StorageReadinessMalformed,
		health.StorageReadinessMeasurementError,
		health.StorageReadinessHealthy,
	} {
		if recConf.countTypeState(health.SignalTypeStorageReadiness, st) != 1 {
			t.Fatalf("expected 1 health signal for storage state %s, got %+v", st, recConf.snapshot())
		}
	}
}

func TestAudit_ShutdownAndFaultInjectionSuite(t *testing.T) {
	t.Run("stop_while_idle_bounded", func(t *testing.T) {
		prov := &scriptableProvider{}
		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          10 * time.Second,
			EmergencyBypassCooldown: 2 * time.Second,
			SupervisoryCeiling:      30 * time.Second,
			RecoveryDuration:        30 * time.Second,
		}, 30*time.Second, nil)

		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := sup.Stop(); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		t.Logf("Idle Stop() completion time: %v", elapsed)
		if elapsed > 200*time.Millisecond {
			t.Fatalf("idle Stop() took too long: %v", elapsed)
		}
	})

	t.Run("repeated_stop_idempotent", func(t *testing.T) {
		sup, _, _, _ := newTestSupervisorHarness(t, &scriptableProvider{}, SupervisorConfig{}, 30*time.Second, nil)
		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			if err := sup.Stop(); err != nil {
				t.Fatalf("Stop #%d failed: %v", i+1, err)
			}
		}
	})

	t.Run("provider_blocked_waits_for_completion_protecting_storage", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var exited atomic.Bool
		var callNum atomic.Int32

		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				if callNum.Add(1) == 2 {
					close(entered)
					// Pathological provider ignores ctx.Done() until external release:
					// Stop() MUST still wait synchronously so storage.Close() never races SampleStorage().
					<-release
					exited.Store(true)
					return ValidFloat64{Valid: false}, time.Now(), errors.New("provider exited late")
				}
				return ValidFloat64{Valid: true, Value: 10.0}, time.Now(), nil
			},
		}
		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          5 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      5 * time.Second,
		}, 5*time.Second, nil)
		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		sup.TryTrigger("enter_blocked", true)
		<-entered

		stopReturned := make(chan struct{})
		go func() {
			_ = sup.Stop()
			close(stopReturned)
		}()

		select {
		case <-stopReturned:
			if !exited.Load() {
				t.Fatal("Stop() returned before blocked provider exited — would race Storage.Close()!")
			}
		case <-time.After(80 * time.Millisecond):
			// Expected: Stop() is cleanly waiting rather than detaching unsafe orphan goroutine.
		}

		close(release)
		select {
		case <-stopReturned:
			if !exited.Load() {
				t.Fatal("expected provider to finish before Stop() returned")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop() did not finish after blocked provider released")
		}
	})

	t.Run("provider_returning_after_cancel_no_metrics_mutation_or_leak", func(t *testing.T) {
		baselineGoroutines := runtime.NumGoroutine()
		entered := make(chan struct{})
		release := make(chan struct{})
		var callNum atomic.Int32

		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				if callNum.Add(1) == 2 {
					close(entered)
					<-ctx.Done()
					<-release
					return ValidFloat64{Valid: true, Value: 99.0}, time.Now(), nil
				}
				return ValidFloat64{Valid: true, Value: 15.0}, time.Now(), nil
			},
		}
		sup, gov, metrics, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          5 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      5 * time.Second,
		}, 5*time.Second, nil)
		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		sup.TryTrigger("late_return_after_cancel", true)
		<-entered

		done := make(chan struct{})
		go func() {
			_ = sup.Stop()
			close(done)
		}()
		time.Sleep(20 * time.Millisecond)
		close(release)
		<-done

		if gov.CurrentState() != StateNormal {
			t.Fatalf("late 99%% return after cancellation must not mutate state, got %s", gov.CurrentState())
		}
		snap := metrics.Snapshot()
		if snap.AgentCPUPercent.Value == 99.0 {
			t.Fatalf("late provider return after ctx cancellation polluted metrics: %+v", snap)
		}
		runtime.GC()
		if after := runtime.NumGoroutine(); after > baselineGoroutines+3 {
			t.Fatalf("goroutine leak after late-return shutdown: before=%d after=%d", baselineGoroutines, after)
		}
	})

	t.Run("producer_callbacks_and_network_hooks_after_stop", func(t *testing.T) {
		baselineGoroutines := runtime.NumGoroutine()
		sup, _, _, _ := newTestSupervisorHarness(t, &scriptableProvider{}, SupervisorConfig{}, 30*time.Second, nil)
		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := sup.Stop(); err != nil {
			t.Fatal(err)
		}

		// Simulate concurrent post-Stop producer, queue, and network callbacks
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					sup.TryTrigger("queue_edge", j%2 == 0)
					sup.TryTrigger("network_transition_OFFLINE", true)
					sup.TryTrigger("ingestion_batch", false)
				}
			}()
		}
		wg.Wait()
		if sup.Stats().StepsExecuted != 0 || sup.Stats().Running {
			t.Fatalf("post-stop callbacks must never execute steps or restart goroutines: stats=%+v", sup.Stats())
		}
		runtime.GC()
		if after := runtime.NumGoroutine(); after > baselineGoroutines+3 {
			t.Fatalf("goroutine leak from post-stop triggers: before=%d after=%d", baselineGoroutines, after)
		}
	})

	t.Run("stop_while_active_step_and_network_queue_churn", func(t *testing.T) {
		stepStarted := make(chan struct{})
		allowFinish := make(chan struct{})
		var callNum atomic.Int32
		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				if callNum.Add(1) == 2 {
					close(stepStarted)
					select {
					case <-ctx.Done():
					case <-allowFinish:
					}
					return ValidFloat64{Valid: true, Value: 15.0}, time.Now(), nil
				}
				return ValidFloat64{Valid: true, Value: 15.0}, time.Now(), nil
			},
		}
		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          5 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      5 * time.Second,
		}, 5*time.Second, nil)

		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		sup.TryTrigger("start_active_step", true)
		<-stepStarted

		// Simulate simultaneous network state flips and queue edge callbacks during Stop().
		var churnWg sync.WaitGroup
		churnWg.Add(1)
		go func() {
			defer churnWg.Done()
			for i := 0; i < 100; i++ {
				sup.TryTrigger("network_transition_OFFLINE", true)
				sup.TryTrigger("queue_edge", i%3 == 0)
				sup.TryTrigger("network_transition_ONLINE", false)
			}
		}()

		stopStart := time.Now()
		if err := sup.Stop(); err != nil {
			t.Fatal(err)
		}
		close(allowFinish)
		churnWg.Wait()
		t.Logf("Stop() during ctx-aware active Step + network/queue churn completed in %v", time.Since(stopStart))
	})
}

func TestAudit_SupervisorProcessResourceOverhead(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "overhead.db")
	if err := os.WriteFile(dbFile, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	prov, err := NewOSResourceProvider([]string{dbFile}, time.Now)
	if err != nil {
		// Create file first since windowsProvider/linuxProvider Stat() expects storage target for SampleStorage.
		t.Fatalf("unexpected provider init err: %v", err)
	}
	metrics := NewGovernorMetrics(time.Now)
	gov, _ := NewGovernor(defaultProdTestConfig(30*time.Second), time.Now, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	coord, _ := NewCoordinator(prov, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	// Prime CPU baseline
	_, _, _ = prov.SampleCPU(context.Background())

	sup, err := NewSupervisor(coord, SupervisorConfig{
		NormalCooldown:          10 * time.Second,
		EmergencyBypassCooldown: 2 * time.Second,
		SupervisoryCeiling:      30 * time.Second,
		RecoveryDuration:        30 * time.Second,
		RuntimeSignalsFunc:      healthyRuntimeSigs,
	})
	if err != nil {
		t.Fatal(err)
	}

	rssBefore, _, memErrBefore := prov.SampleMemory(context.Background())
	if memErrBefore != nil {
		t.Fatal(memErrBefore)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Measure real idle process CPU & RSS for 2s under production 10s/2s/30s timers
	idleWindow := 2 * time.Second
	_, _, _ = prov.SampleCPU(context.Background())
	time.Sleep(idleWindow)
	idleCPU, _, cpuErr := prov.SampleCPU(context.Background())
	rssIdle, _, _ := prov.SampleMemory(context.Background())
	if cpuErr != nil {
		t.Fatal(cpuErr)
	}

	// 2. Measure burst coalescing overhead (2,000 triggers in ~100ms + repeated urgent notifications)
	_, _, _ = prov.SampleCPU(context.Background())
	burstStart := time.Now()
	for i := 0; i < 1000; i++ {
		sup.TryTrigger("burst_normal", false)
		sup.TryTrigger("burst_urgent", i%10 == 0)
	}
	time.Sleep(100 * time.Millisecond)
	burstCPU, _, _ := prov.SampleCPU(context.Background())
	burstDur := time.Since(burstStart)
	rssAfter, _, _ := prov.SampleMemory(context.Background())

	if err := sup.Stop(); err != nil {
		t.Fatal(err)
	}

	// 3. Measure repeated emergency bypass & recovery timer behavior cleanly in bounded harness
	var cpuSim atomic.Int64
	cpuSim.Store(9500)
	simProv := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuSim.Load()) / 100.0}, time.Now(), nil
		},
	}
	simSup, simGov, _, stepCh := newTestSupervisorHarness(t, simProv, SupervisorConfig{
		NormalCooldown:          200 * time.Millisecond,
		EmergencyBypassCooldown: 20 * time.Millisecond,
		SupervisoryCeiling:      2 * time.Second,
		RecoveryDuration:        30 * time.Millisecond,
	}, 30*time.Millisecond, nil)
	simCtx, simCancel := context.WithCancel(context.Background())
	defer simCancel()
	if err := simSup.Start(simCtx); err != nil {
		t.Fatal(err)
	}
	emergStart := time.Now()
	simSup.TryTrigger("prime", false)
	<-stepCh
	for i := 0; i < 50; i++ {
		simSup.TryTrigger("repeat_emerg", true)
		time.Sleep(2 * time.Millisecond)
	}
	emergStats := simSup.Stats()
	// Clearing pressure does not itself produce a supervisor sample; trigger recovery explicitly.
	cpuSim.Store(1000)
	recStart := time.Now()
	simSup.TryTrigger("pressure_cleared", true)
	recDeadline := time.After(2 * time.Second)
	for simGov.CurrentState() != StateNormal {
		select {
		case <-stepCh:
		case <-recDeadline:
			_ = simSup.Stop()
			t.Fatalf("recovery timer overhead check timed out; stats=%+v", simSup.Stats())
		}
	}
	recDur := time.Since(recStart)
	recStats := simSup.Stats()
	if recStats.RecoveryTimersFired < 1 {
		_ = simSup.Stop()
		t.Fatalf("expected RecoveryTimersFired >= 1, got %+v", recStats)
	}
	_ = simSup.Stop()

	stats := sup.Stats()
	t.Logf("Supervisor Process Resource Overhead (%s/%s): idleWindow=%v idleCPU=%.3f%% (valid=%v) rssBefore=%dKiB rssIdle=%dKiB rssAfter=%dKiB burstDur=%v burstCPU=%.3f%% attempts=%d coalesced=%d steps=%d | repeatEmergWindow=%v urgentBypasses=%d urgentDeferred=%d | recoveryDur=%v recoveryTimersFired=%d",
		runtime.GOOS, runtime.GOARCH, idleWindow, idleCPU.Value, idleCPU.Valid,
		rssBefore.Value/1024, rssIdle.Value/1024, rssAfter.Value/1024,
		burstDur, burstCPU.Value, stats.TriggerAttempts, stats.Coalesced, stats.StepsExecuted,
		time.Since(emergStart)-recDur, emergStats.UrgentBypasses, emergStats.UrgentDeferred,
		recDur, recStats.RecoveryTimersFired)

	if stats.StepsExecuted > 1 {
		t.Fatalf("expected cooldown/coalescing to bound steps <= 1 during 2s idle + 100ms burst, got %d", stats.StepsExecuted)
	}
}

func TestAudit_SupervisorAutonomousRecoveryWithoutTrigger(t *testing.T) {
	var cpuSim atomic.Int64
	cpuSim.Store(9500)
	simProv := &scriptableProvider{
		cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
			return ValidFloat64{Valid: true, Value: float64(cpuSim.Load()) / 100.0}, time.Now(), nil
		},
	}
	simSup, simGov, _, stepCh := newTestSupervisorHarness(t, simProv, SupervisorConfig{
		NormalCooldown:          20 * time.Millisecond,
		EmergencyBypassCooldown: 20 * time.Millisecond,
		SupervisoryCeiling:      120 * time.Millisecond,
		RecoveryDuration:        30 * time.Millisecond,
	}, 30*time.Millisecond, nil)
	simCtx, simCancel := context.WithCancel(context.Background())
	defer simCancel()
	if err := simSup.Start(simCtx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = simSup.Stop() }()

	// Prime once with elevated CPU; no urgent retries are queued.
	simSup.TryTrigger("elevated_cpu", false)
	<-stepCh

	// Clear CPU pressure and do NOT call TryTrigger; recovery must happen via supervisory ceiling.
	cpuSim.Store(1000)
	recStart := time.Now()
	recDeadline := time.After(2 * time.Second)
	for simGov.CurrentState() != StateNormal {
		select {
		case <-stepCh:
		case <-recDeadline:
			t.Fatalf("autonomous recovery timed out; state=%v stats=%+v", simGov.CurrentState(), simSup.Stats())
		}
	}
	recDur := time.Since(recStart)
	stats := simSup.Stats()
	if stats.SupervisoryBeats < 1 {
		t.Fatalf("expected SupervisoryBeats >= 1, got %+v", stats)
	}
	if stats.RecoveryTimersFired < 1 {
		t.Fatalf("expected RecoveryTimersFired >= 1, got %+v", stats)
	}
	if simGov.CurrentState() != StateNormal {
		t.Fatalf("expected StateNormal, got %v", simGov.CurrentState())
	}
	t.Logf("Autonomous recovery without trigger: recDur=%v supervisoryBeats=%d recoveryTimersFired=%d steps=%d",
		recDur, stats.SupervisoryBeats, stats.RecoveryTimersFired, stats.StepsExecuted)
}

func TestAudit_StepBudgetWarningAndStopFailStopPolicy(t *testing.T) {
	t.Run("step_budget_exceeded_keeps_serial_execution", func(t *testing.T) {
		var inStep atomic.Int32
		var maxConc atomic.Int32
		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				cur := inStep.Add(1)
				for {
					prev := maxConc.Load()
					if cur <= prev || maxConc.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(35 * time.Millisecond)
				inStep.Add(-1)
				return ValidFloat64{Valid: true, Value: 12.0}, time.Now(), nil
			},
		}
		sup, _, _, stepCh := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          5 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      5 * time.Second,
			StepBudget:              15 * time.Millisecond,
		}, 5*time.Second, nil)

		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer sup.Stop()

		for i := 0; i < 4; i++ {
			sup.TryTrigger("slow_budget", true)
			time.Sleep(5 * time.Millisecond)
		}
		select {
		case <-stepCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for slow step")
		}
		st := sup.Stats()
		if st.StepsOverBudget == 0 || st.LastStepDuration < 15*time.Millisecond {
			t.Fatalf("expected over-budget diagnostic recorded, got %+v", st)
		}
		if maxConc.Load() != 1 {
			t.Fatalf("concurrent Step execution prohibited: maxConcurrent=%d", maxConc.Load())
		}
	})

	t.Run("stop_fail_stop_warning_protects_storage_close", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var exited atomic.Bool
		var callNum atomic.Int32

		prov := &scriptableProvider{
			cpuFn: func(ctx context.Context) (ValidFloat64, time.Time, error) {
				if callNum.Add(1) == 2 {
					close(entered)
					<-release // ignore ctx.Done() until explicitly released
					exited.Store(true)
					return ValidFloat64{Valid: false}, time.Now(), errors.New("hung provider exited")
				}
				return ValidFloat64{Valid: true, Value: 10.0}, time.Now(), nil
			},
		}
		var logBuf bytes.Buffer
		origOut := log.Writer()
		log.SetOutput(&logBuf)
		defer log.SetOutput(origOut)

		sup, _, _, _ := newTestSupervisorHarness(t, prov, SupervisorConfig{
			NormalCooldown:          5 * time.Millisecond,
			EmergencyBypassCooldown: 5 * time.Millisecond,
			SupervisoryCeiling:      5 * time.Second,
			StopWarnTimeout:         30 * time.Millisecond,
		}, 5*time.Second, nil)

		if err := sup.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		sup.TryTrigger("hang_for_warn", true)
		<-entered

		stopDone := make(chan struct{})
		go func() {
			_ = sup.Stop()
			close(stopDone)
		}()

		time.Sleep(80 * time.Millisecond)
		select {
		case <-stopDone:
			if !exited.Load() {
				t.Fatal("Stop() returned prematurely before blocked provider exited")
			}
		default:
			// Expected: still safely blocking before Storage.Close()
		}
		close(release)
		<-stopDone
		if !exited.Load() {
			t.Fatal("provider had not exited when Stop() returned")
		}
		if !strings.Contains(logBuf.String(), "Shutdown fail-stop warning") {
			t.Fatalf("expected fail-stop warning log entry, got:\n%s", logBuf.String())
		}
	})
}

func TestQualification_SupervisorIdleAndStateOverheadComparison(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 35s+ Linux idle/state overhead qualification in -short mode")
	}

	dbFile := filepath.Join(t.TempDir(), "state_overhead.db")
	if err := os.WriteFile(dbFile, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	baseProv, err := NewOSResourceProvider([]string{dbFile}, time.Now)
	if err != nil {
		t.Fatalf("NewOSResourceProvider: %v", err)
	}

	var cpuOverrideMu sync.Mutex
	var cpuOverrideVal *float64
	wrapProv := &overheadStateProvider{
		inner: baseProv,
		getCPUOverride: func() *float64 {
			cpuOverrideMu.Lock()
			defer cpuOverrideMu.Unlock()
			return cpuOverrideVal
		},
	}

	metrics := NewGovernorMetrics(time.Now)
	gov, err := NewGovernor(defaultProdTestConfig(500*time.Millisecond), time.Now, func(tr Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewCoordinator(wrapProv, gov, metrics, CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = baseProv.SampleCPU(context.Background())

	sup, err := NewSupervisor(coord, SupervisorConfig{
		NormalCooldown:          DefaultSupervisorNormalCooldown,
		EmergencyBypassCooldown: DefaultSupervisorEmergencyBypassCooldown,
		SupervisoryCeiling:      DefaultSupervisorCeilingInterval, // full 30s!
		RecoveryDuration:        500 * time.Millisecond,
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
	defer sup.Stop()

	// 1. Extended NORMAL idle observation (40.5s > 30s supervisory ceiling + 10s normal cooldown)
	_, _, _ = baseProv.SampleCPU(context.Background())
	rssNormalBefore, _, _ := baseProv.SampleMemory(context.Background())
	time.Sleep(40*time.Second + 500*time.Millisecond)
	idleCPUNormal, _, _ := baseProv.SampleCPU(context.Background())
	rssNormalAfter, _, _ := baseProv.SampleMemory(context.Background())
	statsAfterIdle := sup.Stats()
	if statsAfterIdle.SupervisoryBeats < 1 {
		t.Fatalf("expected >=1 30s supervisory ceiling wakeup during 40.5s NORMAL idle, got %+v", statsAfterIdle)
	}

	// 2. RESOURCE-SAVER state overhead (2.5s window w/ coalesced normal burst triggers)
	saverVal := 84.0
	cpuOverrideMu.Lock()
	cpuOverrideVal = &saverVal
	cpuOverrideMu.Unlock()
	sup.TryTrigger("enter_saver_edge", false)
	saverWait := time.Now().Add(2 * time.Second)
	for time.Now().Before(saverWait) && gov.CurrentState() != StateResourceSaver {
		time.Sleep(15 * time.Millisecond)
	}
	if gov.CurrentState() != StateResourceSaver {
		t.Fatalf("expected RESOURCE-SAVER state before burst measurement, got %s", gov.CurrentState())
	}
	_, _, _ = baseProv.SampleCPU(context.Background())
	for i := 0; i < 1000; i++ {
		sup.TryTrigger("saver_burst", false)
	}
	time.Sleep(2500 * time.Millisecond)
	cpuSaver, _, _ := baseProv.SampleCPU(context.Background())
	rssSaver, _, _ := baseProv.SampleMemory(context.Background())
	statsSaver := sup.Stats()
	stateSaver := gov.CurrentState()

	// 3. EMERGENCY state overhead (2.5s window crossing 2s bypass + urgent triggers)
	emergVal := 95.0
	cpuOverrideMu.Lock()
	cpuOverrideVal = &emergVal
	cpuOverrideMu.Unlock()
	_, _, _ = baseProv.SampleCPU(context.Background())
	sup.TryTrigger("enter_emerg_urgent", true)
	time.Sleep(2500 * time.Millisecond)
	for i := 0; i < 500; i++ {
		sup.TryTrigger("emerg_urgent_burst", true)
	}
	cpuEmerg, _, _ := baseProv.SampleCPU(context.Background())
	rssEmerg, _, _ := baseProv.SampleMemory(context.Background())
	statsEmerg := sup.Stats()
	stateEmerg := gov.CurrentState()

	// 4. Recovery timer overhead back to NORMAL
	cpuOverrideMu.Lock()
	cpuOverrideVal = nil
	cpuOverrideMu.Unlock()
	recStart := time.Now()
	sup.TryTrigger("recover_to_normal", true)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && gov.CurrentState() != StateNormal {
		time.Sleep(20 * time.Millisecond)
	}
	if gov.CurrentState() != StateNormal {
		t.Fatalf("expected recovery back to NORMAL, got %s", gov.CurrentState())
	}
	recDur := time.Since(recStart)
	statsFinal := sup.Stats()

	t.Logf("Long-Idle & Per-State Overhead (%s/%s): idle40.5s_NORMAL={cpu=%.4f%% rssBefore=%dKiB rssAfter=%dKiB beats=%d} RESOURCE_SAVER={state=%s cpu=%.4f%% rss=%dKiB steps=%d coalesced=%d} EMERGENCY={state=%s cpu=%.4f%% rss=%dKiB bypasses=%d deferred=%d} RECOVERY={dur=%v recTimers=%d finalState=%s}",
		runtime.GOOS, runtime.GOARCH,
		idleCPUNormal.Value, rssNormalBefore.Value/1024, rssNormalAfter.Value/1024, statsAfterIdle.SupervisoryBeats,
		stateSaver, cpuSaver.Value, rssSaver.Value/1024, statsSaver.StepsExecuted, statsSaver.Coalesced,
		stateEmerg, cpuEmerg.Value, rssEmerg.Value/1024, statsEmerg.UrgentBypasses, statsEmerg.UrgentDeferred,
		recDur, statsFinal.RecoveryTimersFired, gov.CurrentState())
}

type overheadStateProvider struct {
	inner          OSResourceProvider
	getCPUOverride func() *float64
}

func (p *overheadStateProvider) SampleCPU(ctx context.Context) (ValidFloat64, time.Time, error) {
	v, ts, err := p.inner.SampleCPU(ctx)
	if ov := p.getCPUOverride(); ov != nil {
		return ValidFloat64{Valid: true, Value: *ov}, ts, nil
	}
	return v, ts, err
}

func (p *overheadStateProvider) SampleMemory(ctx context.Context) (ValidUint64, time.Time, error) {
	return p.inner.SampleMemory(ctx)
}

func (p *overheadStateProvider) SampleStorage(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
	return p.inner.SampleStorage(ctx)
}
