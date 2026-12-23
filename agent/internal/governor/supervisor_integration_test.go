package governor_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/pkg/events"
)

type integrationMockProvider struct {
	cpu atomic.Int64 // percent * 100
}

func (p *integrationMockProvider) SampleCPU(ctx context.Context) (governor.ValidFloat64, time.Time, error) {
	return governor.ValidFloat64{Valid: true, Value: float64(p.cpu.Load()) / 100.0}, time.Now(), nil
}

func (p *integrationMockProvider) SampleMemory(ctx context.Context) (governor.ValidUint64, time.Time, error) {
	return governor.ValidUint64{Valid: true, Value: 50 * 1024 * 1024}, time.Now(), nil
}

func (p *integrationMockProvider) SampleStorage(ctx context.Context) (governor.ValidUint64, governor.ValidFloat64, time.Time, error) {
	return governor.ValidUint64{Valid: true, Value: 5 * 1024 * 1024}, governor.ValidFloat64{Valid: true, Value: 0}, time.Now(), nil
}

func TestSupervisor_QueueSaturationAndSimultaneousCPUPressure(t *testing.T) {
	prov := &integrationMockProvider{}
	prov.cpu.Store(1000)

	q := eventqueue.New(10, 2)
	defer q.Close()

	metrics := governor.NewGovernorMetrics(time.Now)
	gov, err := governor.NewGovernor(governor.Config{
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
		RecoveryDuration:           40 * time.Millisecond,
	}, time.Now, func(tr governor.Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}

	coord, err := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Step(context.Background(), governor.RuntimeSignals{
		QueueDepth:    q.Depth(),
		QueueCapacity: q.Capacity(),
		NetworkState:  governor.NetworkUnknown,
	}); err != nil && !errors.Is(err, governor.ErrMissingStorageBudget) {
		t.Fatalf("baseline step failed: %v", err)
	}

	stepCh := make(chan governor.StepResult, 32)
	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		NormalCooldown:          50 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      500 * time.Millisecond,
		RecoveryDuration:        40 * time.Millisecond,
		RuntimeSignalsFunc: func() governor.RuntimeSignals {
			return governor.RuntimeSignals{
				QueueDepth:        q.Depth(),
				QueueCapacity:     q.Capacity(),
				QueueOldestAgeSec: q.OldestEventAge(),
				NetworkState:      governor.NetworkUnknown,
			}
		},
		OnStep: func(res governor.StepResult, _ error) {
			select {
			case stepCh <- res:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var hookErrors []error
	q.SetPressureHook(func(urgent bool) {
		// Verify q.mu is NOT locked during hook invocation.
		d := q.Depth()
		c := q.Capacity()
		if !d.Valid || !c.Valid {
			mu.Lock()
			hookErrors = append(hookErrors, errors.New("queue depth/capacity invalid inside hook"))
			mu.Unlock()
		}
		sup.TryTrigger("queue_edge", urgent)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	// 1. Queue saturation edge trigger (>= 90% = 9 events out of 10): sub-500ms empirical latency
	injectedAt := time.Now()
	for i := 1; i <= 9; i++ {
		if err := q.Enqueue(ctx, &events.CanonicalEvent{EventID: fmt.Sprintf("sat-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.After(2 * time.Second)
	for gov.CurrentState() != governor.StateEmergency {
		select {
		case <-stepCh:
		case <-deadline:
			t.Fatalf("timed out waiting for queue saturation transition to StateEmergency; state=%s", gov.CurrentState())
		}
	}
	queueLatency := time.Since(injectedAt)
	t.Logf("Queue saturation edge trigger empirical detection latency: %v", queueLatency)

	// 2. Simultaneous CPU + Queue emergency pressure: clearing ONLY queue MUST NOT recover while CPU is 95%!
	prov.cpu.Store(9500)
	for i := 0; i < 9; i++ {
		<-q.Out()
	}
	time.Sleep(150 * time.Millisecond)
	if gov.CurrentState() != governor.StateEmergency {
		t.Fatalf("expected StateEmergency maintained while CPU=95%% after queue drained, got %s", gov.CurrentState())
	}

	// 3. Clearing CPU too -> recovers via one-shot recovery timer cleanly
	prov.cpu.Store(1000)
	sup.TryTrigger("cpu_healthy", false)
	recDeadline := time.After(3 * time.Second)
	for gov.CurrentState() != governor.StateNormal {
		select {
		case <-stepCh:
		case <-recDeadline:
			t.Fatalf("expected recovery to StateNormal once both Queue and CPU cleared, got %s", gov.CurrentState())
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(hookErrors) > 0 {
		t.Fatalf("unexpected hook errors: %v", hookErrors)
	}
}

func TestAudit_Queue70WarningNoEmergencyBypassAndPostStopSafe(t *testing.T) {
	prov := &integrationMockProvider{}
	prov.cpu.Store(1000)

	q := eventqueue.New(10, 2)
	defer q.Close()

	metrics := governor.NewGovernorMetrics(time.Now)
	gov, err := governor.NewGovernor(governor.Config{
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
		RecoveryDuration:           40 * time.Millisecond,
	}, time.Now, func(tr governor.Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}

	coord, err := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = coord.Step(context.Background(), governor.RuntimeSignals{
		QueueDepth:    q.Depth(),
		QueueCapacity: q.Capacity(),
		NetworkState:  governor.NetworkUnknown,
	})

	stepCh := make(chan governor.StepResult, 32)
	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		NormalCooldown:          5 * time.Second,
		EmergencyBypassCooldown: 15 * time.Millisecond,
		SupervisoryCeiling:      5 * time.Second,
		RecoveryDuration:        40 * time.Millisecond,
		RuntimeSignalsFunc: func() governor.RuntimeSignals {
			return governor.RuntimeSignals{
				QueueDepth:        q.Depth(),
				QueueCapacity:     q.Capacity(),
				QueueOldestAgeSec: q.OldestEventAge(),
				NetworkState:      governor.NetworkUnknown,
			}
		},
		OnStep: func(res governor.StepResult, _ error) {
			select {
			case stepCh <- res:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var urgentFlags []bool
	q.SetPressureHook(func(urgent bool) {
		mu.Lock()
		urgentFlags = append(urgentFlags, urgent)
		mu.Unlock()
		sup.TryTrigger("queue_edge", urgent)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sup.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// Prime lastStepAt so we are inside 5s NormalCooldown but past 15ms EmergencyBypassCooldown.
	sup.TryTrigger("initial_step", false)
	select {
	case <-stepCh:
	case <-time.After(time.Second):
		t.Fatal("initial step did not execute")
	}
	time.Sleep(30 * time.Millisecond)

	// Push to 7/10 (70% warning): MUST NOT use emergency bypass!
	for i := 1; i <= 7; i++ {
		if err := q.Enqueue(ctx, &events.CanonicalEvent{EventID: fmt.Sprintf("warn-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	statsWarn := sup.Stats()
	if statsWarn.UrgentBypasses != 0 || statsWarn.CooldownSuppressed == 0 {
		t.Fatalf("70%% queue warning must NOT trigger 2s emergency bypass; stats=%+v", statsWarn)
	}
	if gov.CurrentState() != governor.StateNormal {
		t.Fatalf("expected 70%% queue trigger inside normal cooldown not to consume emergency bypass, state=%s", gov.CurrentState())
	}

	// Push to 9/10 (90% critical): MUST trigger emergency bypass immediately -> StateEmergency!
	for i := 8; i <= 9; i++ {
		if err := q.Enqueue(ctx, &events.CanonicalEvent{EventID: fmt.Sprintf("crit-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.After(2 * time.Second)
	for gov.CurrentState() != governor.StateEmergency {
		select {
		case <-stepCh:
		case <-deadline:
			t.Fatalf("90%% critical queue threshold did not trigger emergency bypass, stats=%+v", sup.Stats())
		}
	}
	if sup.Stats().UrgentBypasses == 0 {
		t.Fatalf("expected non-zero UrgentBypasses at 90%%, stats=%+v", sup.Stats())
	}

	// Stop supervisor, then continue triggering EventQueue callbacks (drain <65%, push >=90%):
	// must NOT panic or leak goroutines.
	if err := sup.Stop(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		<-q.Out()
	}
	for i := 10; i <= 14; i++ {
		_, _ = q.TryEnqueue(&events.CanonicalEvent{EventID: fmt.Sprintf("post-stop-%d", i)})
	}

	mu.Lock()
	defer mu.Unlock()
	if len(urgentFlags) < 2 || urgentFlags[0] || !urgentFlags[1] {
		t.Fatalf("expected [false (70%%), true (90%%), ...], got %v", urgentFlags)
	}
}
