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
