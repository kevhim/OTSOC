package governor_test

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestQualification_Full30sSupervisoryCeilingAndRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping full 30s real-timer qualification in -short mode")
	}

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "qual_30s.db")
	st := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := st.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Wrap real SQLite resource footprint probe alongside controlled CPU/slow/WAL stress hooks.
	sqlProv, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		t.Fatal(err)
	}

	var forceCPUPct atomic.Int64 // scaled *100; <0 uses real sqlProv SampleCPU
	forceCPUPct.Store(1200)      // start healthy 12%
	var slowStepDelayMs atomic.Int64

	wrappedProv := &qual30sProvider{
		inner:           sqlProv,
		forceCPUPct:     &forceCPUPct,
		slowStepDelayMs: &slowStepDelayMs,
	}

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
		RecoveryDuration:           governor.DefaultSupervisorRecoveryDuration, // exact 30s!
	}, time.Now, func(tr governor.Transition) {
		metrics.RecordTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}

	coord, err := governor.NewCoordinator(wrappedProv, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	rtSigs := func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:    governor.ValidUint64{Valid: true, Value: 0},
			QueueCapacity: governor.ValidUint64{Valid: true, Value: 200},
			NetworkState:  governor.NetworkUnknown,
		}
	}
	// Prime baseline at t=0
	_, _ = coord.Step(context.Background(), rtSigs())

	var mu sync.Mutex
	var stepTimes []time.Time
	stepCh := make(chan time.Time, 32)
	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		// Exact production defaults: 10s normal, 2s bypass, 30s ceiling, 30s recovery!
		RuntimeSignalsFunc: rtSigs,
		OnStep: func(res governor.StepResult, _ error) {
			now := time.Now()
			mu.Lock()
			stepTimes = append(stepTimes, now)
			mu.Unlock()
			select {
			case stepCh <- now:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Part 1: Full 30s supervisory ceiling with empty queue + live SQLite WAL writes & checkpointing + light CPU contention
	walStop := make(chan struct{})
	var walWg sync.WaitGroup
	walWg.Add(1)
	go func() {
		defer walWg.Done()
		seq := int64(1)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-walStop:
				return
			case <-ticker.C:
				_ = st.Store(context.Background(), &events.CanonicalEvent{
					EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", seq),
					TenantID:      "tenant-qual",
					DeviceID:      st.GetDeviceID(),
					Category:      "process",
					Source:        "qual",
					Severity:      "INFO",
					OccurredAt:    time.Now().UTC(),
					SchemaVersion: events.CurrentSchemaVersion,
				})
				if seq%10 == 0 {
					_, _ = st.GetDB().Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
				}
				seq++
			}
		}
	}()

	startedAt := time.Now()
	scheduledCeiling := startedAt.Add(governor.DefaultSupervisorCeilingInterval)
	// Inject high CPU right after starting so the 30s ceiling must catch it with empty queue.
	if err := sup.Start(ctx); err != nil {
		close(walStop)
		walWg.Wait()
		t.Fatal(err)
	}
	forceCPUPct.Store(9400) // 94% EMERGENCY with empty queue!

	var firstCeilingAt time.Time
	select {
	case firstCeilingAt = <-stepCh:
	case <-time.After(35 * time.Second):
		close(walStop)
		walWg.Wait()
		_ = sup.Stop()
		t.Fatal("timed out waiting for full 30s supervisory ceiling firing")
	}

	ceilingDrift := firstCeilingAt.Sub(scheduledCeiling)
	detectionDelay := firstCeilingAt.Sub(startedAt)
	if gov.CurrentState() != governor.StateEmergency {
		close(walStop)
		walWg.Wait()
		_ = sup.Stop()
		t.Fatalf("expected 30s ceiling step to transition to EMERGENCY, got %s", gov.CurrentState())
	}

	// Part 2: Measure 2s emergency bypass while Coordinator.Step is slow (1.5s) & under CPU contention,
	// AND verify full 10s normal cooldown suppression + full 30s downward recovery timer!
	contendStop := make(chan struct{})
	var contendWg sync.WaitGroup
	for c := 0; c < 2; c++ {
		contendWg.Add(1)
		go func() {
			defer contendWg.Done()
			var x uint64
			for {
				select {
				case <-contendStop:
					return
				default:
					for k := 0; k < 50000; k++ {
						x += uint64(k) * 3
					}
					runtime.Gosched()
				}
			}
		}()
	}

	slowStepDelayMs.Store(1500) // simulate 1.5s slow Coordinator.Step!
	sup.TryTrigger("normal_inside_10s_must_suppress", false)
	time.Sleep(100 * time.Millisecond)
	if s := sup.Stats(); s.CooldownSuppressed == 0 {
		close(contendStop)
		contendWg.Wait()
		close(walStop)
		walWg.Wait()
		_ = sup.Stop()
		t.Fatalf("expected normal trigger within 10s cooldown to be suppressed, stats=%+v", s)
	}

	bypassInjectedAt := time.Now()
	sup.TryTrigger("urgent_bypass_over_2s", true) // <2s initially -> deferred to 2s after firstCeilingAt!
	var bypassStepAt time.Time
	select {
	case bypassStepAt = <-stepCh:
	case <-time.After(10 * time.Second):
		close(contendStop)
		contendWg.Wait()
		close(walStop)
		walWg.Wait()
		_ = sup.Stop()
		t.Fatal("timed out waiting for 2s emergency bypass step")
	}
	bypassDelay := bypassStepAt.Sub(bypassInjectedAt)

	// Clear contention and slow delay, drop CPU to healthy -> measure full 30s recovery timer!
	close(contendStop)
	contendWg.Wait()
	slowStepDelayMs.Store(0)
	forceCPUPct.Store(1000)

	// Wait >10s cooldown then send recovery trigger to start Governor's 30s RecoveryDuration clock.
	time.Sleep(10*time.Second + 100*time.Millisecond)
	sup.TryTrigger("recovery_start", false)
	var recStartStepAt time.Time
	select {
	case recStartStepAt = <-stepCh:
	case <-time.After(5 * time.Second):
		close(walStop)
		walWg.Wait()
		_ = sup.Stop()
		t.Fatal("timed out starting recovery dwell")
	}

	scheduledRecoveryAt := recStartStepAt.Add(governor.DefaultSupervisorRecoveryDuration)
	recDeadline := time.After(35 * time.Second)
	var recoveredAt time.Time
	for gov.CurrentState() != governor.StateNormal {
		select {
		case recoveredAt = <-stepCh:
		case <-recDeadline:
			close(walStop)
			walWg.Wait()
			_ = sup.Stop()
			t.Fatalf("timed out waiting for full 30s recovery timer back to NORMAL, state=%s stats=%+v", gov.CurrentState(), sup.Stats())
		}
	}
	recoveryDrift := recoveredAt.Sub(scheduledRecoveryAt)

	close(walStop)
	walWg.Wait()
	if err := sup.Stop(); err != nil {
		t.Fatal(err)
	}

	finalStats := sup.Stats()
	t.Logf("QUALIFICATION 30s TIMERS (%s/%s): scheduledCeiling=%s actualCeiling=%s ceilingDrift=%v maxDetectionDelay=%v bypassDelayW/1.5sSlowStep=%v scheduledRecovery=%s actualRecovery=%s recoveryDrift=%v stats=%+v",
		runtime.GOOS, runtime.GOARCH,
		scheduledCeiling.Format(time.RFC3339Nano), firstCeilingAt.Format(time.RFC3339Nano), ceilingDrift, detectionDelay,
		bypassDelay, scheduledRecoveryAt.Format(time.RFC3339Nano), recoveredAt.Format(time.RFC3339Nano), recoveryDrift, finalStats)
}

type qual30sProvider struct {
	inner           governor.OSResourceProvider
	forceCPUPct     *atomic.Int64
	slowStepDelayMs *atomic.Int64
}

func (p *qual30sProvider) SampleCPU(ctx context.Context) (governor.ValidFloat64, time.Time, error) {
	if ms := p.slowStepDelayMs.Load(); ms > 0 {
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return governor.ValidFloat64{}, time.Time{}, ctx.Err()
		}
	}
	if v := p.forceCPUPct.Load(); v >= 0 {
		return governor.ValidFloat64{Valid: true, Value: float64(v) / 100.0}, time.Now(), nil
	}
	return p.inner.SampleCPU(ctx)
}

func (p *qual30sProvider) SampleMemory(ctx context.Context) (governor.ValidUint64, time.Time, error) {
	return p.inner.SampleMemory(ctx)
}

func (p *qual30sProvider) SampleStorage(ctx context.Context) (governor.ValidUint64, governor.ValidFloat64, time.Time, error) {
	return p.inner.SampleStorage(ctx)
}
