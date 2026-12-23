package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/cgroup"
	"redcyberfox/agent/internal/collectors/filesystem"
	"redcyberfox/agent/internal/collectors/inventory"
	"redcyberfox/agent/internal/collectors/network"
	"redcyberfox/agent/internal/collectors/process"
	"redcyberfox/agent/internal/collectors/usb"
	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type scriptableClosedLoopProvider struct {
	mu           sync.Mutex
	cpu          governor.ValidFloat64
	cpuErr       error
	capMeta      governor.CPUCapacityMetadata
	mem          governor.ValidUint64
	memErr       error
	stor         governor.ValidUint64
	writeRate    governor.ValidFloat64
	storErr      error
	storDelegate governor.OSResourceProvider
}

func newHealthyClosedLoopProvider(storDelegate governor.OSResourceProvider) *scriptableClosedLoopProvider {
	return &scriptableClosedLoopProvider{
		cpu: governor.ValidFloat64{Valid: true, Value: 10.0},
		capMeta: governor.CPUCapacityMetadata{
			Confidence:     cgroup.CapacityKnown,
			EffectiveCores: 2.0,
			Source:         "cgroupv2_quota",
		},
		mem:          governor.ValidUint64{Valid: true, Value: 48 * 1024 * 1024},
		stor:         governor.ValidUint64{Valid: true, Value: 4 * 1024 * 1024},
		writeRate:    governor.ValidFloat64{Valid: true, Value: 1024},
		storDelegate: storDelegate,
	}
}

func (p *scriptableClosedLoopProvider) setCPU(pct float64, conf cgroup.CapacityConfidence) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cpu = governor.ValidFloat64{Valid: true, Value: pct}
	p.cpuErr = nil
	p.capMeta = governor.CPUCapacityMetadata{
		Confidence:     conf,
		EffectiveCores: 2.0,
		Source:         "test_" + string(conf),
	}
}

func (p *scriptableClosedLoopProvider) setStorageUnavailable() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stor = governor.ValidUint64{Valid: false}
	p.writeRate = governor.ValidFloat64{Valid: false}
	p.storErr = nil
}

func (p *scriptableClosedLoopProvider) LastCPUCapacity() governor.CPUCapacityMetadata {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.capMeta
}

func (p *scriptableClosedLoopProvider) SampleCPU(ctx context.Context) (governor.ValidFloat64, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return governor.ValidFloat64{}, time.Time{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cpu, time.Now(), p.cpuErr
}

func (p *scriptableClosedLoopProvider) SampleMemory(ctx context.Context) (governor.ValidUint64, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return governor.ValidUint64{}, time.Time{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mem, time.Now(), p.memErr
}

func (p *scriptableClosedLoopProvider) SampleStorage(ctx context.Context) (governor.ValidUint64, governor.ValidFloat64, time.Time, error) {
	if p.storDelegate != nil {
		return p.storDelegate.SampleStorage(ctx)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stor, p.writeRate, time.Now(), p.storErr
}

func closedLoopProdConfig(recoveryDur time.Duration) governor.Config {
	return governor.Config{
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
		RecoveryDuration:           recoveryDur,
	}
}

func waitClosedLoopCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

type closedLoopHarness struct {
	db          *storage.SQLiteStorage
	lossBridge  *storage.ExternalLossBridge
	eventQ      *eventqueue.EventQueue
	prov        *scriptableClosedLoopProvider
	gov         *governor.Governor
	metrics     *governor.GovernorMetrics
	coord       *governor.Coordinator
	sup         *governor.Supervisor
	adapt       *governor.AdaptationManager
	healthCh    chan *health.Signal
	healthMgr   *health.Manager
	detEngine   *detection.Engine
	ingestEng   *ingestion.Engine
	ingestWg    sync.WaitGroup
	cancel      context.CancelFunc
	drainCancel context.CancelFunc
}

func startClosedLoopHarness(t *testing.T, prov *scriptableClosedLoopProvider, queueCap, maxWaiters int, storageBudget uint64, supCfg governor.SupervisorConfig, recoveryDur time.Duration) *closedLoopHarness {
	t.Helper()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "closed_loop.db")
	db := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := db.Init(context.Background()); err != nil {
		t.Fatalf("db.Init: %v", err)
	}

	if prov == nil {
		prov = newHealthyClosedLoopProvider(nil)
	}

	ctx, cancel := context.WithCancel(context.Background())
	drainCtx, drainCancel := context.WithCancel(context.Background())

	q := eventqueue.New(queueCap, maxWaiters)
	bridge := storage.NewExternalLossBridge(db, filepath.Join(tmpDir, "loss_sidecar.json"))
	bridge.Start(ctx)
	q.SetExternalLossSink(bridge)

	healthCh := make(chan *health.Signal, 256)
	hMgr := health.NewManager(db.GetDeviceID(), "tenant-closed-loop", "site-closed-loop", healthCh)
	db.SetHealthNotifier(hMgr)

	detEng := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
	ingEng := ingestion.NewEngine(db, ingestion.Config{
		TenantID: "tenant-closed-loop",
		SiteID:   "site-closed-loop",
		DeviceID: db.GetDeviceID(),
		OnCommitted: func(_ context.Context, ev *events.CanonicalEvent) {
			_ = detEng.Evaluate(drainCtx, ev)
		},
	})

	metrics := governor.NewGovernorMetrics(time.Now)
	adapt := governor.NewAdaptationManager()
	gov, err := governor.NewGovernor(closedLoopProdConfig(recoveryDur), time.Now, func(tr governor.Transition) {
		metrics.RecordTransition(tr)
		adapt.OnTransition(tr)
	})
	if err != nil {
		t.Fatalf("NewGovernor: %v", err)
	}
	coord, err := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{
		StorageBudgetBytes: storageBudget,
	}, time.Now)
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	coord.SetHealthNotifier(hMgr)

	supCfg.RuntimeSignalsFunc = func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:        q.Depth(),
			QueueCapacity:     q.Capacity(),
			QueueOldestAgeSec: q.OldestEventAge(),
			NetworkState:      governor.NetworkOnline,
		}
	}
	_, _ = coord.Step(ctx, supCfg.RuntimeSignalsFunc())

	sup, err := governor.NewSupervisor(coord, supCfg)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	if err := sup.Start(ctx); err != nil {
		t.Fatalf("sup.Start: %v", err)
	}
	q.SetPressureHook(func(urgent bool) {
		sup.TryTrigger("queue_edge", urgent)
	})

	h := &closedLoopHarness{
		db:          db,
		lossBridge:  bridge,
		eventQ:      q,
		prov:        prov,
		gov:         gov,
		metrics:     metrics,
		coord:       coord,
		sup:         sup,
		adapt:       adapt,
		healthCh:    healthCh,
		healthMgr:   hMgr,
		detEngine:   detEng,
		ingestEng:   ingEng,
		cancel:      cancel,
		drainCancel: drainCancel,
	}
	h.ingestWg.Add(1)
	go func() {
		defer h.ingestWg.Done()
		ingEng.Run(ctx, drainCtx, q.Out())
	}()

	t.Cleanup(func() {
		q.SetPressureHook(nil)
		cancel()
		q.Close()
		h.ingestWg.Wait()
		q.WaitDrain()
		_ = sup.Stop()
		_ = bridge.CloseAndFlush(drainCtx)
		drainCancel()
		_ = db.Close()
	})
	return h
}

func countScanStatusRows(t *testing.T, db *storage.SQLiteStorage) (total, findings int) {
	t.Helper()
	err := db.GetDB().QueryRow(`SELECT COUNT(*), COALESCE(SUM(CASE WHEN scan_status = 'COMPLETE_WITH_FINDINGS' THEN 1 ELSE 0 END), 0) FROM detection_scan_status`).Scan(&total, &findings)
	if err != nil {
		t.Fatalf("query detection_scan_status: %v", err)
	}
	return total, findings
}

func collectSignals(ch <-chan *health.Signal) []*health.Signal {
	var out []*health.Signal
	for {
		select {
		case s := <-ch:
			if s != nil {
				out = append(out, s)
			}
		default:
			return out
		}
	}
}

// TestClosedLoopGovernor_EndToEndCollectorActuationAndProtection proves that live Governor
// transitions change real running optional collector behavior (inventory polling intervals
// and filesystem event admission) and restore baseline operation on recovery, while keeping
// critical collectors (process, network, usb) unregistered and detection durability intact.
func TestClosedLoopGovernor_EndToEndCollectorActuationAndProtection(t *testing.T) {
	prov := newHealthyClosedLoopProvider(nil)
	supCfg := governor.SupervisorConfig{
		NormalCooldown:          15 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      35 * time.Millisecond,
		RecoveryDuration:        80 * time.Millisecond,
	}
	h := startClosedLoopHarness(t, prov, 64, 32, 0, supCfg, 80*time.Millisecond)

	// Verify safety-critical collectors never implement AdaptableCollector.
	procCol := process.NewCollector(&config.Config{TenantID: "tenant-closed-loop", SiteID: "site-closed-loop"})
	netCol := network.NewCollector(&config.Config{TenantID: "tenant-closed-loop", SiteID: "site-closed-loop"})
	usbCol := usb.NewCollector(&config.Config{TenantID: "tenant-closed-loop", SiteID: "site-closed-loop"})
	if _, ok := any(procCol).(governor.AdaptableCollector); ok {
		t.Fatal("critical process collector must never implement AdaptableCollector")
	}
	if _, ok := any(netCol).(governor.AdaptableCollector); ok {
		t.Fatal("critical network collector must never implement AdaptableCollector")
	}
	if _, ok := any(usbCol).(governor.AdaptableCollector); ok {
		t.Fatal("critical usb collector must never implement AdaptableCollector")
	}

	watchDir := t.TempDir()
	colCfg := &config.Config{
		TenantID:          "tenant-closed-loop",
		SiteID:            "site-closed-loop",
		MonitorPaths:      []string{watchDir},
		InventoryInterval: "120ms",
	}
	fsCol := filesystem.NewCollector(colCfg)
	fsCol.SetExternalLossSink(h.lossBridge)
	h.adapt.Register(fsCol)

	invCol := inventory.NewCollector(colCfg)
	invCol.SetExternalLossSink(h.lossBridge)
	h.adapt.Register(invCol)

	colOut := make(chan *events.CanonicalEvent, 256)
	colCtx, colCancel := context.WithCancel(context.Background())
	defer colCancel()
	if err := fsCol.Start(colCtx, colOut); err != nil {
		t.Fatalf("fsCol.Start: %v", err)
	}
	defer func() { _ = fsCol.Stop() }()
	if err := invCol.Start(colCtx, colOut); err != nil {
		t.Fatalf("invCol.Start: %v", err)
	}
	defer func() { _ = invCol.Stop() }()

	// Observe real emitted collector events concurrently.
	var evMu sync.Mutex
	var invTimes []time.Time
	fsActions := make(map[string][]time.Time)
	drainColsDone := make(chan struct{})
	go func() {
		defer close(drainColsDone)
		for {
			select {
			case <-colCtx.Done():
				return
			case ev := <-colOut:
				if ev == nil {
					continue
				}
				now := time.Now()
				evMu.Lock()
				switch ev.Category {
				case "inventory":
					invTimes = append(invTimes, now)
				case "filesystem":
					fsActions[ev.Action] = append(fsActions[ev.Action], now)
				}
				evMu.Unlock()
			}
		}
	}()
	defer func() {
		colCancel()
		<-drainColsDone
	}()

	// Phase A: NORMAL baseline -> observe >=4 consecutive NORMAL inventory emissions (~120ms each) and filesystem CREATE+MODIFY emission.
	seedPath := filepath.Join(watchDir, "probe_mod.txt")
	if err := os.WriteFile(seedPath, []byte("init"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 3*time.Second, "initial normal inventory + fs create/modify emissions", func() bool {
		evMu.Lock()
		defer evMu.Unlock()
		return len(invTimes) >= 4 && len(fsActions["FILE_CREATE"]) >= 1
	})
	if err := os.WriteFile(seedPath, []byte("mod_normal"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 2*time.Second, "FILE_MODIFY in NORMAL state", func() bool {
		evMu.Lock()
		defer evMu.Unlock()
		return len(fsActions["FILE_MODIFY"]) >= 1
	})
	evMu.Lock()
	var normalDtSum time.Duration
	for i := 1; i < len(invTimes); i++ {
		normalDtSum += invTimes[i].Sub(invTimes[i-1])
	}
	normalMean := normalDtSum / time.Duration(len(invTimes)-1)
	evMu.Unlock()
	if normalMean <= 0 {
		t.Fatalf("expected positive NORMAL inventory interval, got %v", normalMean)
	}

	// Phase B: Escalate to RESOURCE-SAVER via CPU 84% -> verify inventory skips odd cycles (~2x interval, ~240ms) & fs throttles WRITE while CREATE remains active.
	prov.setCPU(84.0, cgroup.CapacityKnown)
	waitClosedLoopCondition(t, 2*time.Second, "RESOURCE-SAVER collector adaptation", func() bool {
		return invCol.GetResourceState() == governor.StateResourceSaver &&
			fsCol.GetResourceState() == governor.StateResourceSaver
	})
	skipBefore := invCol.SkippedCyclesTotal()
	waitClosedLoopCondition(t, 2*time.Second, "inventory collector skips odd cycles in RESOURCE-SAVER", func() bool {
		return invCol.SkippedCyclesTotal() >= skipBefore+2
	})
	// Capture steady RESOURCE-SAVER snapshot interval once at least 3 post-transition snapshots arrive.
	evMu.Lock()
	saverStartIdx := len(invTimes)
	evMu.Unlock()
	waitClosedLoopCondition(t, 3*time.Second, "inventory emissions at throttled cadence in RESOURCE-SAVER", func() bool {
		evMu.Lock()
		defer evMu.Unlock()
		return len(invTimes) >= saverStartIdx+3
	})
	evMu.Lock()
	var saverDtSum time.Duration
	for i := saverStartIdx + 1; i < saverStartIdx+3; i++ {
		saverDtSum += invTimes[i].Sub(invTimes[i-1])
	}
	saverMean := saverDtSum / 2
	evMu.Unlock()
	t.Logf("Inventory empirical intervals under -race: NORMAL_mean=%v RESOURCE_SAVER_mean=%v skipped=%d",
		normalMean, saverMean, invCol.SkippedCyclesTotal())
	if float64(saverMean) < float64(normalMean)*1.4 {
		t.Fatalf("expected RESOURCE-SAVER inventory interval to lengthen (~2x normal), got normal=%v saver=%v", normalMean, saverMean)
	}

	// Modify existing file -> throttled by filesystem.Collector in RESOURCE-SAVER; new file still emits CREATE.
	evMu.Lock()
	modBeforeSaver := len(fsActions["FILE_MODIFY"])
	createBeforeSaver := len(fsActions["FILE_CREATE"])
	evMu.Unlock()
	droppedBeforeSaver := fsCol.DroppedEventsTotal()
	if err := os.WriteFile(seedPath, []byte("mod_during_saver"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 2*time.Second, "fsCol throttles Write in RESOURCE-SAVER", func() bool {
		return fsCol.DroppedEventsTotal() > droppedBeforeSaver
	})
	createDuringSaver := filepath.Join(watchDir, "saver_create.txt")
	if err := os.WriteFile(createDuringSaver, []byte("create_ok"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 2*time.Second, "fsCol keeps FILE_CREATE in RESOURCE-SAVER", func() bool {
		evMu.Lock()
		defer evMu.Unlock()
		return len(fsActions["FILE_CREATE"]) > createBeforeSaver
	})
	evMu.Lock()
	modAfterSaver := len(fsActions["FILE_MODIFY"])
	evMu.Unlock()
	if modAfterSaver != modBeforeSaver {
		t.Fatalf("expected FILE_MODIFY to be suppressed during RESOURCE-SAVER: before=%d after=%d", modBeforeSaver, modAfterSaver)
	}

	// Phase C: Escalate to EMERGENCY via CPU 95% -> verify complete suspension of optional fs & inventory while protected critical event + YARA/IOC scan status persist!
	skipBeforeEmg := invCol.SkippedCyclesTotal()
	prov.setCPU(95.0, cgroup.CapacityKnown)
	waitClosedLoopCondition(t, 2*time.Second, "EMERGENCY collector suspension", func() bool {
		return invCol.GetResourceState() == governor.StateEmergency &&
			fsCol.GetResourceState() == governor.StateEmergency
	})
	// Wait for at least 1 EMERGENCY skipped cycle so any pre-transition in-flight takeSnapshot has settled,
	// then assert ZERO inventory emissions occur across subsequent EMERGENCY skipped cycles.
	waitClosedLoopCondition(t, 2*time.Second, "inventory enters EMERGENCY skip loop", func() bool {
		return invCol.SkippedCyclesTotal() > skipBeforeEmg
	})
	time.Sleep(110 * time.Millisecond)
	evMu.Lock()
	invEmgStart := len(invTimes)
	createEmgStart := len(fsActions["FILE_CREATE"])
	evMu.Unlock()
	invSkipEmgStart := invCol.SkippedCyclesTotal()
	fsDropEmgStart := fsCol.DroppedEventsTotal()

	// Create new file while suspended in EMERGENCY -> must be suspended.
	if err := os.WriteFile(filepath.Join(watchDir, "emg_suspended.txt"), []byte("suspend"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 2*time.Second, "inventory skips >=2 EMERGENCY cycles", func() bool {
		return invCol.SkippedCyclesTotal() >= invSkipEmgStart+2
	})
	evMu.Lock()
	invEmgEnd := len(invTimes)
	createEmgEnd := len(fsActions["FILE_CREATE"])
	evMu.Unlock()
	if invEmgEnd != invEmgStart || invCol.SkippedCyclesTotal() <= invSkipEmgStart {
		t.Fatalf("expected inventory emissions suspended in EMERGENCY (start=%d end=%d skipDelta=%d)",
			invEmgStart, invEmgEnd, invCol.SkippedCyclesTotal()-invSkipEmgStart)
	}
	if createEmgEnd != createEmgStart || fsCol.DroppedEventsTotal() <= fsDropEmgStart {
		t.Fatalf("expected filesystem CREATE suspended in EMERGENCY (start=%d end=%d dropDelta=%d)",
			createEmgStart, createEmgEnd, fsCol.DroppedEventsTotal()-fsDropEmgStart)
	}

	// Protected security path MUST keep working during EMERGENCY: feed a CRITICAL IOC event directly to EventQueue.
	critEv := &events.CanonicalEvent{
		EventID:       "crit-emg-001",
		TenantID:      "tenant-closed-loop",
		SiteID:        "site-closed-loop",
		AssetID:       h.db.GetDeviceID(),
		DeviceID:      h.db.GetDeviceID(),
		OccurredAt:    time.Now().UTC(),
		Source:        "process_collector",
		Category:      "process/start",
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"executable_path": "/opt/malicious/bin/miner",
		},
	}
	if err := h.eventQ.Enqueue(context.Background(), critEv); err != nil {
		t.Fatalf("critical event enqueue failed under EMERGENCY: %v", err)
	}
	waitClosedLoopCondition(t, 2*time.Second, "critical finding & durable scan_status persisted during EMERGENCY", func() bool {
		total, findings := countScanStatusRows(t, h.db)
		return total >= 1 && findings >= 1
	})

	// Phase D: Drop CPU to 15% and verify full closed-loop recovery back to NORMAL.
	prov.setCPU(15.0, cgroup.CapacityKnown)
	waitClosedLoopCondition(t, 2*time.Second, "closed-loop recovery back to NORMAL", func() bool {
		return h.gov.CurrentState() == governor.StateNormal &&
			invCol.GetResourceState() == governor.StateNormal &&
			fsCol.GetResourceState() == governor.StateNormal
	})
	evMu.Lock()
	invRecBefore := len(invTimes)
	modRecBefore := len(fsActions["FILE_MODIFY"])
	evMu.Unlock()
	if err := os.WriteFile(seedPath, []byte("mod_after_recovery"), 0600); err != nil {
		t.Fatal(err)
	}
	waitClosedLoopCondition(t, 3*time.Second, "inventory and fs FILE_MODIFY resume after recovery", func() bool {
		evMu.Lock()
		defer evMu.Unlock()
		return len(invTimes) >= invRecBefore+2 && len(fsActions["FILE_MODIFY"]) > modRecBefore
	})
}

// TestClosedLoopGovernor_AdversarialSafetySuite verifies all edge/adversarial safety
// cases for closed-loop resource adaptation and telemetry integrity.
func TestClosedLoopGovernor_AdversarialSafetySuite(t *testing.T) {
	t.Run("cpu_pressure_with_empty_event_queue", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		supCfg := governor.SupervisorConfig{
			NormalCooldown:          15 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      30 * time.Millisecond,
			RecoveryDuration:        50 * time.Millisecond,
		}
		h := startClosedLoopHarness(t, prov, 16, 8, 0, supCfg, 50*time.Millisecond)
		fsCol := filesystem.NewCollector(&config.Config{TenantID: "t", SiteID: "s"})
		h.adapt.Register(fsCol)

		if d := h.eventQ.Depth().Value; d != 0 {
			t.Fatalf("expected empty queue, got depth=%d", d)
		}
		prov.setCPU(92.5, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "empty-queue CPU pressure adapts collector to EMERGENCY", func() bool {
			return h.gov.CurrentState() == governor.StateEmergency && fsCol.GetResourceState() == governor.StateEmergency
		})
		prov.setCPU(15.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "empty-queue CPU recovery restores NORMAL", func() bool {
			return h.gov.CurrentState() == governor.StateNormal && fsCol.GetResourceState() == governor.StateNormal
		})
	})

	t.Run("sqlite_wal_checkpoint_pressure_preserves_durability", func(t *testing.T) {
		tmpDir := t.TempDir()
		walDBPath := filepath.Join(tmpDir, "wal_ckpt.db")
		db := storage.NewSQLiteStorage(walDBPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
		if err := db.Init(context.Background()); err != nil {
			t.Fatalf("db.Init: %v", err)
		}
		defer db.Close()

		sqlProv, err := governor.NewSQLiteResourceProvider(walDBPath, time.Now)
		if err != nil {
			t.Fatalf("NewSQLiteResourceProvider: %v", err)
		}
		prov := newHealthyClosedLoopProvider(sqlProv)
		metrics := governor.NewGovernorMetrics(time.Now)
		adapt := governor.NewAdaptationManager()
		gov, _ := governor.NewGovernor(closedLoopProdConfig(50*time.Millisecond), time.Now, func(tr governor.Transition) {
			metrics.RecordTransition(tr)
			adapt.OnTransition(tr)
		})
		coord, _ := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
		q := eventqueue.New(32, 16)
		defer q.Close()
		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		ing := ingestion.NewEngine(db, ingestion.Config{
			TenantID: "t-wal", SiteID: "s-wal", DeviceID: db.GetDeviceID(),
			OnCommitted: func(_ context.Context, ev *events.CanonicalEvent) { _ = det.Evaluate(context.Background(), ev) },
		})
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); ing.Run(ctx, context.Background(), q.Out()) }()
		defer func() { cancel(); q.Close(); wg.Wait() }()

		rtFn := func() governor.RuntimeSignals {
			return governor.RuntimeSignals{QueueDepth: q.Depth(), QueueCapacity: q.Capacity(), NetworkState: governor.NetworkOnline}
		}
		_, _ = coord.Step(ctx, rtFn())
		sup, _ := governor.NewSupervisor(coord, governor.SupervisorConfig{
			NormalCooldown: 15 * time.Millisecond, EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling: 30 * time.Millisecond, RecoveryDuration: 50 * time.Millisecond,
			RuntimeSignalsFunc: rtFn,
		})
		_ = sup.Start(ctx)
		defer sup.Stop()
		fsCol := filesystem.NewCollector(&config.Config{TenantID: "t-wal", SiteID: "s-wal"})
		adapt.Register(fsCol)

		// Drive WAL writes + active TRUNCATE checkpoints while supervisor samples real DB/WAL/SHM bytes and CPU rises to RESOURCE-SAVER.
		prov.setCPU(83.0, cgroup.CapacityKnown)
		const walEvents = 20
		for i := 0; i < walEvents; i++ {
			ev := &events.CanonicalEvent{
				EventID:       fmt.Sprintf("wal-ev-%d", i),
				TenantID:      "t-wal",
				SiteID:        "s-wal",
				AssetID:       db.GetDeviceID(),
				DeviceID:      db.GetDeviceID(),
				OccurredAt:    time.Now().UTC(),
				Source:        "process_collector",
				Category:      "process/start",
				Severity:      "CRITICAL",
				SchemaVersion: events.CurrentSchemaVersion,
				Metadata:      map[string]interface{}{"executable_path": "/usr/bin/benign"},
			}
			if i%5 == 0 {
				var busy, logF, ckptF int
				_ = db.GetDB().QueryRow(`PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&busy, &logF, &ckptF)
			}
			if err := q.Enqueue(ctx, ev); err != nil {
				t.Fatalf("enqueue during WAL checkpoint failed: %v", err)
			}
		}
		waitClosedLoopCondition(t, 10*time.Second, "all 20 WAL-checkpoint events scan cleanly and fsCol enters RESOURCE-SAVER", func() bool {
			total, _ := countScanStatusRows(t, db)
			return total == walEvents && fsCol.GetResourceState() == governor.StateResourceSaver
		})
		if snap := metrics.Snapshot(); !snap.DiskStorageUsedBytes.Valid || snap.DiskStorageUsedBytes.Value == 0 {
			t.Fatalf("expected valid non-zero SQLite footprint sampled across WAL checkpoints, got %+v", snap)
		}
		if _, err := db.InspectRetentionReadiness(context.Background()); err != nil {
			t.Fatalf("SQLite readiness failed after WAL checkpoint pressure: %v", err)
		}
	})

	t.Run("queue_pressure_during_cpu_saver_escalates_via_bypass", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		// Hold ingestion behind a barrier channel so we control exact queue fill.
		gate := make(chan struct{})
		defer func() {
			select {
			case <-gate:
			default:
				close(gate)
			}
		}()

		tmpDir := t.TempDir()
		db := storage.NewSQLiteStorage(filepath.Join(tmpDir, "q.db"), filepath.Join(tmpDir, "id.json"), 50*1024*1024)
		if err := db.Init(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		q := eventqueue.New(10, 4)
		defer q.Close()
		ing := ingestion.NewEngine(db, ingestion.Config{
			TenantID: "t", SiteID: "s", DeviceID: db.GetDeviceID(),
			BeforeProcess: func(ctx context.Context, _ *events.CanonicalEvent) {
				select {
				case <-gate:
				case <-ctx.Done():
				}
			},
			OnCommitted: func(ctx context.Context, ev *events.CanonicalEvent) {
				_ = det.Evaluate(context.Background(), ev)
			},
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			ing.Run(ctx, context.Background(), q.Out())
		}()
		defer func() {
			cancel()
			q.Close()
			wg.Wait()
		}()

		metrics := governor.NewGovernorMetrics(time.Now)
		adapt := governor.NewAdaptationManager()
		gov, _ := governor.NewGovernor(closedLoopProdConfig(60*time.Millisecond), time.Now, func(tr governor.Transition) {
			metrics.RecordTransition(tr)
			adapt.OnTransition(tr)
		})
		coord, _ := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
		fsCol := filesystem.NewCollector(&config.Config{TenantID: "t", SiteID: "s"})
		adapt.Register(fsCol)

		sup, _ := governor.NewSupervisor(coord, governor.SupervisorConfig{
			NormalCooldown:          25 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      40 * time.Millisecond,
			RecoveryDuration:        60 * time.Millisecond,
			RuntimeSignalsFunc: func() governor.RuntimeSignals {
				return governor.RuntimeSignals{QueueDepth: q.Depth(), QueueCapacity: q.Capacity(), NetworkState: governor.NetworkOnline}
			},
		})
		if err := sup.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer sup.Stop()
		q.SetPressureHook(func(urgent bool) { sup.TryTrigger("queue_edge", urgent) })

		// Hold CPU at 84% (RESOURCE-SAVER) first.
		prov.setCPU(84.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "CPU reaches RESOURCE-SAVER", func() bool {
			return gov.CurrentState() == governor.StateResourceSaver && fsCol.GetResourceState() == governor.StateResourceSaver
		})

		// Fill queue to 9/10 -> urgent queue_edge must escalate to EMERGENCY via bypass.
		for i := 0; i < 10; i++ {
			_ = q.Enqueue(ctx, &events.CanonicalEvent{
				EventID: fmt.Sprintf("qsaver-%d", i), TenantID: "t", SiteID: "s",
				OccurredAt: time.Now().UTC(), Source: "proc", Category: "process/start", Severity: "CRITICAL",
				SchemaVersion: events.CurrentSchemaVersion,
				Metadata:      map[string]interface{}{"executable_path": "/tmp/evil.exe"},
			})
		}
		waitClosedLoopCondition(t, 2*time.Second, "queue pressure during CPU saver escalates to EMERGENCY", func() bool {
			return gov.CurrentState() == governor.StateEmergency && fsCol.GetResourceState() == governor.StateEmergency
		})
		close(gate)
		waitClosedLoopCondition(t, 2*time.Second, "committed events scan under released gate", func() bool {
			tot, _ := countScanStatusRows(t, db)
			return tot >= 10
		})
	})

	t.Run("queue_saturation_during_emergency_preserves_accounting", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		prov.setCPU(95.0, cgroup.CapacityKnown)
		supCfg := governor.SupervisorConfig{
			NormalCooldown:          20 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      40 * time.Millisecond,
			RecoveryDuration:        60 * time.Millisecond,
		}
		// Build custom queue saturated during active EMERGENCY.
		tmpDir := t.TempDir()
		db := storage.NewSQLiteStorage(filepath.Join(tmpDir, "sat.db"), filepath.Join(tmpDir, "id.json"), 50*1024*1024)
		if err := db.Init(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		q := eventqueue.New(2, 1) // 2 ring + 1 waiter max
		defer q.Close()
		bridge := storage.NewExternalLossBridge(db, filepath.Join(tmpDir, "sidecar.json"))
		bridge.Start(context.Background())
		q.SetExternalLossSink(bridge)

		metrics := governor.NewGovernorMetrics(time.Now)
		gov, _ := governor.NewGovernor(closedLoopProdConfig(60*time.Millisecond), time.Now, func(tr governor.Transition) {
			metrics.RecordTransition(tr)
		})
		coord, _ := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{}, time.Now)
		sup, _ := governor.NewSupervisor(coord, supCfg)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_ = sup.Start(ctx)
		defer sup.Stop()
		sup.TryTrigger("initial_emergency", true)
		waitClosedLoopCondition(t, 2*time.Second, "governor in EMERGENCY", func() bool {
			return gov.CurrentState() == governor.StateEmergency
		})

		// Fill 2 slots + 1 blocked waiter, then hit ErrQueueAtCapacity on 4th.
		for i := 0; i < 2; i++ {
			if err := q.Enqueue(ctx, &events.CanonicalEvent{EventID: fmt.Sprintf("sat-%d", i), TenantID: "t", SiteID: "s", Severity: "INFO"}); err != nil {
				t.Fatalf("seed enqueue %d: %v", i, err)
			}
		}
		waiterDone := make(chan error, 1)
		go func() {
			wCtx, wCancel := context.WithTimeout(ctx, 150*time.Millisecond)
			defer wCancel()
			waiterDone <- q.Enqueue(wCtx, &events.CanonicalEvent{EventID: "sat-waiter", TenantID: "t", SiteID: "s", Severity: "INFO"})
		}()
		waitClosedLoopCondition(t, 1*time.Second, "blocked waiter entered queue", func() bool {
			return q.BlockedEnqueueAttemptsTotal() >= 1
		})
		errCap := q.Enqueue(ctx, &events.CanonicalEvent{EventID: "sat-overflow", TenantID: "t", SiteID: "s", Severity: "INFO"})
		if !errors.Is(errCap, eventqueue.ErrQueueAtCapacity) {
			t.Fatalf("expected ErrQueueAtCapacity during EMERGENCY saturation, got %v", errCap)
		}
		<-waiterDone
		_ = bridge.CloseAndFlush(context.Background())
		var extDrop int64
		if err := db.GetDB().QueryRow(`SELECT external_queue_dropped_total FROM agent_state WHERE id = 1`).Scan(&extDrop); err != nil {
			t.Fatal(err)
		}
		if extDrop < 1 {
			t.Fatalf("expected >=1 external_queue_dropped_total recorded on saturation, got %d", extDrop)
		}
	})

	t.Run("storage_unavailable_allows_independent_adaptation", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		prov.setStorageUnavailable()
		supCfg := governor.SupervisorConfig{
			NormalCooldown:          15 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      30 * time.Millisecond,
			RecoveryDuration:        50 * time.Millisecond,
		}
		// Non-zero StorageBudgetBytes + UNAVAILABLE measurement -> StorageBlocked=true, TelemetryDegraded=true, yet CPU/Queue still govern!
		h := startClosedLoopHarness(t, prov, 32, 16, 100*1024*1024, supCfg, 50*time.Millisecond)
		invCol := inventory.NewCollector(&config.Config{TenantID: "t", SiteID: "s"})
		h.adapt.Register(invCol)

		snap := h.metrics.Snapshot()
		if snap.StorageState != governor.StorageStateUnavailable || !snap.StorageBlocked || !snap.TelemetryDegraded {
			t.Fatalf("expected UNAVAILABLE storage health degradation without blocking other dimensions, got %+v", snap)
		}
		prov.setCPU(85.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "CPU adapts collector while storage measurement UNAVAILABLE", func() bool {
			return h.gov.CurrentState() == governor.StateResourceSaver && invCol.GetResourceState() == governor.StateResourceSaver
		})
		prov.setCPU(15.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "recovery to NORMAL even while storage stays UNAVAILABLE", func() bool {
			return h.gov.CurrentState() == governor.StateNormal && invCol.GetResourceState() == governor.StateNormal
		})
	})

	t.Run("estimated_and_unknown_cpu_capacity_constraints", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		supCfg := governor.SupervisorConfig{
			NormalCooldown:          15 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      30 * time.Millisecond,
			RecoveryDuration:        45 * time.Millisecond,
		}
		h := startClosedLoopHarness(t, prov, 10, 4, 0, supCfg, 45*time.Millisecond)
		fsCol := filesystem.NewCollector(&config.Config{TenantID: "t", SiteID: "s"})
		h.adapt.Register(fsCol)

		// 1. Unknown CPU capacity (valid host-affinity reading e.g. 6.28% with missing cgroup files) ->
		// invalid CPU gauge, stays NORMAL on empty queue, never false EMERGENCY.
		prov.setCPU(6.28, cgroup.CapacityUnknown)
		time.Sleep(90 * time.Millisecond)
		if st := h.gov.CurrentState(); st != governor.StateNormal {
			t.Fatalf("unknown CPU capacity must not cause false elevated state, got %s", st)
		}
		if snap := h.metrics.Snapshot(); snap.AgentCPUPercent.Valid {
			t.Fatalf("expected AgentCPUPercent.Valid=false under CapacityUnknown, got %+v", snap)
		}

		// Also verify Queue pressure still drives EMERGENCY & adapts collectors even while CPU capacity is unknown.
		provQ := newHealthyClosedLoopProvider(nil)
		provQ.setCPU(6.28, cgroup.CapacityUnknown)
		qGate := make(chan struct{})
		tmpQDir := t.TempDir()
		qDB := storage.NewSQLiteStorage(filepath.Join(tmpQDir, "qunknown.db"), filepath.Join(tmpQDir, "id.json"), 50*1024*1024)
		if err := qDB.Init(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer qDB.Close()
		qTest := eventqueue.New(10, 4)
		defer qTest.Close()
		ingQ := ingestion.NewEngine(qDB, ingestion.Config{
			TenantID: "t", SiteID: "s", DeviceID: qDB.GetDeviceID(),
			BeforeProcess: func(ctx context.Context, _ *events.CanonicalEvent) {
				select {
				case <-qGate:
				case <-ctx.Done():
				}
			},
		})
		qCtx, qCancel := context.WithCancel(context.Background())
		var qWg sync.WaitGroup
		qWg.Add(1)
		go func() { defer qWg.Done(); ingQ.Run(qCtx, context.Background(), qTest.Out()) }()
		mQ := governor.NewGovernorMetrics(time.Now)
		aQ := governor.NewAdaptationManager()
		gQ, _ := governor.NewGovernor(closedLoopProdConfig(45*time.Millisecond), time.Now, func(tr governor.Transition) {
			mQ.RecordTransition(tr)
			aQ.OnTransition(tr)
		})
		cQ, _ := governor.NewCoordinator(provQ, gQ, mQ, governor.CoordinatorConfig{}, time.Now)
		fsUnknown := filesystem.NewCollector(&config.Config{TenantID: "t", SiteID: "s"})
		aQ.Register(fsUnknown)
		sQ, _ := governor.NewSupervisor(cQ, governor.SupervisorConfig{
			NormalCooldown: 15 * time.Millisecond, EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling: 30 * time.Millisecond, RecoveryDuration: 45 * time.Millisecond,
			RuntimeSignalsFunc: func() governor.RuntimeSignals {
				return governor.RuntimeSignals{QueueDepth: qTest.Depth(), QueueCapacity: qTest.Capacity(), NetworkState: governor.NetworkOnline}
			},
		})
		_ = sQ.Start(qCtx)
		qTest.SetPressureHook(func(urgent bool) { sQ.TryTrigger("queue_edge", urgent) })
		for i := 0; i < 10; i++ {
			_ = qTest.Enqueue(qCtx, &events.CanonicalEvent{EventID: fmt.Sprintf("uq-%d", i), TenantID: "t", SiteID: "s", Severity: "INFO"})
		}
		waitClosedLoopCondition(t, 2*time.Second, "queue pressure adapts collector under CapacityUnknown", func() bool {
			return gQ.CurrentState() == governor.StateEmergency && fsUnknown.GetResourceState() == governor.StateEmergency
		})
		close(qGate)
		qCancel()
		qTest.Close()
		qWg.Wait()
		_ = sQ.Stop()

		// 2. Estimated CPU capacity -> 92% escalates conservatively & adapts collector; cannot clear EMERGENCY until CapacityKnown!
		prov.setCPU(92.0, cgroup.CapacityEstimated)
		waitClosedLoopCondition(t, 2*time.Second, "CapacityEstimated 92% adapts collector to EMERGENCY", func() bool {
			return h.gov.CurrentState() == governor.StateEmergency && fsCol.GetResourceState() == governor.StateEmergency
		})
		prov.setCPU(5.0, cgroup.CapacityEstimated)
		time.Sleep(110 * time.Millisecond) // > RecoveryDuration (45ms)
		if st := h.gov.CurrentState(); st != governor.StateEmergency {
			t.Fatalf("CapacityEstimated must conservatively hold EMERGENCY rather than prematurely recovering, got %s", st)
		}

		// 3. Restoring CapacityKnown permits clean recovery.
		prov.setCPU(5.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 2*time.Second, "CapacityKnown allows recovery to NORMAL", func() bool {
			return h.gov.CurrentState() == governor.StateNormal && fsCol.GetResourceState() == governor.StateNormal
		})

		sigs := collectSignals(h.healthCh)
		var sawUnverified, sawVerified bool
		for _, s := range sigs {
			if s.Type == health.SignalTypeCPUCapacityUnverified && s.State == health.CPUStateCapacityUnverified {
				sawUnverified = true
			}
			if s.Type == health.SignalTypeCPUCapacityUnverified && s.State == health.CPUStateCapacityVerified {
				sawVerified = true
			}
		}
		if !sawUnverified || !sawVerified {
			t.Fatalf("expected both CPU_CAPACITY_UNVERIFIED and CPU_CAPACITY_VERIFIED health signals, got unverified=%v verified=%v", sawUnverified, sawVerified)
		}
	})

	t.Run("recovery_after_burst_workload_ends", func(t *testing.T) {
		prov := newHealthyClosedLoopProvider(nil)
		supCfg := governor.SupervisorConfig{
			NormalCooldown:          15 * time.Millisecond,
			EmergencyBypassCooldown: 10 * time.Millisecond,
			SupervisoryCeiling:      35 * time.Millisecond,
			RecoveryDuration:        60 * time.Millisecond,
		}
		h := startClosedLoopHarness(t, prov, 20, 10, 0, supCfg, 60*time.Millisecond)
		watchDir := t.TempDir()
		invCol := inventory.NewCollector(&config.Config{
			TenantID: "tenant-closed-loop", SiteID: "site-closed-loop",
			MonitorPaths: []string{watchDir}, InventoryInterval: "25ms",
		})
		fsCol := filesystem.NewCollector(&config.Config{
			TenantID: "tenant-closed-loop", SiteID: "site-closed-loop",
			MonitorPaths: []string{watchDir},
		})
		h.adapt.Register(invCol)
		h.adapt.Register(fsCol)

		colOut := make(chan *events.CanonicalEvent, 64)
		colCtx, colCancel := context.WithCancel(context.Background())
		defer colCancel()
		if err := invCol.Start(colCtx, colOut); err != nil {
			t.Fatal(err)
		}
		defer invCol.Stop()
		if err := fsCol.Start(colCtx, colOut); err != nil {
			t.Fatal(err)
		}
		defer fsCol.Stop()
		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			for {
				select {
				case <-colCtx.Done():
					return
				case <-colOut:
				}
			}
		}()
		defer func() {
			colCancel()
			<-drainDone
		}()

		// Drive burst CPU + enqueue burst events into SQLite, pushing Governor into EMERGENCY.
		prov.setCPU(94.0, cgroup.CapacityKnown)
		for i := 0; i < 15; i++ {
			if err := h.eventQ.Enqueue(context.Background(), &events.CanonicalEvent{
				EventID: fmt.Sprintf("burst-rec-%d", i), TenantID: "tenant-closed-loop", SiteID: "site-closed-loop",
				OccurredAt: time.Now().UTC(), Source: "process_collector", Category: "process/start", Severity: "CRITICAL",
				SchemaVersion: events.CurrentSchemaVersion,
				Metadata:      map[string]interface{}{"executable_path": "/usr/bin/benign"},
			}); err != nil {
				t.Fatalf("burst enqueue %d: %v", i, err)
			}
		}
		waitClosedLoopCondition(t, 2*time.Second, "collectors enter EMERGENCY during burst", func() bool {
			return h.gov.CurrentState() == governor.StateEmergency &&
				fsCol.GetResourceState() == governor.StateEmergency &&
				invCol.GetResourceState() == governor.StateEmergency
		})

		// End burst workload & drop CPU -> queue drains and collectors recover back to NORMAL.
		prov.setCPU(12.0, cgroup.CapacityKnown)
		waitClosedLoopCondition(t, 3*time.Second, "post-burst recovery restores NORMAL state and scans all burst events", func() bool {
			tot, _ := countScanStatusRows(t, h.db)
			return tot == 15 &&
				h.gov.CurrentState() == governor.StateNormal &&
				fsCol.GetResourceState() == governor.StateNormal &&
				invCol.GetResourceState() == governor.StateNormal
		})
	})
}
