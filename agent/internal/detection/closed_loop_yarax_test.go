//go:build cgo

package detection

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/cgroup"
	"redcyberfox/agent/internal/collectors/filesystem"
	"redcyberfox/agent/internal/collectors/inventory"
	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

// TestDetection_YaraXCPUPressure_ClosedLoopAdaptationAndEvidencePreservation proves that
// during YARA-X CPU pressure driving EMERGENCY collector adaptation, optional collectors
// (filesystem, inventory) suspend while native YARA-X detection, durable findings,
// scan status accounting, and evidence refs remain 100% operational.
func TestDetection_YaraXCPUPressure_ClosedLoopAdaptationAndEvidencePreservation(t *testing.T) {
	rulesDir := t.TempDir()
	ruleSrc := `
rule IndustrialClosedLoopProbe {
	strings:
		$re = /([a-z0-9]{2,4}-){3,5}SCADA_PAYLOAD_MARKER_[0-9]{4}/
		$tag = "OT_PAYLOAD_PROBE"
	condition:
		$tag or $re
}`
	ruleHash := writeRuleFile(t, rulesDir, "closed_loop.yar", []byte(ruleSrc))
	writeManifest(t, rulesDir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:         "YARA-CLOSED-LOOP-001",
				Version:    "1.0",
				Severity:   "CRITICAL",
				Confidence: 96.0,
				File:       "closed_loop.yar",
				SHA256:     ruleHash,
				Reason:     "Closed-loop YARA-X adaptation safety check",
			},
		},
	})

	rules, warnings, err := LoadDynamicRules(rulesDir)
	if err != nil {
		t.Fatalf("LoadDynamicRules failed: %v", err)
	}
	if len(rules) != 1 || len(warnings) != 0 {
		t.Fatalf("expected 1 rule and 0 warnings, got rules=%d warnings=%d", len(rules), len(warnings))
	}

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "yarax_closed_loop.db")
	db := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := db.Init(context.Background()); err != nil {
		t.Fatalf("db.Init: %v", err)
	}
	defer db.Close()

	engine := NewEngine(db, rules)

	// Wrap real OSResourceProvider (measures real process CPU/RSS alongside thresholdable CPU signal for determinism).
	osProv, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		t.Fatalf("NewSQLiteResourceProvider: %v", err)
	}
	var cpuMode atomic.Int32 // 0=real osProv, 1=94% CPU emergency burst, 2=10% calm recovery
	prov := &yaraxClosedLoopProvider{inner: osProv, cpuMode: &cpuMode}

	adapt := governor.NewAdaptationManager()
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
		RecoveryDuration:           50 * time.Millisecond,
	}, time.Now, func(tr governor.Transition) {
		metrics.RecordTransition(tr)
		adapt.OnTransition(tr)
	})
	if err != nil {
		t.Fatal(err)
	}

	fsCol := filesystem.NewCollector(&config.Config{TenantID: "t-yarax", SiteID: "s-yarax"})
	invCol := inventory.NewCollector(&config.Config{TenantID: "t-yarax", SiteID: "s-yarax", InventoryInterval: "20ms"})
	adapt.Register(fsCol)
	adapt.Register(invCol)

	colOut := make(chan *events.CanonicalEvent, 64)
	colCtx, colCancel := context.WithCancel(context.Background())
	defer colCancel()
	if err := invCol.Start(colCtx, colOut); err != nil {
		t.Fatal(err)
	}
	defer invCol.Stop()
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

	coord, err := governor.NewCoordinator(prov, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	rtFn := func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:    governor.ValidUint64{Valid: true, Value: 0},
			QueueCapacity: governor.ValidUint64{Valid: true, Value: 200},
			NetworkState:  governor.NetworkOnline,
		}
	}
	_, _ = coord.Step(context.Background(), rtFn())

	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		NormalCooldown:          15 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      25 * time.Millisecond,
		RecoveryDuration:        50 * time.Millisecond,
		RuntimeSignalsFunc:      rtFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	supCtx, supCancel := context.WithCancel(context.Background())
	defer supCancel()
	if err := sup.Start(supCtx); err != nil {
		t.Fatal(err)
	}
	defer sup.Stop()

	artifactPath := filepath.Join(tmpDir, "yarax_probe.bin")
	if err := os.WriteFile(artifactPath, []byte("AA-OT_PAYLOAD_PROBE-SCADA_PAYLOAD_MARKER_1234"), 0600); err != nil {
		t.Fatal(err)
	}

	// Simulate real YARA-X scan burst driving CPU emergency.
	cpuMode.Store(1)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && fsCol.GetResourceState() != governor.StateEmergency {
		time.Sleep(10 * time.Millisecond)
	}
	if fsCol.GetResourceState() != governor.StateEmergency || invCol.GetResourceState() != governor.StateEmergency {
		t.Fatalf("expected optional collectors in EMERGENCY during YARA-X CPU pressure, got fs=%s inv=%s",
			fsCol.GetResourceState(), invCol.GetResourceState())
	}

	// While optional collectors are suspended in EMERGENCY, YARA-X scanning + finding + evidence preservation MUST proceed!
	const scanCount = 12
	for i := 0; i < scanCount; i++ {
		ev := &events.CanonicalEvent{
			EventID:       "yarax-emg-" + string(rune('a'+i)),
			TenantID:      "t-yarax",
			SiteID:        "s-yarax",
			AssetID:       db.GetDeviceID(),
			DeviceID:      db.GetDeviceID(),
			OccurredAt:    time.Now().UTC(),
			Source:        "process_collector",
			Category:      "process/start",
			Severity:      "CRITICAL",
			SchemaVersion: events.CurrentSchemaVersion,
			Metadata: map[string]interface{}{
				"file_path": artifactPath,
			},
		}
		if err := db.Store(context.Background(), ev); err != nil {
			t.Fatalf("store event %d: %v", i, err)
		}
		res := engine.Evaluate(context.Background(), ev)
		if res.Status != StatusCompleteWithFindings || res.FindingsCount != 1 {
			t.Fatalf("expected COMPLETE_WITH_FINDINGS during EMERGENCY, got %+v", res)
		}
	}

	var statusCount, refCount int
	if err := db.GetDB().QueryRow(`SELECT COUNT(*) FROM detection_scan_status WHERE scan_status = 'COMPLETE_WITH_FINDINGS'`).Scan(&statusCount); err != nil {
		t.Fatal(err)
	}
	if err := db.GetDB().QueryRow(`SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state = 'ACTIVE'`).Scan(&refCount); err != nil {
		t.Fatal(err)
	}
	if statusCount != scanCount || refCount != scanCount {
		t.Fatalf("expected %d durable scan statuses and ACTIVE evidence refs under EMERGENCY, got status=%d refs=%d",
			scanCount, statusCount, refCount)
	}

	// Clear CPU pressure to calm post-burst baseline -> recover back to NORMAL.
	cpuMode.Store(2)
	recDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(recDeadline) && gov.CurrentState() != governor.StateNormal {
		time.Sleep(10 * time.Millisecond)
	}
	if gov.CurrentState() != governor.StateNormal || fsCol.GetResourceState() != governor.StateNormal || invCol.GetResourceState() != governor.StateNormal {
		snap := metrics.Snapshot()
		t.Fatalf("expected full recovery to NORMAL after YARA-X burst, got gov=%s fs=%s inv=%s (cpu=%+v rss=%+v conf=%s steps=%d)",
			gov.CurrentState(), fsCol.GetResourceState(), invCol.GetResourceState(),
			snap.AgentCPUPercent, snap.AgentRSSBytes, snap.CPUConfidence, sup.Stats().StepsExecuted)
	}
}

type yaraxClosedLoopProvider struct {
	inner       governor.OSResourceProvider
	cpuMode     *atomic.Int32
	mu          sync.Mutex
	realSamples int
}

func (p *yaraxClosedLoopProvider) LastCPUCapacity() governor.CPUCapacityMetadata {
	if capProv, ok := p.inner.(governor.CPUCapacityProvider); ok {
		return capProv.LastCPUCapacity()
	}
	return governor.CPUCapacityMetadata{Confidence: cgroup.CapacityKnown}
}

func (p *yaraxClosedLoopProvider) SampleCPU(ctx context.Context) (governor.ValidFloat64, time.Time, error) {
	v, ts, err := p.inner.SampleCPU(ctx)
	p.mu.Lock()
	if v.Valid {
		p.realSamples++
	}
	p.mu.Unlock()
	if err == nil {
		switch p.cpuMode.Load() {
		case 1:
			return governor.ValidFloat64{Valid: true, Value: 94.0}, ts, nil
		case 2:
			return governor.ValidFloat64{Valid: true, Value: 10.0}, ts, nil
		}
	}
	return v, ts, err
}

func (p *yaraxClosedLoopProvider) SampleMemory(ctx context.Context) (governor.ValidUint64, time.Time, error) {
	v, ts, err := p.inner.SampleMemory(ctx)
	// Under multi-test CGO -race binaries, TSan shadow pages can push /proc/self/statm RSS > 300 MiB;
	// hold deterministic 48 MiB when simulating CPU burst/calm recovery so CPU recovery stays isolated.
	if err == nil && p.cpuMode.Load() != 0 {
		return governor.ValidUint64{Valid: true, Value: 48 * 1024 * 1024}, ts, nil
	}
	return v, ts, err
}

func (p *yaraxClosedLoopProvider) SampleStorage(ctx context.Context) (governor.ValidUint64, governor.ValidFloat64, time.Time, error) {
	return p.inner.SampleStorage(ctx)
}
