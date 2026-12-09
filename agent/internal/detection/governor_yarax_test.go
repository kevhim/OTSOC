//go:build cgo

package detection

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/governor"
	"redcyberfox/pkg/events"
)

func TestDetection_YaraXWorkloadTriggersGovernorSupervisor(t *testing.T) {
	rulesDir := t.TempDir()
	// Compute-heavy YARA-X regex rule to exercise real libyara_x_capi scanning CPU work
	// bounded cleanly by PerRuleScanTimeout while OSResourceProvider + Supervisor monitor CPU.
	ruleSrc := `
rule IndustrialPayloadStress {
	strings:
		$re = /([a-z0-9]{2,4}-){3,6}SCADA_PAYLOAD_MARKER_[0-9]{4}/
		$tag = "OT_PAYLOAD_PROBE"
	condition:
		$tag or $re
}`
	ruleHash := writeRuleFile(t, rulesDir, "stress.yar", []byte(ruleSrc))
	writeManifest(t, rulesDir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:         "YARA-SUPERVISOR-001",
				Version:    "1.0",
				Severity:   "CRITICAL",
				Confidence: 95.0,
				File:       "stress.yar",
				SHA256:     ruleHash,
				Reason:     "Industrial payload marker test",
			},
		},
	})

	rules, warnings, err := LoadDynamicRules(rulesDir)
	if err != nil {
		t.Fatalf("LoadDynamicRules failed: %v", err)
	}
	if len(rules) != 1 || len(warnings) != 0 {
		t.Fatalf("expected 1 compiled YARA-X rule and 0 warnings, got rules=%d warnings=%d", len(rules), len(warnings))
	}

	store := &mockStorage{}
	engine := NewEngine(store, rules)
	dbFile := filepath.Join(t.TempDir(), "agent.db")
	if err := os.WriteFile(dbFile, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	osProv, err := governor.NewOSResourceProvider([]string{dbFile}, time.Now)
	if err != nil {
		t.Fatalf("NewOSResourceProvider failed: %v", err)
	}

	// Prime CPU baseline sample cleanly via Coordinator.Step #1.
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
		RecoveryDuration:           30 * time.Second,
	}, time.Now, nil)
	if err != nil {
		t.Fatal(err)
	}
	metrics := governor.NewGovernorMetrics(time.Now)
	coord, err := governor.NewCoordinator(osProv, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	sigsFn := func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:    governor.ValidUint64{Valid: true, Value: 0},
			QueueCapacity: governor.ValidUint64{Valid: true, Value: 200},
			NetworkState:  governor.NetworkUnknown,
		}
	}
	if _, err := coord.Step(context.Background(), sigsFn()); err != nil && !errors.Is(err, governor.ErrMissingStorageBudget) {
		t.Fatalf("baseline coordinator step failed: %v", err)
	}

	var maxCPU atomic.Int64 // percent * 100
	var evalCount atomic.Uint64
	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		NormalCooldown:          25 * time.Millisecond,
		EmergencyBypassCooldown: 10 * time.Millisecond,
		SupervisoryCeiling:      40 * time.Millisecond,
		RecoveryDuration:        40 * time.Millisecond,
		RuntimeSignalsFunc:      sigsFn,
		OnStep: func(res governor.StepResult, _ error) {
			evalCount.Add(1)
			if res.EvaluatedDimensions.CPU {
				scaled := int64(res.Signals.CPUUtilizationPercent * 100)
				for {
					prev := maxCPU.Load()
					if scaled <= prev || maxCPU.CompareAndSwap(prev, scaled) {
						break
					}
				}
			}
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

	// Execute real YARA-X rule scanning workload across temporary payload artifacts
	// while Supervisor triggers periodic batch hints and real CPU measurements.
	artDir := t.TempDir()
	payload := make([]byte, 32*1024)
	copy(payload[len(payload)-32:], []byte("OT_PAYLOAD_PROBE"))
	var matched atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			artPath := filepath.Join(artDir, fmt.Sprintf("payload-%d.bin", id))
			if err := os.WriteFile(artPath, payload, 0600); err != nil {
				t.Errorf("write artifact failed: %v", err)
				return
			}
			for i := 0; i < 15; i++ {
				res := engine.Evaluate(ctx, &events.CanonicalEvent{
					EventID:       fmt.Sprintf("yara-%d-%d", id, i),
					TenantID:      "tenant-test",
					SiteID:        "site-test",
					OccurredAt:    time.Now().UTC(),
					Category:      "filesystem",
					Source:        "filesystem",
					Action:        "FILE_CREATE",
					Severity:      "INFO",
					SchemaVersion: events.CurrentSchemaVersion,
					Metadata: map[string]interface{}{
						"file_path": artPath,
					},
				})
				if res != nil && res.FindingsCount > 0 {
					matched.Add(1)
				}
				if i%5 == 0 {
					sup.TryTrigger("yara_batch", false)
				}
			}
		}(g)
	}
	wg.Wait()

	// Wait briefly to ensure at least one post-burst Supervisor step completes.
	deadline := time.Now().Add(5 * time.Second)
	for evalCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if matched.Load() != 60 {
		t.Fatalf("expected all 60 real YARA-X scans to match, got %d", matched.Load())
	}
	if evalCount.Load() == 0 {
		t.Fatal("expected Supervisor to evaluate CPU samples during YARA-X workload")
	}
	snap := metrics.Snapshot()
	if !snap.AgentCPUPercent.Valid {
		t.Fatalf("expected valid OS CPU measurement during YARA-X workload, got %+v", snap.AgentCPUPercent)
	}
	t.Logf("Native YARA-X workload: 60 real scans matched, steps=%d, peakCPU=%.2f%% (latest=%.2f%%, rss=%d MiB)",
		evalCount.Load(), float64(maxCPU.Load())/100.0, snap.AgentCPUPercent.Value, snap.AgentRSSBytes.Value/(1024*1024))
}
