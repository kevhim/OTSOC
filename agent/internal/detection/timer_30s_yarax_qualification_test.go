//go:build cgo

package detection

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/governor"
	"redcyberfox/pkg/events"
)

func TestQualification_Full30sSupervisoryCeiling_ActiveYaraX(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping full 30s YARA-X supervisory ceiling test in -short mode")
	}

	rulesDir := t.TempDir()
	ruleSrc := `
rule ActiveYaraXCilngProbe {
	strings:
		$re = /([a-z0-9]{2,5}-){2,5}ICS_CEILING_PROBE_[0-9]{4}/
		$tag = "OT_ACTIVE_YARAX_PROBE"
	condition:
		$tag or $re
}`
	ruleHash := writeRuleFile(t, rulesDir, "ceiling_probe.yar", []byte(ruleSrc))
	writeManifest(t, rulesDir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:         "YARA-QUAL-30S-001",
				Version:    "1.0",
				Severity:   "CRITICAL",
				Confidence: 95.0,
				File:       "ceiling_probe.yar",
				SHA256:     ruleHash,
				Reason:     "Active YARA-X 30s ceiling probe",
			},
		},
	})

	rules, warnings, err := LoadDynamicRules(rulesDir)
	if err != nil || len(rules) != 1 || len(warnings) != 0 {
		t.Fatalf("LoadDynamicRules failed: rules=%d warnings=%d err=%v", len(rules), len(warnings), err)
	}
	engine := NewEngine(&mockStorage{}, rules)

	dbFile := filepath.Join(t.TempDir(), "agent_30s_yara.db")
	if err := os.WriteFile(dbFile, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	osProv, err := governor.NewOSResourceProvider([]string{dbFile}, time.Now)
	if err != nil {
		t.Fatal(err)
	}

	gov, _ := governor.NewGovernor(governor.Config{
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
		RecoveryDuration:           governor.DefaultSupervisorRecoveryDuration,
	}, time.Now, nil)

	metrics := governor.NewGovernorMetrics(time.Now)
	coord, _ := governor.NewCoordinator(osProv, gov, metrics, governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
	sigsFn := func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:    governor.ValidUint64{Valid: true, Value: 0},
			QueueCapacity: governor.ValidUint64{Valid: true, Value: 200},
			NetworkState:  governor.NetworkUnknown,
		}
	}
	if _, err := coord.Step(context.Background(), sigsFn()); err != nil && !errors.Is(err, governor.ErrMissingStorageBudget) {
		t.Fatal(err)
	}

	ceilingFired := make(chan time.Time, 4)
	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		// Exact production 30s SupervisoryCeiling; zero manual TryTrigger during run!
		RuntimeSignalsFunc: sigsFn,
		OnStep: func(res governor.StepResult, _ error) {
			select {
			case ceilingFired <- time.Now():
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	artPath := filepath.Join(t.TempDir(), "active_payload.bin")
	payload := make([]byte, 32*1024)
	copy(payload[len(payload)-28:], []byte("OT_ACTIVE_YARAX_PROBE"))
	if err := os.WriteFile(artPath, payload, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Continuously run live YARA-X scans while Supervisor waits exclusively on its 30s ceiling timer.
	scanStop := make(chan struct{})
	var scansTotal, matchedTotal atomic.Uint64
	var scanWg sync.WaitGroup
	for g := 0; g < 2; g++ {
		scanWg.Add(1)
		go func(id int) {
			defer scanWg.Done()
			for i := 0; ; i++ {
				select {
				case <-scanStop:
					return
				default:
				}
				res := engine.Evaluate(ctx, &events.CanonicalEvent{
					EventID:       fmt.Sprintf("11111111-1111-4000-8000-%012d", i+id*1000000),
					TenantID:      "tenant-qual",
					SiteID:        "site-qual",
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
				scansTotal.Add(1)
				if res != nil && res.FindingsCount > 0 {
					matchedTotal.Add(1)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}(g)
	}

	startedAt := time.Now()
	scheduled := startedAt.Add(governor.DefaultSupervisorCeilingInterval)
	if err := sup.Start(ctx); err != nil {
		close(scanStop)
		scanWg.Wait()
		t.Fatal(err)
	}

	var firedAt time.Time
	select {
	case firedAt = <-ceilingFired:
	case <-time.After(35 * time.Second):
		close(scanStop)
		scanWg.Wait()
		_ = sup.Stop()
		t.Fatal("30s supervisory ceiling did not fire during active YARA-X workload")
	}

	close(scanStop)
	scanWg.Wait()
	if err := sup.Stop(); err != nil {
		t.Fatal(err)
	}

	drift := firedAt.Sub(scheduled)
	snap := metrics.Snapshot()
	if matchedTotal.Load() == 0 || !snap.AgentCPUPercent.Valid || sup.Stats().SupervisoryBeats == 0 {
		t.Fatalf("unexpected YARA-X 30s qualification state: matches=%d cpu=%+v stats=%+v", matchedTotal.Load(), snap.AgentCPUPercent, sup.Stats())
	}
	t.Logf("YARA-X 30s CEILING (%s/%s): scheduled=%s actual=%s drift=%v scans=%d matches=%d cpu=%.2f%% rss=%dMiB beats=%d",
		runtime.GOOS, runtime.GOARCH, scheduled.Format(time.RFC3339Nano), firedAt.Format(time.RFC3339Nano), drift,
		scansTotal.Load(), matchedTotal.Load(), snap.AgentCPUPercent.Value, snap.AgentRSSBytes.Value/(1024*1024), sup.Stats().SupervisoryBeats)
}
