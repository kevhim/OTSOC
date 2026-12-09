package qualification

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestValidateRunConfig_Guardrails(t *testing.T) {
	extDir := filepath.Join(t.TempDir(), "external_evidence")
	repoRoot := filepath.Join(t.TempDir(), "repo")
	insideRepo := filepath.Join(repoRoot, "docs", "evidence")

	base := RunConfig{
		Scenario:          ScenarioExtremeBurst5m,
		EvidenceDir:       extDir,
		RepoRoot:          repoRoot,
		OptIn:             true,
		unitTestBypassEnv: true,
	}

	// 1. Requires OptIn flag
	noOpt := base
	noOpt.OptIn = false
	if _, err := noOpt.Validate(); err == nil {
		t.Fatal("expected error when OptIn=false")
	}

	// 2. Requires OTSOC_QUALIFY_OPT_IN=1 when env check is enabled
	envReq := base
	envReq.unitTestBypassEnv = false
	t.Setenv(OptInEnvVar, "")
	if _, err := envReq.Validate(); err == nil {
		t.Fatal("expected error when OTSOC_QUALIFY_OPT_IN is not 1")
	}

	// 3. Requires non-empty absolute EvidenceDir outside RepoRoot
	inside := base
	inside.EvidenceDir = insideRepo
	if _, err := inside.Validate(); err == nil {
		t.Fatal("expected error when EvidenceDir is inside RepoRoot")
	}
	rel := base
	rel.EvidenceDir = "relative/evidence"
	if _, err := rel.Validate(); err == nil {
		t.Fatal("expected error when EvidenceDir is relative")
	}

	// 4. Rejects duration out of bounds
	badDur := base
	badDur.unitTestSpecAlterFn = func(s *ScenarioSpec) { s.RequiredDuration = 0 }
	if _, err := badDur.Validate(); err == nil {
		t.Fatal("expected error when RequiredDuration is 0")
	}
	overMax := base
	overMax.unitTestSpecAlterFn = func(s *ScenarioSpec) { s.RequiredDuration = MaxHardDuration + time.Minute }
	if _, err := overMax.Validate(); err == nil {
		t.Fatal("expected error when RequiredDuration exceeds MaxHardDuration")
	}

	// 5. Blocks Scenarios 5 & 6 cleanly without central DB / native YARA-X
	s5 := base
	s5.Scenario = ScenarioOfflineReconnect4h
	if _, err := s5.Validate(); err == nil {
		t.Fatal("expected Scenario 5 to fail closed when central DB verify is unavailable")
	}
	s6 := base
	s6.Scenario = ScenarioPositiveYaraX30m
	if _, err := s6.Validate(); err == nil {
		t.Fatal("expected Scenario 6 to fail closed when native libyara_x_capi is required")
	}

	// 6. Valid external config succeeds
	spec, err := base.Validate()
	if err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if spec.RequiredDuration != 5*time.Minute || spec.ExpectedGeneratedEvents != 6000 {
		t.Fatalf("unexpected Scenario 4 spec: %+v", spec)
	}
}

func TestScenarioSchedules_MatchDocumentedSpecs(t *testing.T) {
	s3, err := LookupScenario(ScenarioStandardBurst15m)
	if err != nil {
		t.Fatal(err)
	}
	if s3.RequiredDuration != 15*time.Minute || s3.ExpectedGeneratedEvents != 30000 || len(s3.Windows) != 20 {
		t.Fatalf("unexpected Scenario 3 schedule: dur=%v events=%d windows=%d", s3.RequiredDuration, s3.ExpectedGeneratedEvents, len(s3.Windows))
	}

	s4, err := LookupScenario(ScenarioExtremeBurst5m)
	if err != nil {
		t.Fatal(err)
	}
	burstCount := 0
	var plannedEvents int
	for _, w := range s4.Windows {
		if w.IsBurst {
			burstCount++
			if w.End-w.Start != 10*time.Second || w.TargetEPS != 200 {
				t.Fatalf("unexpected burst window %+v", w)
			}
		}
		plannedEvents += int(float64(w.TargetEPS) * (w.End - w.Start).Seconds())
	}
	if burstCount != 3 || plannedEvents != 6000 || s4.RequiredDuration != 5*time.Minute {
		t.Fatalf("unexpected Scenario 4 totals: bursts=%d events=%d dur=%v", burstCount, plannedEvents, s4.RequiredDuration)
	}
}

func TestCgroupParsing_CPUQuotaAndMemory(t *testing.T) {
	if cores, ok := parseCgroupCPUMax("200000 100000"); !ok || cores != 2.0 {
		t.Fatalf("expected 2.0 cores from cpu.max, got cores=%v ok=%v", cores, ok)
	}
	if _, ok := parseCgroupCPUMax("max 100000"); ok {
		t.Fatal("expected max cpu.max to report unavailable finite quota")
	}
	pct, ok := ComputeCgroupCPUPercent(100, 400, 3.0, 2.0)
	if !ok || pct < 49.9 || pct > 50.1 {
		t.Fatalf("expected ~50%% utilization for 3s ticks across 3s wall on 2 cores, got %.4f (ok=%v)", pct, ok)
	}
	if rss, ok := parseProcStatmRSS("1234 512 100 0 0 0 0", 4096); !ok || rss != 512*4096 {
		t.Fatalf("unexpected RSS parse result: rss=%d ok=%v", rss, ok)
	}
}

func TestRunScenario_UnitEndToEndReconciliationAndArtifacts(t *testing.T) {
	extDir := filepath.Join(t.TempDir(), "external_qual_evidence")
	repoRoot := filepath.Join(t.TempDir(), "repo")

	cfg := RunConfig{
		Scenario:          ScenarioExtremeBurst5m,
		EvidenceDir:       extDir,
		RepoRoot:          repoRoot,
		OptIn:             true,
		SourceRevision:    "b1eb022e809aa33379957a5ab3d06cb9b79c61e7",
		SourceDirty:       false,
		GoVersion:         "go-test",
		SamplingInterval:  100 * time.Millisecond,
		unitTestBypassEnv: true,
		unitTestSpecAlterFn: func(s *ScenarioSpec) {
			// Unit test ONLY: exercise full artifact/reconciliation/pipeline wiring cleanly without 5m CI wait.
			s.RequiredDuration = 350 * time.Millisecond
			s.ExpectedGeneratedEvents = 10
			s.Windows = []RateWindow{
				{Name: "unit_burst", Start: 0, End: 100 * time.Millisecond, TargetEPS: 100, IsBurst: true, BurstIndex: 1},
				{Name: "unit_drain", Start: 100 * time.Millisecond, End: 350 * time.Millisecond, TargetEPS: 0},
			}
		},
	}

	res, err := RunScenario(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunScenario failed: %v", err)
	}

	if res.StorageBudgetBytesSetting != 0 || res.DegradedSamples == 0 {
		t.Fatalf("expected StorageBudgetBytes=0 degraded sampling preserved, got budget=%d degraded=%d/%d",
			res.StorageBudgetBytesSetting, res.DegradedSamples, res.TotalSamples)
	}
	if !res.Reconciliation.PipelineConservationValid || !res.Reconciliation.IngestionReconciliationValid {
		t.Fatalf("expected clean reconciliation, got %+v errors=%v", res.Reconciliation, res.Errors)
	}
	if res.Reconciliation.EventSourceClassification != EventSourceClassificationSynthetic || res.Reconciliation.PGDurabilityVerified {
		t.Fatalf("unexpected provenance flags in reconciliation: %+v", res.Reconciliation)
	}

	requiredFiles := []string{
		"run_manifest.json",
		"environment.json",
		"provenance.json",
		"summary.json",
		"event_reconciliation.json",
		"burst_summary.json",
		"errors.json",
		"measurements.jsonl",
		"resource_report.json",
		"SHA256SUMS.txt",
	}
	for _, fn := range requiredFiles {
		st, statErr := os.Stat(filepath.Join(res.RunDir, fn))
		if statErr != nil || st.Size() == 0 {
			t.Fatalf("missing or empty required artifact %s: err=%v", fn, statErr)
		}
	}

	shaRaw, err := os.ReadFile(filepath.Join(res.RunDir, "SHA256SUMS.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(shaRaw), "run_manifest.json") || !strings.Contains(string(shaRaw), "event_reconciliation.json") {
		t.Fatalf("SHA256SUMS.txt missing expected entries:\n%s", string(shaRaw))
	}
}
