package qualification

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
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

func TestRunScenario_ProductionSupervisorClosedLoopAdaptationAndRecovery(t *testing.T) {
	extDir := filepath.Join(t.TempDir(), "external_qual_prod")
	repoRoot := filepath.Join(t.TempDir(), "repo")

	cfg := RunConfig{
		Scenario:                   ScenarioExtremeBurst5m,
		GovernorMode:               GovernorModeProduction,
		EvidenceDir:                extDir,
		RepoRoot:                   repoRoot,
		OptIn:                      true,
		SourceRevision:             "4be3ea8c2131bbf09100bad256ea60831bf23a14",
		SourceDirty:                true,
		GoVersion:                  "go-test",
		SamplingInterval:           40 * time.Millisecond,
		CollectorInventoryInterval: 30 * time.Millisecond,
		CollectorFSProbeInterval:   20 * time.Millisecond,
		unitTestBypassEnv:          true,
		unitTestSpecAlterFn: func(s *ScenarioSpec) {
			s.RequiredDuration = 1200 * time.Millisecond
			s.ExpectedGeneratedEvents = 80
			s.Windows = []RateWindow{
				{Name: "unit_burst_sat", Start: 0, End: 250 * time.Millisecond, TargetEPS: 320, IsBurst: true, BurstIndex: 1},
				{Name: "unit_recovery_tail", Start: 250 * time.Millisecond, End: 1200 * time.Millisecond, TargetEPS: 0},
			}
		},
		unitTestSupervisorCfgFn: func(sc *governor.SupervisorConfig) {
			sc.NormalCooldown = 25 * time.Millisecond
			sc.EmergencyBypassCooldown = 15 * time.Millisecond
			sc.SupervisoryCeiling = 60 * time.Millisecond
			sc.RecoveryDuration = 80 * time.Millisecond
		},
	}

	res, err := RunScenario(context.Background(), cfg)
	if err != nil {
		t.Fatalf("RunScenario failed: %v", err)
	}
	if res.GovernorMode != GovernorModeProduction {
		t.Fatalf("expected production_supervisor mode, got %q", res.GovernorMode)
	}
	if res.Supervisor == nil || res.Supervisor.StepsExecuted == 0 {
		t.Fatalf("expected active Supervisor steps in production mode, got %+v", res.Supervisor)
	}
	if !res.Reconciliation.PipelineConservationValid {
		t.Fatalf("expected 100%% event conservation, got %+v errors=%v", res.Reconciliation, res.Errors)
	}
	if res.CollectorAdaptation == nil || !res.CollectorAdaptation.Enabled {
		t.Fatalf("expected live collector adaptation summary, got %+v", res.CollectorAdaptation)
	}
	if len(res.CollectorAdaptation.RegisteredCollectors) != 2 || len(res.CollectorAdaptation.UnthrottledCriticalCollectors) != 3 {
		t.Fatalf("unexpected collector registration inventory: %+v", res.CollectorAdaptation)
	}
	if _, err := os.Stat(filepath.Join(res.RunDir, "supervisor_steps.jsonl")); err != nil {
		t.Fatalf("expected supervisor_steps.jsonl artifact: %v", err)
	}
	shaRaw, err := os.ReadFile(filepath.Join(res.RunDir, "SHA256SUMS.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(shaRaw), "supervisor_steps.jsonl") {
		t.Fatalf("expected SHA256SUMS.txt to cover supervisor_steps.jsonl:\n%s", string(shaRaw))
	}
}

func seedQualificationStatusEvents(t *testing.T, db *storage.SQLiteStorage, det *detection.Engine, tenantID string, n int) {
	t.Helper()
	ctx := context.Background()
	devID := db.GetDeviceID()
	genID := db.GetStreamGenerationID()
	evs := make([]*events.CanonicalEvent, 0, n)
	for i := 0; i < n; i++ {
		evs = append(evs, &events.CanonicalEvent{
			EventID:            fmt.Sprintf("00000000-0000-4000-8000-%012d", 81000+i),
			TenantID:           tenantID,
			SiteID:             "site-modes",
			DeviceID:           devID,
			StreamGenerationID: genID,
			OccurredAt:         time.Now().UTC(),
			Source:             "qual_synth_process",
			Category:           "process/start",
			Severity:           "INFO",
			SchemaVersion:      events.CurrentSchemaVersion,
			Metadata: map[string]interface{}{
				"executable_path": "/usr/bin/benign_mode_test",
			},
		})
	}
	errs, bErr := db.StoreBatch(ctx, evs)
	if bErr != nil {
		t.Fatalf("StoreBatch: %v", bErr)
	}
	for i, e := range errs {
		if e != nil {
			t.Fatalf("StoreBatch[%d]: %v", i, e)
		}
	}
	_ = det.EvaluateBatch(ctx, evs)
}

func TestQualificationReceiver_ModesAtoE(t *testing.T) {
	ctx := context.Background()
	tenantID := "tenant-modes"

	t.Run("ModeA_HTTP200_ConfirmsAndAcks", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "modea.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 5)

		recv := NewQualificationReceiver(ReceiverConfig{Mode: ReceiverModeHTTP200})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			c, err := InspectSQLiteCounters(ctx, db.GetDB())
			if err == nil && c.PendingSourceEventsCount == 0 && c.ScanStatusAckedRowsCount == 5 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		st := recv.Stats()
		if st.PGDurabilityVerified {
			t.Fatal("mock receiver must declare PGDurabilityVerified=false")
		}
		if c.ScanStatusAckedRowsCount != 5 || st.HTTP200Count == 0 {
			t.Fatalf("expected 5 acked statuses in Mode A, got counters=%+v stats=%+v", c, st)
		}
	})

	t.Run("ModeB_HTTP202_NeverFalseAcksWithoutReceipt", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "modeb_hold.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 4)

		recv := NewQualificationReceiver(ReceiverConfig{Mode: ReceiverModeHTTP202, AsyncCommitDelay: 0})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			if fwd.Accounting().StatusHTTPAcceptedWithoutCommitTotal > 0 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = db.FlushGroupWriter(ctx)
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		st := recv.Stats()
		if st.ScanStatusReceiptsRequests == 0 || fwd.Accounting().StatusHTTPAcceptedWithoutCommitTotal == 0 {
			t.Fatalf("expected 202 + /receipts probe, got acc=%+v stats=%+v", fwd.Accounting(), st)
		}
		if c.ScanStatusAckedRowsCount != 0 {
			t.Fatalf("expected 0 local ACKs for unconfirmed HTTP 202, got %d", c.ScanStatusAckedRowsCount)
		}
	})

	t.Run("ModeB_HTTP202_AcksAfterDelayedReceipt", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "modeb_delay.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 4)

		recv := NewQualificationReceiver(ReceiverConfig{Mode: ReceiverModeHTTP202, AsyncCommitDelay: 300 * time.Millisecond})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			c, err := InspectSQLiteCounters(ctx, db.GetDB())
			if err == nil && c.ScanStatusAckedRowsCount == 4 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		if c.ScanStatusAckedRowsCount != 4 || recv.Stats().ScanStatusReceiptsRequests == 0 {
			t.Fatalf("expected 4 delayed ACKs via /receipts, got counters=%+v stats=%+v", c, recv.Stats())
		}
	})

	t.Run("ModeC_HTTP404_RetainsPendingStatusesAndDrainsEvents", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "modec.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 4)

		recv := NewQualificationReceiver(ReceiverConfig{Mode: ReceiverModeHTTP404})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			c, err := InspectSQLiteCounters(ctx, db.GetDB())
			if err == nil && c.PendingSourceEventsCount == 0 && fwd.Accounting().StatusAttemptsTotal > 0 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = db.FlushGroupWriter(ctx)
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		if c.PendingSourceEventsCount != 0 || c.ScanStatusRowsCount != 4 || c.ScanStatusAckedRowsCount != 0 || recv.Stats().HTTP404Count == 0 {
			t.Fatalf("unexpected Mode C state: counters=%+v stats=%+v", c, recv.Stats())
		}
	})

	t.Run("ModeD_OfflineReconnect_RecoversAfterOutage", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "moded.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 4)

		recv := NewQualificationReceiver(ReceiverConfig{
			Mode:           ReceiverModeOfflineReconnect,
			OutageAfter:    0,
			OutageDuration: 600 * time.Millisecond,
		})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			c, err := InspectSQLiteCounters(ctx, db.GetDB())
			if err == nil && c.PendingSourceEventsCount == 0 && c.ScanStatusAckedRowsCount == 4 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		st := recv.Stats()
		if st.TransportDropCount == 0 || c.PendingSourceEventsCount != 0 || c.ScanStatusAckedRowsCount != 4 {
			t.Fatalf("expected transport drop + full recovery in Mode D, got counters=%+v stats=%+v", c, st)
		}
	})

	t.Run("ModeE_HTTP5xx_RetriesAndRecovers", func(t *testing.T) {
		gwCfg := storage.DefaultGroupWriterConfig()
		gwCfg.Enabled = true
		db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "modee.db"), "", SQLiteDefaultQuota, gwCfg)
		if err := db.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		det := detection.NewEngine(db, []detection.Rule{&detection.RealIOCExecRule{}})
		seedQualificationStatusEvents(t, db, det, tenantID, 4)

		recv := NewQualificationReceiver(ReceiverConfig{
			Mode:           ReceiverModeHTTP5xx,
			OutageAfter:    0,
			OutageDuration: 600 * time.Millisecond,
		})
		defer recv.Close()
		fwd := forwarder.NewForwarder(recv.URL(), tenantID, db)
		if err := fwd.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer fwd.Stop()

		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			fwd.Wakeup()
			c, err := InspectSQLiteCounters(ctx, db.GetDB())
			if err == nil && c.PendingSourceEventsCount == 0 && c.ScanStatusAckedRowsCount == 4 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		c, err := InspectSQLiteCounters(ctx, db.GetDB())
		if err != nil {
			t.Fatal(err)
		}
		st := recv.Stats()
		if st.HTTP5xxCount == 0 || c.PendingSourceEventsCount != 0 || c.ScanStatusAckedRowsCount != 4 {
			t.Fatalf("expected HTTP 503 + full recovery in Mode E, got counters=%+v stats=%+v", c, st)
		}
	})
}

func u64Ptr(v uint64) *uint64 { return &v }

func TestComputeMax60sRollingWriteIO_AuditMatrix(t *testing.T) {
	t.Run("RejectsPartialWindowShorterThan60s", func(t *testing.T) {
		// 20s burst totaling 18 MB must NOT be misreported as a 60s rolling rate (900 KB/s).
		samples := []RollingWIOSample{
			{ElapsedSec: 0, CumWriteBytes: u64Ptr(1000)},
			{ElapsedSec: 10, CumWriteBytes: u64Ptr(1000)},
			{ElapsedSec: 20, CumWriteBytes: u64Ptr(18_001_000)},
		}
		res := ComputeMax60sRollingWriteIO(samples, 60.0)
		if res.WindowValid || res.MaxBytesPerSec != 0 {
			t.Fatalf("expected WindowValid=false for 20s run, got %+v", res)
		}
	})

	t.Run("TimeWeightedUnequalIntervals_NotArithmeticMean", func(t *testing.T) {
		// 0..1s writes 1,000,000 B (rate 1,000,000 B/s), 1..60s writes 0 B (rate 0 B/s).
		// Arithmetic mean of 2 samples would falsely report 500,000 B/s; true time-weighted = 1,000,000 / 60 = 16,666.67 B/s.
		samples := []RollingWIOSample{
			{ElapsedSec: 0, CumWriteBytes: u64Ptr(0)},
			{ElapsedSec: 1, CumWriteBytes: u64Ptr(1_000_000)},
			{ElapsedSec: 60, CumWriteBytes: u64Ptr(1_000_000)},
		}
		res := ComputeMax60sRollingWriteIO(samples, 60.0)
		if !res.WindowValid {
			t.Fatalf("expected valid 60s window, got %+v", res)
		}
		wantBPS := 1_000_000.0 / 60.0
		if diff := res.MaxBytesPerSec - wantBPS; diff < -1.0 || diff > 1.0 {
			t.Fatalf("expected time-weighted %.2f B/s, got %.2f B/s", wantBPS, res.MaxBytesPerSec)
		}
		if res.WindowBytesDelta != 1_000_000 || res.WindowStartSec != 0 || res.WindowEndSec != 60 {
			t.Fatalf("unexpected window metadata: %+v", res)
		}
	})

	t.Run("MissingSamplesDuplicatesCounterResetsAndInvalidFallback", func(t *testing.T) {
		samples := []RollingWIOSample{
			{ElapsedSec: 0, CumWriteBytes: u64Ptr(5_000_000)},
			{ElapsedSec: 0, CumWriteBytes: u64Ptr(5_000_000)},   // duplicate timestamp
			{ElapsedSec: 10, CumWriteBytes: u64Ptr(17_000_000)}, // +12,000,000 B
			{ElapsedSec: 25, CumWriteBytes: u64Ptr(2_000_000)},  // counter reset! delta=0
			{ElapsedSec: 45, CumWriteBytes: u64Ptr(8_000_000)},  // +6,000,000 B (missing intermediate samples)
			{ElapsedSec: 60, CumWriteBytes: u64Ptr(14_000_000)}, // +6,000,000 B -> total 24,000,000 B / 60s = 400 KB/s
			{ElapsedSec: 70, CumWriteBytes: u64Ptr(14_000_000)}, // idle tail
		}
		res := ComputeMax60sRollingWriteIO(samples, 60.0)
		if !res.WindowValid || res.DuplicateTimestamps != 1 || res.CounterResets != 1 {
			t.Fatalf("expected valid window with 1 duplicate and 1 reset, got %+v", res)
		}
		if res.WindowBytesDelta != 24_000_000 || res.MaxKBPerSecSI != 400.0 {
			t.Fatalf("expected 24,000,000 B (400.0 KB/s SI), got %+v", res)
		}
		if res.MaxKiBPerSec < 390.6 || res.MaxKiBPerSec > 390.7 {
			t.Fatalf("expected ~390.625 KiB/s, got %.3f", res.MaxKiBPerSec)
		}
	})

	t.Run("BurstAndIdlePeriods_SIvsIEC", func(t *testing.T) {
		var samples []RollingWIOSample
		var cum uint64
		for sec := 0; sec <= 120; sec++ {
			if sec >= 30 && sec < 40 {
				cum += 2_400_000 // 10s burst @ 2.4 MB/s = 24,000,000 B
			} else if sec > 0 {
				cum += 10_000 // 10 KB/s idle
			}
			v := cum
			samples = append(samples, RollingWIOSample{
				ElapsedSec:    float64(sec),
				CumWriteBytes: &v,
			})
		}
		res := ComputeMax60sRollingWriteIO(samples, 60.0)
		// Worst 60s window covers the 10s burst (24,000,000) + 50s idle (500,000) = 24,500,000 / 60 = 408,333.33 B/s
		if !res.WindowValid || res.WindowBytesDelta != 24_500_000 {
			t.Fatalf("expected 24,500,000 B worst 60s window, got %+v", res)
		}
		if res.MaxKBPerSecSI < 408.3 || res.MaxKBPerSecSI > 408.4 {
			t.Fatalf("expected 408.33 KB/s SI, got %.3f", res.MaxKBPerSecSI)
		}
	})
}
