package qualification

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/resourcereport"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

const (
	OptInEnvVar        = "OTSOC_QUALIFY_OPT_IN"
	SQLiteDefaultQuota = int64(50 * 1024 * 1024) // 50 MiB production default (never raised)
	QueueDefaultSlots  = 200
	SamplingInterval   = 1 * time.Second
)

// RunConfig parameterizes an isolated qualification scenario execution.
type RunConfig struct {
	Scenario         ScenarioID
	EvidenceDir      string
	RepoRoot         string
	WorkDir          string
	OptIn            bool
	SourceRevision   string
	SourceDirty      bool
	BinaryPath       string
	BinarySHA256     string
	GoVersion        string
	SamplingInterval time.Duration

	// Unexported unit-test-only overrides; CLI cannot set these.
	unitTestBypassEnv   bool
	unitTestSpecAlterFn func(*ScenarioSpec)
}

// Validate checks all Section 12 guardrails before starting any workload.
func (c RunConfig) Validate() (ScenarioSpec, error) {
	if !c.OptIn {
		return ScenarioSpec{}, errors.New("explicit opt-in flag required for qualification execution")
	}
	if !c.unitTestBypassEnv && os.Getenv(OptInEnvVar) != "1" {
		return ScenarioSpec{}, fmt.Errorf("%s=1 environment opt-in is required", OptInEnvVar)
	}
	if strings.TrimSpace(c.EvidenceDir) == "" {
		return ScenarioSpec{}, errors.New("external evidence directory is required")
	}
	if !filepath.IsAbs(c.EvidenceDir) {
		return ScenarioSpec{}, errors.New("evidence directory must be an absolute path")
	}
	if strings.TrimSpace(c.RepoRoot) == "" {
		return ScenarioSpec{}, errors.New("repo root path is required to enforce external evidence isolation")
	}
	cleanEv := filepath.Clean(c.EvidenceDir)
	cleanRepo := filepath.Clean(c.RepoRoot)
	if isSubpath(cleanEv, cleanRepo) {
		return ScenarioSpec{}, fmt.Errorf("evidence directory %s must reside outside repository root %s", cleanEv, cleanRepo)
	}

	spec, err := LookupScenario(c.Scenario)
	if err != nil {
		return ScenarioSpec{}, err
	}
	if c.unitTestSpecAlterFn != nil {
		c.unitTestSpecAlterFn(&spec)
	}
	if spec.RequiredDuration <= 0 || spec.RequiredDuration > MaxHardDuration {
		return ScenarioSpec{}, fmt.Errorf("scenario duration %v outside permitted bounds (0, %v]", spec.RequiredDuration, MaxHardDuration)
	}
	if spec.RequiresNativeYaraX {
		return ScenarioSpec{}, fmt.Errorf("scenario %s requires native libyara_x_capi C API runtime", spec.ID)
	}
	if spec.RequiresCentralDBVerify {
		return ScenarioSpec{}, fmt.Errorf("scenario %s requires central PostgreSQL + Valkey stack verification", spec.ID)
	}
	return spec, nil
}

func isSubpath(candidate, parent string) bool {
	p1, p2 := filepath.Clean(candidate), filepath.Clean(parent)
	if runtime.GOOS == "windows" {
		p1, p2 = strings.ToLower(p1), strings.ToLower(p2)
	}
	rel, err := filepath.Rel(p2, p1)
	if err != nil {
		return false
	}
	return rel == "." || (!strings.HasPrefix(rel, "..") && !filepath.IsAbs(rel))
}

// MeasurementRecord captures combined governor, procfs, cgroup v2, queue, and SQLite telemetry.
type MeasurementRecord struct {
	SampleIndex            int     `json:"sample_index"`
	Timestamp              string  `json:"timestamp"`
	ElapsedSec             float64 `json:"elapsed_sec"`
	WindowName             string  `json:"window_name"`
	ProviderCPUPercent     float64 `json:"provider_cpu_percent"`
	CgroupAdjustedCPUPct   float64 `json:"cgroup_adjusted_cpu_percent"`
	CgroupCoresUsed        float64 `json:"cgroup_cores_quota"`
	ProcessRSSBytes        uint64  `json:"process_rss_bytes"`
	CgroupMemoryCurBytes   uint64  `json:"cgroup_memory_current_bytes"`
	CgroupMemoryPeakBytes  uint64  `json:"cgroup_memory_peak_bytes"`
	GoHeapAllocBytes       uint64  `json:"go_heap_alloc_bytes"`
	PersistenceTotalBytes  uint64  `json:"persistence_total_bytes"`
	DBBytes                uint64  `json:"sqlite_db_bytes"`
	WALBytes               uint64  `json:"sqlite_wal_bytes"`
	SHMBytes               uint64  `json:"sqlite_shm_bytes"`
	SpillBytes             uint64  `json:"emergency_spill_bytes"`
	QueueDepth             uint64  `json:"queue_depth"`
	QueueCapacity          uint64  `json:"queue_capacity"`
	QueueSaturationPercent float64 `json:"queue_saturation_percent"`
	PressureEpisodesTotal  uint64  `json:"pressure_episodes_total"`
	BlockedEnqueueAttempts uint64  `json:"blocked_enqueue_attempts_total"`
	GovernorState          string  `json:"governor_state"`
	Connectivity           string  `json:"connectivity"`
	StorageBudgetBlocked   bool    `json:"storage_budget_blocked"`
	SamplingError          string  `json:"sampling_error,omitempty"`
}

// BurstWindowSummary summarizes observed metrics for one burst window and subsequent gap.
type BurstWindowSummary struct {
	WindowName                 string   `json:"window_name"`
	BurstIndex                 int      `json:"burst_index"`
	TargetEPS                  int      `json:"target_eps"`
	StartOffsetSec             float64  `json:"start_offset_sec"`
	EndOffsetSec               float64  `json:"end_offset_sec"`
	SamplesInWindow            int      `json:"samples_in_window"`
	PeakProviderCPUPercent     float64  `json:"peak_provider_cpu_percent"`
	PeakCgroupAdjustedCPUPct   float64  `json:"peak_cgroup_adjusted_cpu_percent"`
	PeakRSSBytes               uint64   `json:"peak_rss_bytes"`
	PeakCgroupMemoryBytes      uint64   `json:"peak_cgroup_memory_bytes"`
	PeakQueueDepth             uint64   `json:"peak_queue_depth"`
	PeakQueueSaturationPercent float64  `json:"peak_queue_saturation_percent"`
	PressureEpisodesEnd        uint64   `json:"pressure_episodes_at_end"`
	MaxPersistenceBytes        uint64   `json:"max_persistence_bytes"`
	ObservedGovernorStates     []string `json:"observed_governor_states"`
}

// RunResult is the top-level summary persisted to summary.json and returned by RunScenario.
type RunResult struct {
	RunID                        string              `json:"run_id"`
	RunDir                       string              `json:"run_dir"`
	Scenario                     ScenarioSpec        `json:"scenario"`
	StartUTC                     string              `json:"start_utc"`
	FinishUTC                    string              `json:"finish_utc"`
	ActualDurationSec            float64             `json:"actual_duration_sec"`
	Interrupted                  bool                `json:"interrupted"`
	Outcome                      string              `json:"outcome"`
	PeakProviderCPUPercent       float64             `json:"peak_provider_cpu_percent"`
	AvgProviderCPUPercent        float64             `json:"avg_provider_cpu_percent"`
	PeakCgroupAdjustedCPUPercent float64             `json:"peak_cgroup_adjusted_cpu_percent"`
	AvgCgroupAdjustedCPUPercent  float64             `json:"avg_cgroup_adjusted_cpu_percent"`
	PeakProcessRSSBytes          uint64              `json:"peak_process_rss_bytes"`
	MinProcessRSSBytes           uint64              `json:"min_process_rss_bytes"`
	PeakCgroupMemoryBytes        uint64              `json:"peak_cgroup_memory_bytes"`
	MaxPersistenceTotalBytes     uint64              `json:"max_persistence_total_bytes"`
	FinalPersistenceTotalBytes   uint64              `json:"final_persistence_total_bytes"`
	PeakQueueSaturationPercent   float64             `json:"peak_queue_saturation_percent"`
	TotalPressureEpisodes        uint64              `json:"total_pressure_episodes"`
	TotalBlockedEnqueueAttempts  uint64              `json:"total_blocked_enqueue_attempts"`
	DegradedSamples              int                 `json:"degraded_samples"`
	TotalSamples                 int                 `json:"total_samples"`
	GovernorTransitionsObserved  int                 `json:"governor_transitions_observed"`
	StorageBudgetBytesSetting    uint64              `json:"storage_budget_bytes_setting"`
	Reconciliation               EventReconciliation `json:"reconciliation"`
	Errors                       []string            `json:"errors"`
}

// RunScenario executes an opt-in, externally logged scenario against real OTSOC edge components.
func RunScenario(ctx context.Context, cfg RunConfig) (*RunResult, error) {
	spec, err := cfg.Validate()
	if err != nil {
		return nil, err
	}

	if cfg.SamplingInterval <= 0 {
		cfg.SamplingInterval = SamplingInterval
	}

	if err := os.MkdirAll(cfg.EvidenceDir, 0750); err != nil {
		return nil, fmt.Errorf("create external evidence dir: %w", err)
	}

	startTime := time.Now().UTC()
	runID := fmt.Sprintf("%s_%s_%d", spec.ID, startTime.Format("20060102T150405Z"), os.Getpid())
	runDir := filepath.Join(cfg.EvidenceDir, runID)
	if err := os.Mkdir(runDir, 0750); err != nil {
		return nil, fmt.Errorf("exclusive create run dir %s: %w", runDir, err)
	}

	workDir := cfg.WorkDir
	var cleanupWork bool
	if workDir == "" {
		var tmpErr error
		workDir, tmpErr = os.MkdirTemp("", "otsoc_qual_work_*")
		if tmpErr != nil {
			return nil, fmt.Errorf("create temp workdir: %w", tmpErr)
		}
		cleanupWork = true
	} else {
		if err := os.MkdirAll(workDir, 0700); err != nil {
			return nil, fmt.Errorf("create workdir: %w", err)
		}
	}
	if cleanupWork {
		defer os.RemoveAll(workDir)
	}

	dbPath := filepath.Join(workDir, "agent.db")
	idPath := filepath.Join(workDir, "identity.json")
	spillPath := filepath.Join(workDir, "agent_emergency_spill.log")
	sidecarPath := filepath.Join(workDir, "queue_loss_sidecar.json")
	reportPath := filepath.Join(runDir, "resource_report.json")

	// Mock HTTP 202 receiver explicitly declared as non-PG-durable boundary.
	var mockMu sync.Mutex
	mockUnique := make(map[string]struct{})
	var mockReqCount atomic.Uint64
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/ingest" && r.Method == http.MethodPost {
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			var ev events.CanonicalEvent
			if jsonErr := json.Unmarshal(body, &ev); jsonErr == nil && ev.EventID != "" {
				mockMu.Lock()
				mockUnique[ev.EventID] = struct{}{}
				mockMu.Unlock()
			}
			mockReqCount.Add(1)
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("Accepted\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer mockSrv.Close()

	db := storage.NewSQLiteStorage(dbPath, idPath, SQLiteDefaultQuota)
	if err := db.Init(context.Background()); err != nil {
		return nil, fmt.Errorf("init storage: %w", err)
	}
	deviceID := db.GetDeviceID()
	tenantID := "tenant-qualify-phase4"
	siteID := "site-qualify-phase4"

	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	detEngine := detection.NewEngine(db, rules)

	eventQ := eventqueue.New(QueueDefaultSlots)
	lossBridge := storage.NewExternalLossBridge(db, sidecarPath)
	lossBridge.Start(context.Background())
	eventQ.SetExternalLossSink(lossBridge)

	fwd := forwarder.NewForwarder(mockSrv.URL, tenantID, db)

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()
	shutdownCoord := resourcereport.NewShutdownCoordinator(runCancel, drainCancel, 30*time.Second)

	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID:           tenantID,
		SiteID:             siteID,
		AssetID:            deviceID,
		DeviceID:           deviceID,
		EmergencySpillPath: spillPath,
		OnCommitted: func(cctx context.Context, ev *events.CanonicalEvent) {
			evalCtx := cctx
			if evalCtx.Err() != nil {
				evalCtx = drainCtx
			}
			_ = detEngine.Evaluate(evalCtx, ev)
			fwd.Wakeup()
		},
	})

	govMetrics := governor.NewGovernorMetrics(time.Now)
	var govTransitions atomic.Int64
	// Preserve exact production threshold constants (no threshold changes allowed).
	govCfg := governor.Config{
		CPUSaverThreshold: 80, CPUEmergencyThreshold: 90, CPURecoveryMargin: 5,
		MemorySaverBytes: 200 * 1024 * 1024, MemoryEmergencyBytes: 300 * 1024 * 1024, MemoryRecoveryMarginBytes: 10 * 1024 * 1024,
		StorageSaverRatio: 0.7, StorageEmergencyRatio: 0.9, StorageRecoveryMarginRatio: 0.05,
		QueueSaverRatio: 0.7, QueueEmergencyRatio: 0.9, QueueRecoveryMarginRatio: 0.05,
		RecoveryDuration: 30 * time.Second,
	}
	adaptMgr := governor.NewAdaptationManager()
	gov, err := governor.NewGovernor(govCfg, time.Now, func(tr governor.Transition) {
		govTransitions.Add(1)
		govMetrics.RecordTransition(tr)
		adaptMgr.OnTransition(tr)
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init governor: %w", err)
	}

	resProvider, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init resource provider: %w", err)
	}

	// Preserve StorageBudgetBytes = 0 so degraded unresolved-budget posture stays truthful.
	coord, err := governor.NewCoordinator(resProvider, gov, govMetrics, governor.CoordinatorConfig{
		StorageBudgetBytes: 0,
	}, time.Now)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init coordinator: %w", err)
	}

	repCfg := resourcereport.Config{
		ReportPath:         reportPath,
		Profile:            string(spec.ID),
		Duration:           spec.RequiredDuration,
		Interval:           cfg.SamplingInterval,
		MaxSamples:         int(spec.RequiredDuration/cfg.SamplingInterval) + 64,
		DBPath:             dbPath,
		IdentityPath:       idPath,
		EmergencySpillPath: spillPath,
		SourceRevision:     cfg.SourceRevision,
		Dirty:              cfg.SourceDirty,
	}
	reporter := resourcereport.NewReporter(repCfg, []resourcereport.RuleInfo{
		{RuleID: rules[0].ID(), Version: rules[0].Version(), Severity: rules[0].Severity()},
	})

	if err := fwd.Start(drainCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("start forwarder: %w", err)
	}

	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		ingestEngine.Run(runCtx, drainCtx, eventQ.Out())
	}()

	var measureWg sync.WaitGroup
	var measureErr error
	measureWg.Add(1)
	go func() {
		defer measureWg.Done()
		measureErr = resourcereport.RunMeasurementRunner(
			runCtx,
			repCfg,
			reporter,
			coord,
			govMetrics,
			func() governor.RuntimeSignals {
				return governor.RuntimeSignals{
					QueueDepth:        eventQ.Depth(),
					QueueCapacity:     eventQ.Capacity(),
					QueueOldestAgeSec: eventQ.OldestEventAge(),
					NetworkState:      fwd.NetworkState(),
				}
			},
			shutdownCoord,
			func() (uint64, uint64) {
				return eventQ.BlockedEnqueueAttemptsTotal(), eventQ.PressureEpisodesTotal()
			},
		)
	}()

	// Independent side-car observer reading read-only procfs/cgroup/SQLite file sizes for measurements.jsonl.
	var samplesMu sync.Mutex
	var obsSamples []MeasurementRecord
	obsDone := make(chan struct{})
	go func() {
		defer close(obsDone)
		ticker := time.NewTicker(cfg.SamplingInterval)
		defer ticker.Stop()

		prevSnap := CaptureCgroupSnapshot()
		prevAt := time.Now()
		idx := 0

		recordObs := func(now time.Time) {
			idx++
			currSnap := CaptureCgroupSnapshot()
			wallSec := now.Sub(prevAt).Seconds()
			var cgCPU float64
			var cgCores float64
			if currSnap.EffectiveCgroupCores != nil {
				cgCores = *currSnap.EffectiveCgroupCores
			} else {
				cgCores = float64(runtime.NumCPU())
			}
			if idx > 1 && prevSnap.ProcStatTicks != nil && currSnap.ProcStatTicks != nil {
				if pct, ok := ComputeCgroupCPUPercent(*prevSnap.ProcStatTicks, *currSnap.ProcStatTicks, wallSec, cgCores); ok {
					cgCPU = pct
				}
			}
			prevSnap = currSnap
			prevAt = now

			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)

			dbSz := fileSizeOrZero(dbPath)
			walSz := fileSizeOrZero(dbPath + "-wal")
			shmSz := fileSizeOrZero(dbPath + "-shm")
			spillSz := fileSizeOrZero(spillPath)

			var procRSS, cgCur, cgPeak uint64
			if currSnap.ProcRSSBytes != nil {
				procRSS = *currSnap.ProcRSSBytes
			}
			if currSnap.CgroupMemoryCurrent != nil {
				cgCur = *currSnap.CgroupMemoryCurrent
			}
			if currSnap.CgroupMemoryPeak != nil {
				cgPeak = *currSnap.CgroupMemoryPeak
			}

			qd := eventQ.Depth()
			qc := eventQ.Capacity()
			qs := eventQ.SaturationPercent()
			elapsed := now.Sub(startTime)

			obs := MeasurementRecord{
				SampleIndex:            idx,
				Timestamp:              now.UTC().Format(time.RFC3339Nano),
				ElapsedSec:             elapsed.Seconds(),
				WindowName:             windowNameAt(spec.Windows, elapsed),
				CgroupAdjustedCPUPct:   cgCPU,
				CgroupCoresUsed:        cgCores,
				ProcessRSSBytes:        procRSS,
				CgroupMemoryCurBytes:   cgCur,
				CgroupMemoryPeakBytes:  cgPeak,
				GoHeapAllocBytes:       ms.Alloc,
				PersistenceTotalBytes:  dbSz + walSz + shmSz + spillSz,
				DBBytes:                dbSz,
				WALBytes:               walSz,
				SHMBytes:               shmSz,
				SpillBytes:             spillSz,
				QueueDepth:             qd.Value,
				QueueCapacity:          qc.Value,
				QueueSaturationPercent: qs.Value,
				PressureEpisodesTotal:  eventQ.PressureEpisodesTotal(),
				BlockedEnqueueAttempts: eventQ.BlockedEnqueueAttemptsTotal(),
				GovernorState:          string(gov.CurrentState()),
				Connectivity:           string(fwd.NetworkState()),
				StorageBudgetBlocked:   true,
			}
			samplesMu.Lock()
			obsSamples = append(obsSamples, obs)
			samplesMu.Unlock()
		}

		// Record initial t=0 baseline snapshot alongside RunMeasurementRunner Sample #1.
		recordObs(time.Now())

		for {
			select {
			case <-runCtx.Done():
				return
			case now := <-ticker.C:
				recordObs(now)
			}
		}
	}()

	// Deterministic synthetic traffic generator running strictly until runCtx cancels.
	var genSent, genAttempted, genSubmitErrs uint64
	var genErrors []string
	var genErrMu sync.Mutex
	genDone := make(chan struct{})
	go func() {
		defer close(genDone)
		var eventSeq uint64
		for _, w := range spec.Windows {
			if runCtx.Err() != nil {
				return
			}
			if w.TargetEPS <= 0 {
				waitUntil := startTime.Add(w.End)
				d := time.Until(waitUntil)
				if d > 0 {
					t := time.NewTimer(d)
					select {
					case <-runCtx.Done():
						t.Stop()
						return
					case <-t.C:
					}
				}
				continue
			}

			winDuration := w.End - w.Start
			totalForWin := int(float64(w.TargetEPS) * winDuration.Seconds())
			if totalForWin <= 0 {
				totalForWin = 1
			}
			interval := winDuration / time.Duration(totalForWin)
			winStart := startTime.Add(w.Start)
			if d := time.Until(winStart); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-runCtx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			}

			for i := 0; i < totalForWin; i++ {
				if runCtx.Err() != nil {
					return
				}
				due := winStart.Add(time.Duration(i) * interval)
				if d := time.Until(due); d > 0 {
					t := time.NewTimer(d)
					select {
					case <-runCtx.Done():
						t.Stop()
						return
					case <-t.C:
					}
				}
				eventSeq++
				ev := buildSyntheticEvent(tenantID, siteID, deviceID, w.Name, eventSeq)
				atomic.AddUint64(&genAttempted, 1)
				if qErr := eventQ.Enqueue(runCtx, ev); qErr != nil {
					if errors.Is(qErr, context.Canceled) {
						return
					}
					atomic.AddUint64(&genSubmitErrs, 1)
					lossBridge.ReportExternalDrop(interfaces.ExternalLossRecord{
						DeviceID:   deviceID,
						TenantID:   tenantID,
						Source:     ev.Source,
						Severity:   ev.Severity,
						LossKind:   storage.LossKindExternalQueueDrop,
						EventID:    ev.EventID,
						LossReason: "qualification_queue_enqueue_error",
						Count:      1,
					})
					genErrMu.Lock()
					if len(genErrors) < 100 {
						genErrors = append(genErrors, fmt.Sprintf("window=%s seq=%d enqueue_err=%v", w.Name, eventSeq, qErr))
					}
					genErrMu.Unlock()
				} else {
					atomic.AddUint64(&genSent, 1)
				}
			}
		}
	}()

	// Wait for measurement duration expiry or parent context cancellation.
	var interrupted bool
	select {
	case <-runCtx.Done():
		if ctx.Err() != nil {
			interrupted = true
		}
	}

	<-genDone
	<-obsDone

	var preCloseCounters *SQLiteStateCounters
	var preCloseErr error

	shutdownErr := resourcereport.ExecuteShutdown(resourcereport.ShutdownParams{
		Context:       runCtx,
		ShutdownCoord: shutdownCoord,
		Collectors:    nil,
		EventQueue:    eventQ,
		IngestWait:    &ingestWg,
		Forwarder:     fwd,
		MeasureJoin: func() error {
			measureWg.Wait()
			return measureErr
		},
		PreStorageCloseFlush: func(flushCtx context.Context) error {
			c, cancelFlush := context.WithTimeout(flushCtx, 5*time.Second)
			defer cancelFlush()
			flushErr := lossBridge.CloseAndFlush(c)
			preCloseCounters, preCloseErr = InspectSQLiteCounters(context.Background(), db.GetDB())
			return flushErr
		},
		Storage:             db,
		RawDB:               db.GetDB(),
		IngestionAccounting: ingestEngine.Accounting,
		ForwarderAccounting: fwd.Accounting,
		Reporter:            reporter,
	})

	finishTime := time.Now().UTC()

	// Merge resource_report.json samples (provider CPU/sampling errors) onto obsSamples where aligned.
	var repParsed resourcereport.Report
	if rawRep, readRepErr := os.ReadFile(reportPath); readRepErr == nil {
		_ = json.Unmarshal(rawRep, &repParsed)
	}

	samplesMu.Lock()
	for i := range obsSamples {
		if i < len(repParsed.Samples) {
			rs := repParsed.Samples[i]
			if rs.CPUPercent != nil {
				obsSamples[i].ProviderCPUPercent = *rs.CPUPercent
			}
			if rs.SamplingError != nil {
				obsSamples[i].SamplingError = *rs.SamplingError
			}
		}
	}
	copiedSamples := append([]MeasurementRecord(nil), obsSamples...)
	samplesMu.Unlock()

	var allErrors []string
	if shutdownErr != nil {
		allErrors = append(allErrors, "shutdown: "+shutdownErr.Error())
	}
	if preCloseErr != nil {
		allErrors = append(allErrors, "preclose_counters: "+preCloseErr.Error())
	}
	genErrMu.Lock()
	allErrors = append(allErrors, genErrors...)
	genErrMu.Unlock()

	ingAcc := ingestEngine.Accounting()
	fwdAcc := fwd.Accounting()
	mockMu.Lock()
	mockUniqueCount := uint64(len(mockUnique))
	mockMu.Unlock()

	reconcile := EventReconciliation{
		EventSourceClassification:    EventSourceClassificationSynthetic,
		CentralReceiverMode:          "local_mock_http_202_not_pg_durable",
		PGDurabilityVerified:         false,
		RequestedTargetEvents:        spec.ExpectedGeneratedEvents,
		GeneratedEvents:              atomic.LoadUint64(&genSent),
		QueueSubmitAttempts:          atomic.LoadUint64(&genAttempted),
		QueueSubmitErrors:            atomic.LoadUint64(&genSubmitErrs),
		QueueAdmittedEvents:          atomic.LoadUint64(&genSent),
		IngestedTotal:                ingAcc.IngestedTotal,
		CommittedTotal:               ingAcc.CommittedTotal,
		FailedBeforeCommitTotal:      ingAcc.FailedBeforeCommitTotal,
		RecoveredDLQTotal:            ingAcc.RecoveredDLQTotal,
		SpilledDiskTotal:             ingAcc.SpilledDiskTotal,
		IngestionDroppedTotal:        ingAcc.DroppedTotal,
		IngestionReconciliationValid: ingAcc.IngestionOutcomeReconciled(),
		ForwarderAttemptsTotal:       fwdAcc.AttemptsTotal,
		ForwarderHTTPAcceptedTotal:   fwdAcc.HTTPAcceptedTotal,
		ForwarderLocalRemovedTotal:   fwdAcc.LocalRemovedTotal,
		ForwarderLocalRemoveErrTotal: fwdAcc.LocalRemovalErrorsTotal,
		ForwarderDLQTotal:            fwdAcc.DLQTotal,
		ForwarderRetryTotal:          fwdAcc.RetryTotal,
		MockServerUniqueAccepted:     mockUniqueCount,
		SQLiteCounters:               preCloseCounters,
	}
	reconcile.EvaluateConservation()

	res := buildRunResult(runID, runDir, spec, startTime, finishTime, interrupted, copiedSamples, &repParsed, int(govTransitions.Load()), reconcile, allErrors)
	envSnap := CaptureCgroupSnapshot()

	if err := writeQualificationPackage(runDir, cfg, envSnap, copiedSamples, spec.Windows, res, reconcile, allErrors); err != nil {
		return res, fmt.Errorf("write qualification artifacts: %w", err)
	}
	return res, nil
}

func buildSyntheticEvent(tenantID, siteID, deviceID, windowName string, seq uint64) *events.CanonicalEvent {
	var cat, sev, src string
	switch seq % 3 {
	case 0:
		cat, sev, src = "process/start", "INFO", "qual_synth_process"
	case 1:
		cat, sev, src = "network/connection", "INFO", "qual_synth_network"
	default:
		cat, sev, src = "file/modify", "INFO", "qual_synth_filesystem"
	}
	return &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		TenantID:      tenantID,
		SiteID:        siteID,
		AssetID:       deviceID,
		OccurredAt:    time.Now().UTC(),
		Source:        src,
		Category:      cat,
		Severity:      sev,
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"event_source_type": EventSourceClassificationSynthetic,
			"window":            windowName,
			"synthetic_seq":     seq,
			"executable_path":   fmt.Sprintf("/usr/bin/benign_ot_sim_%d", seq%16),
		},
	}
}

func windowNameAt(windows []RateWindow, elapsed time.Duration) string {
	for _, w := range windows {
		if elapsed >= w.Start && elapsed < w.End {
			return w.Name
		}
	}
	return "tail_drain"
}

func fileSizeOrZero(path string) uint64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	if st.Size() < 0 {
		return 0
	}
	return uint64(st.Size())
}

func buildRunResult(
	runID, runDir string,
	spec ScenarioSpec,
	startTime, finishTime time.Time,
	interrupted bool,
	samples []MeasurementRecord,
	rep *resourcereport.Report,
	transitions int,
	reconcile EventReconciliation,
	allErrors []string,
) *RunResult {
	res := &RunResult{
		RunID:                       runID,
		RunDir:                      runDir,
		Scenario:                    spec,
		StartUTC:                    startTime.Format(time.RFC3339),
		FinishUTC:                   finishTime.Format(time.RFC3339),
		ActualDurationSec:           finishTime.Sub(startTime).Seconds(),
		Interrupted:                 interrupted,
		StorageBudgetBytesSetting:   0,
		GovernorTransitionsObserved: transitions,
		Reconciliation:              reconcile,
		Errors:                      allErrors,
	}

	if rep != nil {
		res.DegradedSamples = rep.Summary.DegradedSamples
		res.TotalSamples = rep.Summary.TotalSamples
	} else {
		res.TotalSamples = len(samples)
	}

	var sumProvCPU, sumCgCPU float64
	for i, s := range samples {
		sumProvCPU += s.ProviderCPUPercent
		sumCgCPU += s.CgroupAdjustedCPUPct
		if s.ProviderCPUPercent > res.PeakProviderCPUPercent {
			res.PeakProviderCPUPercent = s.ProviderCPUPercent
		}
		if s.CgroupAdjustedCPUPct > res.PeakCgroupAdjustedCPUPercent {
			res.PeakCgroupAdjustedCPUPercent = s.CgroupAdjustedCPUPct
		}
		if i == 0 || s.ProcessRSSBytes < res.MinProcessRSSBytes {
			res.MinProcessRSSBytes = s.ProcessRSSBytes
		}
		if s.ProcessRSSBytes > res.PeakProcessRSSBytes {
			res.PeakProcessRSSBytes = s.ProcessRSSBytes
		}
		if s.CgroupMemoryPeakBytes > res.PeakCgroupMemoryBytes {
			res.PeakCgroupMemoryBytes = s.CgroupMemoryPeakBytes
		}
		if s.PersistenceTotalBytes > res.MaxPersistenceTotalBytes {
			res.MaxPersistenceTotalBytes = s.PersistenceTotalBytes
		}
		if s.QueueSaturationPercent > res.PeakQueueSaturationPercent {
			res.PeakQueueSaturationPercent = s.QueueSaturationPercent
		}
		res.TotalPressureEpisodes = s.PressureEpisodesTotal
		res.TotalBlockedEnqueueAttempts = s.BlockedEnqueueAttempts
		if i == len(samples)-1 {
			res.FinalPersistenceTotalBytes = s.PersistenceTotalBytes
		}
	}
	if len(samples) > 0 {
		res.AvgProviderCPUPercent = sumProvCPU / float64(len(samples))
		res.AvgCgroupAdjustedCPUPercent = sumCgCPU / float64(len(samples))
	}

	switch {
	case interrupted:
		res.Outcome = "PARTIAL"
	case len(allErrors) > 0 || !reconcile.PipelineConservationValid:
		res.Outcome = "FAIL"
	case res.PeakCgroupAdjustedCPUPercent > spec.ProposedPeakCPUPercent ||
		res.PeakProcessRSSBytes > spec.ProposedRSSBudgetBytes:
		res.Outcome = "FAIL_THRESHOLD_EXCEEDED"
	default:
		res.Outcome = "COMPLETED_CONSTRAINED_PROXY_WITHIN_PROPOSED_TARGETS"
	}
	return res
}

// ComputeBurstSummaries groups observed samples per RateWindow cleanly.
func ComputeBurstSummaries(samples []MeasurementRecord, windows []RateWindow) []BurstWindowSummary {
	out := make([]BurstWindowSummary, 0, len(windows))
	for _, w := range windows {
		ws := BurstWindowSummary{
			WindowName:     w.Name,
			BurstIndex:     w.BurstIndex,
			TargetEPS:      w.TargetEPS,
			StartOffsetSec: w.Start.Seconds(),
			EndOffsetSec:   w.End.Seconds(),
		}
		stateSeen := make(map[string]struct{})
		for _, s := range samples {
			if s.ElapsedSec >= ws.StartOffsetSec && s.ElapsedSec < ws.EndOffsetSec {
				ws.SamplesInWindow++
				if s.ProviderCPUPercent > ws.PeakProviderCPUPercent {
					ws.PeakProviderCPUPercent = s.ProviderCPUPercent
				}
				if s.CgroupAdjustedCPUPct > ws.PeakCgroupAdjustedCPUPct {
					ws.PeakCgroupAdjustedCPUPct = s.CgroupAdjustedCPUPct
				}
				if s.ProcessRSSBytes > ws.PeakRSSBytes {
					ws.PeakRSSBytes = s.ProcessRSSBytes
				}
				if s.CgroupMemoryPeakBytes > ws.PeakCgroupMemoryBytes {
					ws.PeakCgroupMemoryBytes = s.CgroupMemoryPeakBytes
				}
				if s.QueueDepth > ws.PeakQueueDepth {
					ws.PeakQueueDepth = s.QueueDepth
				}
				if s.QueueSaturationPercent > ws.PeakQueueSaturationPercent {
					ws.PeakQueueSaturationPercent = s.QueueSaturationPercent
				}
				if s.PersistenceTotalBytes > ws.MaxPersistenceBytes {
					ws.MaxPersistenceBytes = s.PersistenceTotalBytes
				}
				ws.PressureEpisodesEnd = s.PressureEpisodesTotal
				if s.GovernorState != "" {
					stateSeen[s.GovernorState] = struct{}{}
				}
			}
		}
		for st := range stateSeen {
			ws.ObservedGovernorStates = append(ws.ObservedGovernorStates, st)
		}
		sort.Strings(ws.ObservedGovernorStates)
		out = append(out, ws)
	}
	return out
}

func writeQualificationPackage(
	runDir string,
	cfg RunConfig,
	env CgroupSnapshot,
	samples []MeasurementRecord,
	windows []RateWindow,
	res *RunResult,
	reconcile EventReconciliation,
	allErrors []string,
) error {
	manifest := map[string]interface{}{
		"run_id":                       res.RunID,
		"scenario_id":                  res.Scenario.ID,
		"source_commit":                cfg.SourceRevision,
		"source_dirty":                 cfg.SourceDirty,
		"binary_path":                  cfg.BinaryPath,
		"binary_sha256":                cfg.BinarySHA256,
		"go_version":                   cfg.GoVersion,
		"os":                           env.OS,
		"architecture":                 env.Arch,
		"logical_cpus":                 env.RuntimeNumCPU,
		"gomaxprocs":                   env.RuntimeGOMAXPROCS,
		"cgroup_cpu_max":               env.CgroupCPUMaxRaw,
		"effective_cgroup_cores":       env.EffectiveCgroupCores,
		"cgroup_cpuset_cpus_effective": env.CgroupCPUSetEffective,
		"cgroup_memory_max_bytes":      env.CgroupMemoryMaxBytes,
		"cgroup_swap_max_bytes":        env.CgroupSwapMaxBytes,
		"actual_cgroup_memory_peak":    res.PeakCgroupMemoryBytes,
		"requested_duration_sec":       res.Scenario.RequiredDuration.Seconds(),
		"actual_duration_sec":          res.ActualDurationSec,
		"start_utc":                    res.StartUTC,
		"finish_utc":                   res.FinishUTC,
		"event_source_classification":  EventSourceClassificationSynthetic,
		"storage_budget_bytes":         0,
		"proposed_thresholds_approved": false,
		"outcome":                      res.Outcome,
	}
	if err := writeJSONFile(filepath.Join(runDir, "run_manifest.json"), manifest); err != nil {
		return err
	}
	if err := writeJSONFile(filepath.Join(runDir, "environment.json"), env); err != nil {
		return err
	}
	prov := map[string]interface{}{
		"source_commit": cfg.SourceRevision,
		"source_dirty":  cfg.SourceDirty,
		"binary_path":   cfg.BinaryPath,
		"binary_sha256": cfg.BinarySHA256,
		"go_version":    cfg.GoVersion,
	}
	if err := writeJSONFile(filepath.Join(runDir, "provenance.json"), prov); err != nil {
		return err
	}
	if err := writeJSONFile(filepath.Join(runDir, "summary.json"), res); err != nil {
		return err
	}
	if err := writeJSONFile(filepath.Join(runDir, "event_reconciliation.json"), reconcile); err != nil {
		return err
	}
	if err := writeJSONFile(filepath.Join(runDir, "burst_summary.json"), ComputeBurstSummaries(samples, windows)); err != nil {
		return err
	}
	errPayload := map[string]interface{}{
		"count":  len(allErrors),
		"errors": allErrors,
	}
	if err := writeJSONFile(filepath.Join(runDir, "errors.json"), errPayload); err != nil {
		return err
	}
	if err := writeJSONLFile(filepath.Join(runDir, "measurements.jsonl"), samples); err != nil {
		return err
	}
	return writeSHA256Manifest(runDir, "SHA256SUMS.txt")
}

func writeJSONFile(path string, v interface{}) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0640)
}

func writeJSONLFile(path string, samples []MeasurementRecord) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	for _, s := range samples {
		b, mErr := json.Marshal(s)
		if mErr != nil {
			return mErr
		}
		if _, wErr := w.Write(append(b, '\n')); wErr != nil {
			return wErr
		}
	}
	return w.Flush()
}

func writeSHA256Manifest(dir, manifestName string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() || e.Name() == manifestName {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	var lines []string
	for _, name := range names {
		h, err := hashFileSHA256(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		lines = append(lines, fmt.Sprintf("%s  %s", h, name))
	}
	return os.WriteFile(filepath.Join(dir, manifestName), []byte(strings.Join(lines, "\n")+"\n"), 0640)
}

func hashFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
