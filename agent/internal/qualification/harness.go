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
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/collectors/filesystem"
	"redcyberfox/agent/internal/collectors/inventory"
	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/resourcereport"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

const (
	OptInEnvVar             = "OTSOC_QUALIFY_OPT_IN"
	SQLiteDefaultQuota      = int64(50 * 1024 * 1024) // 50 MiB production default (never raised)
	QueueDefaultSlots       = 200
	SamplingInterval        = 1 * time.Second
	GovernorModeProduction  = "production_supervisor"
	GovernorModeMeasurement = "measurement"
)

// RunConfig parameterizes an isolated qualification scenario execution.
type RunConfig struct {
	Scenario                   ScenarioID
	GovernorMode               string
	EvidenceDir                string
	RepoRoot                   string
	WorkDir                    string
	OptIn                      bool
	SourceRevision             string
	SourceDirty                bool
	BinaryPath                 string
	BinarySHA256               string
	GoVersion                  string
	SamplingInterval           time.Duration
	CollectorInventoryInterval time.Duration
	CollectorFSProbeInterval   time.Duration
	DisableLiveCollectors      bool
	SQLiteGroupWriterEnabled   bool
	ReceiverMode               ReceiverMode
	AsyncCommitDelay           time.Duration
	OutageAfter                time.Duration
	OutageDuration             time.Duration
	RetentionPrototypeKeep     int

	// Unexported unit-test-only overrides; CLI cannot set these.
	unitTestBypassEnv       bool
	unitTestSpecAlterFn     func(*ScenarioSpec)
	unitTestSupervisorCfgFn func(*governor.SupervisorConfig)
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

	if c.GovernorMode != "" && c.GovernorMode != GovernorModeProduction && c.GovernorMode != GovernorModeMeasurement {
		return ScenarioSpec{}, fmt.Errorf("unsupported governor mode %q", c.GovernorMode)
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
	ProviderCPUValid       bool    `json:"provider_cpu_valid"`
	CPUConfidence          string  `json:"cpu_confidence,omitempty"`
	CPUAuthoritative       bool    `json:"cpu_authoritative"`
	CPUSource              string  `json:"cpu_source,omitempty"`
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
	WriteIOBytesPerSec     float64 `json:"write_io_bytes_per_sec"`
	WriteIOValid           bool    `json:"write_io_valid"`
	ProcIOWriteBytes       *uint64 `json:"proc_io_write_bytes,omitempty"`
	QueueDepth             uint64  `json:"queue_depth"`
	QueueCapacity          uint64  `json:"queue_capacity"`
	QueueSaturationPercent float64 `json:"queue_saturation_percent"`
	PressureEpisodesTotal  uint64  `json:"pressure_episodes_total"`
	BlockedEnqueueAttempts uint64  `json:"blocked_enqueue_attempts_total"`
	GovernorState          string  `json:"governor_state"`
	StorageState           string  `json:"storage_state,omitempty"`
	Connectivity           string  `json:"connectivity"`
	StorageBudgetBlocked   bool    `json:"storage_budget_blocked"`
	TelemetryDegraded      bool    `json:"telemetry_degraded"`
	FSDroppedTotal         uint64  `json:"fs_dropped_total,omitempty"`
	InvSkippedCyclesTotal  uint64  `json:"inv_skipped_cycles_total,omitempty"`
	SamplingError          string  `json:"sampling_error,omitempty"`
}

// SupervisorTransitionRecord records an observed governor transition with trigger provenance.
type SupervisorTransitionRecord struct {
	Timestamp     string  `json:"timestamp"`
	ElapsedSec    float64 `json:"elapsed_sec"`
	PreviousState string  `json:"previous_state"`
	NewState      string  `json:"new_state"`
	Reason        string  `json:"reason"`
	TriggerSource string  `json:"trigger_source,omitempty"`
}

// SupervisorStepRecord captures one Supervisor Coordinator.Step invocation.
type SupervisorStepRecord struct {
	StepIndex              int      `json:"step_index"`
	Timestamp              string   `json:"timestamp"`
	ElapsedSec             float64  `json:"elapsed_sec"`
	Reason                 string   `json:"reason"`
	SincePrevStepSec       float64  `json:"since_prev_step_sec"`
	ExpectedCeilingDriftMs *float64 `json:"expected_ceiling_drift_ms,omitempty"`
	ProviderCPUPercent     *float64 `json:"provider_cpu_percent,omitempty"`
	CPUConfidence          string   `json:"cpu_confidence"`
	CPUAuthoritative       bool     `json:"cpu_authoritative"`
	CPUCapacityCores       float64  `json:"cpu_capacity_cores"`
	CPUCapacitySource      string   `json:"cpu_capacity_source,omitempty"`
	RSSBytes               *uint64  `json:"rss_bytes,omitempty"`
	PersistenceBytes       *uint64  `json:"persistence_bytes,omitempty"`
	WriteIOBytesPerSec     *float64 `json:"write_io_bytes_per_sec,omitempty"`
	QueueSaturationPercent float64  `json:"queue_saturation_percent"`
	GovernorState          string   `json:"governor_state"`
	StorageState           string   `json:"storage_state"`
	StorageBlocked         bool     `json:"storage_blocked"`
	TelemetryDegraded      bool     `json:"telemetry_degraded"`
	Transitioned           bool     `json:"transitioned"`
	StepError              string   `json:"step_error,omitempty"`
}

// SupervisorSummary aggregates runtime supervisor execution and drift telemetry.
type SupervisorSummary struct {
	StepsExecuted       uint64                       `json:"steps_executed"`
	SupervisoryBeats    uint64                       `json:"supervisory_beats"`
	UrgentBypasses      uint64                       `json:"urgent_bypasses"`
	UrgentDeferred      uint64                       `json:"urgent_deferred"`
	CooldownSuppressed  uint64                       `json:"cooldown_suppressed"`
	RecoveryTimersFired uint64                       `json:"recovery_timers_fired"`
	Coalesced           uint64                       `json:"coalesced"`
	TriggerAttempts     uint64                       `json:"trigger_attempts"`
	MaxCeilingDriftMs   *float64                     `json:"max_ceiling_drift_ms,omitempty"`
	AvgCeilingDriftMs   *float64                     `json:"avg_ceiling_drift_ms,omitempty"`
	TransitionCount     int                          `json:"transition_count"`
	Transitions         []SupervisorTransitionRecord `json:"transitions,omitempty"`
}

// CollectorAdaptationSummary summarizes closed-loop non-critical collector actuation during the scenario.
type CollectorAdaptationSummary struct {
	Enabled                        bool                         `json:"enabled"`
	RegisteredCollectors           []string                     `json:"registered_collectors"`
	UnthrottledCriticalCollectors  []string                     `json:"unthrottled_critical_collectors"`
	FSCreatesEmitted               uint64                       `json:"fs_creates_emitted"`
	FSModifiesEmitted              uint64                       `json:"fs_modifies_emitted"`
	FSOtherEmitted                 uint64                       `json:"fs_other_emitted"`
	FSDroppedTotal                 uint64                       `json:"fs_dropped_total"`
	FSFinalState                   string                       `json:"fs_final_state"`
	InvConfiguredIntervalSec       float64                      `json:"inv_configured_interval_sec"`
	InvSnapshotsEmittedTotal       uint64                       `json:"inv_snapshots_emitted_total"`
	InvSkippedCyclesTotal          uint64                       `json:"inv_skipped_cycles_total"`
	InvFinalState                  string                       `json:"inv_final_state"`
	InvNormalIntervalSamples       int                          `json:"inv_normal_interval_samples"`
	InvMeanIntervalNormalSec       *float64                     `json:"inv_mean_interval_normal_sec,omitempty"`
	InvSaverIntervalSamples        int                          `json:"inv_saver_interval_samples"`
	InvMeanIntervalSaverSec        *float64                     `json:"inv_mean_interval_saver_sec,omitempty"`
	InvMaxObservedIntervalSec      *float64                     `json:"inv_max_observed_interval_sec,omitempty"`
	EventsByGovernorState          map[string]map[string]uint64 `json:"events_by_governor_state,omitempty"`
	RecoveryObservedAfterElevation bool                         `json:"recovery_observed_after_elevation"`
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
	PeakWriteIOBytesPerSec     float64  `json:"peak_write_io_bytes_per_sec"`
	PressureEpisodesEnd        uint64   `json:"pressure_episodes_at_end"`
	MaxPersistenceBytes        uint64   `json:"max_persistence_bytes"`
	ObservedGovernorStates     []string `json:"observed_governor_states"`
}

// RunResult is the top-level summary persisted to summary.json and returned by RunScenario.
type RunResult struct {
	RunID                           string                          `json:"run_id"`
	RunDir                          string                          `json:"run_dir"`
	GovernorMode                    string                          `json:"governor_mode"`
	Scenario                        ScenarioSpec                    `json:"scenario"`
	StartUTC                        string                          `json:"start_utc"`
	FinishUTC                       string                          `json:"finish_utc"`
	ActualDurationSec               float64                         `json:"actual_duration_sec"`
	Interrupted                     bool                            `json:"interrupted"`
	Outcome                         string                          `json:"outcome"`
	PeakProviderCPUPercent          float64                         `json:"peak_provider_cpu_percent"`
	AvgProviderCPUPercent           float64                         `json:"avg_provider_cpu_percent"`
	PeakCgroupAdjustedCPUPercent    float64                         `json:"peak_cgroup_adjusted_cpu_percent"`
	AvgCgroupAdjustedCPUPercent     float64                         `json:"avg_cgroup_adjusted_cpu_percent"`
	CPUConfidenceFinal              string                          `json:"cpu_confidence_final,omitempty"`
	CPUAuthoritativeFinal           bool                            `json:"cpu_authoritative_final"`
	CPUCapacitySourceFinal          string                          `json:"cpu_capacity_source_final,omitempty"`
	CPUCapacityCoresFinal           float64                         `json:"cpu_capacity_cores_final"`
	PeakProcessRSSBytes             uint64                          `json:"peak_process_rss_bytes"`
	MinProcessRSSBytes              uint64                          `json:"min_process_rss_bytes"`
	PeakCgroupMemoryBytes           uint64                          `json:"peak_cgroup_memory_bytes"`
	MaxPersistenceTotalBytes        uint64                          `json:"max_persistence_total_bytes"`
	FinalPersistenceTotalBytes      uint64                          `json:"final_persistence_total_bytes"`
	PeakWriteIOBytesPerSec          float64                         `json:"peak_write_io_bytes_per_sec"`
	AvgWriteIOBytesPerSec           float64                         `json:"avg_write_io_bytes_per_sec"`
	Max60sRollingWriteIOBytesPerSec float64                         `json:"max_60s_rolling_write_io_bytes_per_sec"`
	Max60sRollingWriteIOKBPerSecSI  float64                         `json:"max_60s_rolling_write_io_kb_per_sec_si"`
	Max60sRollingWriteIOKiBPerSec   float64                         `json:"max_60s_rolling_write_io_kib_per_sec"`
	Max60sRollingWindowValid        bool                            `json:"max_60s_rolling_window_valid"`
	Max60sRollingWindowStartSec     float64                         `json:"max_60s_rolling_window_start_sec"`
	Max60sRollingWindowEndSec       float64                         `json:"max_60s_rolling_window_end_sec"`
	Max60sRollingWindowStartUTC     string                          `json:"max_60s_rolling_window_start_utc,omitempty"`
	Max60sRollingWindowEndUTC       string                          `json:"max_60s_rolling_window_end_utc,omitempty"`
	Max60sRollingWindowBytes        uint64                          `json:"max_60s_rolling_window_bytes"`
	BurstOnlyWriteIOBytesPerSec     float64                         `json:"burst_only_write_io_bytes_per_sec"`
	BurstOnlyWriteIOKBPerSecSI      float64                         `json:"burst_only_write_io_kb_per_sec_si"`
	TotalWriteBytes                 uint64                          `json:"total_write_bytes"`
	PeakQueueSaturationPercent      float64                         `json:"peak_queue_saturation_percent"`
	TotalPressureEpisodes           uint64                          `json:"total_pressure_episodes"`
	TotalBlockedEnqueueAttempts     uint64                          `json:"total_blocked_enqueue_attempts"`
	DegradedSamples                 int                             `json:"degraded_samples"`
	TotalSamples                    int                             `json:"total_samples"`
	GovernorTransitionsObserved     int                             `json:"governor_transitions_observed"`
	StorageBudgetBytesSetting       uint64                          `json:"storage_budget_bytes_setting"`
	ReceiverMode                    ReceiverMode                    `json:"receiver_mode"`
	ReceiverStats                   ReceiverStats                   `json:"receiver_stats"`
	GroupWriterDiag                 *storage.GroupWriterDiagnostics `json:"group_writer_diag,omitempty"`
	TableFootprints                 []storage.TableFootprint        `json:"table_footprints,omitempty"`
	Supervisor                      *SupervisorSummary              `json:"supervisor,omitempty"`
	CollectorAdaptation             *CollectorAdaptationSummary     `json:"collector_adaptation,omitempty"`
	Reconciliation                  EventReconciliation             `json:"reconciliation"`
	Errors                          []string                        `json:"errors"`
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

	// Isolated mock HTTP receiver configured via ReceiverMode A-E (never claims PG durability).
	rmode := cfg.ReceiverMode
	if rmode == "" {
		rmode = ReceiverModeHTTP404
	}
	rcfg := ReceiverConfig{
		Mode:             rmode,
		AsyncCommitDelay: cfg.AsyncCommitDelay,
		OutageAfter:      cfg.OutageAfter,
		OutageDuration:   cfg.OutageDuration,
	}
	mockSrv := NewQualificationReceiver(rcfg)
	defer mockSrv.Close()

	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = cfg.SQLiteGroupWriterEnabled
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, idPath, SQLiteDefaultQuota, gwCfg)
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

	fwd := forwarder.NewForwarder(mockSrv.URL(), tenantID, db)

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()
	shutdownCoord := resourcereport.NewShutdownCoordinator(runCancel, drainCancel, 30*time.Second)

	govMode := cfg.GovernorMode
	if govMode == "" {
		govMode = GovernorModeProduction
	}
	liveCollectors := govMode == GovernorModeProduction && !cfg.DisableLiveCollectors
	invInterval := cfg.CollectorInventoryInterval
	if invInterval <= 0 {
		invInterval = 5 * time.Second
	}
	fsProbeInterval := cfg.CollectorFSProbeInterval
	if fsProbeInterval <= 0 {
		fsProbeInterval = 1 * time.Second
	}

	var supervisorTrigger atomic.Pointer[func(string, bool)]
	var committedHintCount atomic.Uint64
	var triggerReasonMu sync.Mutex
	lastTriggerReason := "startup_baseline"
	setLastTriggerReason := func(r string) {
		if r == "" {
			return
		}
		triggerReasonMu.Lock()
		lastTriggerReason = r
		triggerReasonMu.Unlock()
	}
	getLastTriggerReason := func() string {
		triggerReasonMu.Lock()
		defer triggerReasonMu.Unlock()
		return lastTriggerReason
	}

	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID:           tenantID,
		SiteID:             siteID,
		AssetID:            deviceID,
		DeviceID:           deviceID,
		EmergencySpillPath: spillPath,
		OnCommitted: func(cctx context.Context, ev *events.CanonicalEvent) {
			_ = cctx
			// Once an event commits to SQLite, use drainCtx so shutdown cancellation cannot interrupt scan-status persistence mid-evaluation.
			_ = detEngine.Evaluate(drainCtx, ev)
			fwd.Wakeup()
			if committedHintCount.Add(1)%governor.DefaultIngestionBatchTriggerInterval == 0 {
				if trigPtr := supervisorTrigger.Load(); trigPtr != nil {
					setLastTriggerReason("ingestion_batch")
					(*trigPtr)("ingestion_batch", false)
				}
			}
		},
		OnCommittedBatch: func(cctx context.Context, committed []*events.CanonicalEvent) {
			_ = cctx
			_ = detEngine.EvaluateBatch(drainCtx, committed)
			fwd.Wakeup()
			after := committedHintCount.Add(uint64(len(committed)))
			before := after - uint64(len(committed))
			if before/governor.DefaultIngestionBatchTriggerInterval != after/governor.DefaultIngestionBatchTriggerInterval {
				if trigPtr := supervisorTrigger.Load(); trigPtr != nil {
					setLastTriggerReason("ingestion_batch")
					(*trigPtr)("ingestion_batch", false)
				}
			}
		},
	})

	healthCh := make(chan *health.Signal, 128)
	healthMgr := health.NewManager(deviceID, tenantID, siteID, healthCh)
	db.SetHealthNotifier(healthMgr)

	govMetrics := governor.NewGovernorMetrics(time.Now)
	var govTransitions atomic.Int64
	var elevatedObserved atomic.Bool
	var recoveredAfterElevation atomic.Bool
	var transMu sync.Mutex
	var transitions []SupervisorTransitionRecord

	// Preserve exact production threshold constants (no threshold changes allowed).
	govCfg := governor.Config{
		CPUSaverThreshold: 80, CPUEmergencyThreshold: 90, CPURecoveryMargin: 5,
		MemorySaverBytes: 200 * 1024 * 1024, MemoryEmergencyBytes: 300 * 1024 * 1024, MemoryRecoveryMarginBytes: 10 * 1024 * 1024,
		StorageSaverRatio: 0.7, StorageEmergencyRatio: 0.9, StorageRecoveryMarginRatio: 0.05,
		QueueSaverRatio: 0.7, QueueEmergencyRatio: 0.9, QueueRecoveryMarginRatio: 0.05,
		RecoveryDuration: 30 * time.Second,
	}
	if cfg.unitTestSupervisorCfgFn != nil {
		var tmpSup governor.SupervisorConfig
		cfg.unitTestSupervisorCfgFn(&tmpSup)
		if tmpSup.RecoveryDuration > 0 {
			govCfg.RecoveryDuration = tmpSup.RecoveryDuration
		}
	}
	adaptMgr := governor.NewAdaptationManager()
	gov, err := governor.NewGovernor(govCfg, time.Now, func(tr governor.Transition) {
		govTransitions.Add(1)
		govMetrics.RecordTransition(tr)
		adaptMgr.OnTransition(tr)
		if tr.NewState != governor.StateNormal {
			elevatedObserved.Store(true)
		} else if elevatedObserved.Load() {
			recoveredAfterElevation.Store(true)
		}
		transMu.Lock()
		transitions = append(transitions, SupervisorTransitionRecord{
			Timestamp:     tr.ObservedAt.UTC().Format(time.RFC3339Nano),
			ElapsedSec:    tr.ObservedAt.Sub(startTime).Seconds(),
			PreviousState: string(tr.PreviousState),
			NewState:      string(tr.NewState),
			Reason:        tr.Reason,
			TriggerSource: getLastTriggerReason(),
		})
		transMu.Unlock()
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
	coord.SetHealthNotifier(healthMgr)

	healthDrainDone := make(chan struct{})
	go func() {
		defer close(healthDrainDone)
		for {
			select {
			case <-runCtx.Done():
				return
			case <-healthCh:
			}
		}
	}()
	go func() {
		_ = healthMgr.Start(runCtx)
	}()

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

	runtimeSigsFn := func() governor.RuntimeSignals {
		return governor.RuntimeSignals{
			QueueDepth:        eventQ.Depth(),
			QueueCapacity:     eventQ.Capacity(),
			QueueOldestAgeSec: eventQ.OldestEventAge(),
			NetworkState:      fwd.NetworkState(),
		}
	}

	var measureWg sync.WaitGroup
	var measureErr error
	var measureJoin func() error
	var sup *governor.Supervisor
	var supervisorStop func() error
	var supStepsMu sync.Mutex
	var supervisorSteps []SupervisorStepRecord

	if govMode == GovernorModeMeasurement {
		measureWg.Add(1)
		measureJoin = func() error {
			measureWg.Wait()
			return measureErr
		}
		go func() {
			defer measureWg.Done()
			measureErr = resourcereport.RunMeasurementRunner(
				runCtx,
				repCfg,
				reporter,
				coord,
				govMetrics,
				runtimeSigsFn,
				shutdownCoord,
				func() (uint64, uint64) {
					return eventQ.BlockedEnqueueAttemptsTotal(), eventQ.PressureEpisodesTotal()
				},
			)
		}()
	} else {
		// Prime CPU/storage baseline at startup exactly like agent/cmd/endpoint/main.go.
		_, _ = coord.Step(runCtx, runtimeSigsFn())

		var prevStepDoneAt time.Time
		var prevGovState governor.HostResourceState = gov.CurrentState()
		var ceilingInterval time.Duration
		supCfg := governor.SupervisorConfig{
			RuntimeSignalsFunc: runtimeSigsFn,
		}
		if cfg.unitTestSupervisorCfgFn != nil {
			cfg.unitTestSupervisorCfgFn(&supCfg)
		}
		ceilingInterval = supCfg.SupervisoryCeiling
		if ceilingInterval <= 0 {
			ceilingInterval = governor.DefaultSupervisorCeilingInterval
		}

		supCfg.OnStep = func(res governor.StepResult, stepErr error) {
			now := time.Now().UTC()
			snap := govMetrics.Snapshot()
			stats := sup.Stats()

			supStepsMu.Lock()
			idx := len(supervisorSteps) + 1
			var sincePrev float64
			var driftMsPtr *float64
			if !prevStepDoneAt.IsZero() {
				sincePrev = now.Sub(prevStepDoneAt).Seconds()
				if stats.LastTriggerReason == "supervisory_ceiling" {
					driftMs := (now.Sub(prevStepDoneAt) - ceilingInterval).Seconds() * 1000.0
					driftMsPtr = &driftMs
				}
			}
			prevStepDoneAt = now

			var cpuPtr *float64
			if snap.AgentCPUPercent.Valid {
				v := snap.AgentCPUPercent.Value
				cpuPtr = &v
			}
			var rssPtr *uint64
			if snap.AgentRSSBytes.Valid {
				v := snap.AgentRSSBytes.Value
				rssPtr = &v
			}
			var storPtr *uint64
			if snap.DiskStorageUsedBytes.Valid {
				v := snap.DiskStorageUsedBytes.Value
				storPtr = &v
			}
			var ioPtr *float64
			if snap.DiskWritePressureBytesSec.Valid {
				v := snap.DiskWritePressureBytesSec.Value
				ioPtr = &v
			}
			var qSat float64
			if snap.QueueSaturationPercent.Valid {
				qSat = snap.QueueSaturationPercent.Value * 100.0
			}
			errStr := ""
			if stepErr != nil {
				errStr = stepErr.Error()
			}
			transitioned := res.GovernorState != prevGovState
			prevGovState = res.GovernorState
			supervisorSteps = append(supervisorSteps, SupervisorStepRecord{
				StepIndex:              idx,
				Timestamp:              now.Format(time.RFC3339Nano),
				ElapsedSec:             now.Sub(startTime).Seconds(),
				Reason:                 stats.LastTriggerReason,
				SincePrevStepSec:       sincePrev,
				ExpectedCeilingDriftMs: driftMsPtr,
				ProviderCPUPercent:     cpuPtr,
				CPUConfidence:          string(res.CPUConfidence),
				CPUAuthoritative:       res.CPUAuthoritative,
				CPUCapacityCores:       res.CPUCapacityCores,
				CPUCapacitySource:      res.CPUCapacitySource,
				RSSBytes:               rssPtr,
				PersistenceBytes:       storPtr,
				WriteIOBytesPerSec:     ioPtr,
				QueueSaturationPercent: qSat,
				GovernorState:          string(res.GovernorState),
				StorageState:           string(res.StorageState),
				StorageBlocked:         res.StorageBlocked,
				TelemetryDegraded:      snap.TelemetryDegraded,
				Transitioned:           transitioned,
				StepError:              errStr,
			})
			supStepsMu.Unlock()
		}

		var supErr error
		sup, supErr = governor.NewSupervisor(coord, supCfg)
		if supErr != nil {
			_ = fwd.Stop()
			_ = db.Close()
			return nil, fmt.Errorf("init supervisor: %w", supErr)
		}
		if startErr := sup.Start(runCtx); startErr != nil {
			_ = fwd.Stop()
			_ = db.Close()
			return nil, fmt.Errorf("start supervisor: %w", startErr)
		}
		prevStepDoneAt = time.Now().UTC()
		trigFn := func(reason string, urgent bool) {
			setLastTriggerReason(reason)
			sup.TryTrigger(reason, urgent)
		}
		supervisorTrigger.Store(&trigFn)
		eventQ.SetPressureHook(func(urgent bool) {
			setLastTriggerReason("queue_edge")
			sup.TryTrigger("queue_edge", urgent)
		})
		fwd.SetNetworkStateHook(func(st governor.NetworkState) {
			reason := "network_transition_" + string(st)
			setLastTriggerReason(reason)
			sup.TryTrigger(reason, st == governor.NetworkOffline)
		})
		supervisorStop = func() error {
			eventQ.SetPressureHook(nil)
			fwd.SetNetworkStateHook(nil)
			supervisorTrigger.Store(nil)
			return sup.Stop()
		}
	}

	var fsCol *filesystem.Collector
	var invCol *inventory.Collector
	var colMu sync.Mutex
	var fsCreatesEmitted, fsModifiesEmitted, fsOtherEmitted, invSnapshotsEmitted uint64
	eventsByGovState := make(map[string]map[string]uint64)
	var invIntervalsNormal, invIntervalsSaver []float64
	var invMaxObservedInterval float64
	var collectorOut chan *events.CanonicalEvent
	stopCollectorDrain := make(chan struct{})
	collectorDrainDone := make(chan struct{})
	fsProbeDone := make(chan struct{})

	if liveCollectors {
		fsWatchDir := filepath.Join(workDir, "fs_watch")
		if mkErr := os.MkdirAll(fsWatchDir, 0700); mkErr != nil {
			if supervisorStop != nil {
				_ = supervisorStop()
			}
			_ = fwd.Stop()
			_ = db.Close()
			return nil, fmt.Errorf("create fs watch dir: %w", mkErr)
		}
		collectorOut = make(chan *events.CanonicalEvent, 256)

		fsCol = filesystem.NewCollector(&config.Config{
			TenantID:     tenantID,
			SiteID:       siteID,
			MonitorPaths: []string{fsWatchDir},
		})
		fsCol.SetExternalLossSink(lossBridge)
		adaptMgr.Register(fsCol)

		invCol = inventory.NewCollector(&config.Config{
			TenantID:          tenantID,
			SiteID:            siteID,
			InventoryInterval: invInterval.String(),
		})
		invCol.SetExternalLossSink(lossBridge)
		adaptMgr.Register(invCol)

		go func() {
			defer close(collectorDrainDone)
			var lastInvAt time.Time
			var lastInvState governor.HostResourceState
			recordByState := func(st governor.HostResourceState, metricKey string) {
				key := string(st)
				if key == "" {
					key = string(governor.StateNormal)
				}
				m, ok := eventsByGovState[key]
				if !ok {
					m = make(map[string]uint64)
					eventsByGovState[key] = m
				}
				m[metricKey]++
			}
			handleColEv := func(ev *events.CanonicalEvent) {
				if ev == nil {
					return
				}
				colMu.Lock()
				defer colMu.Unlock()
				switch ev.Category {
				case "filesystem":
					st := fsCol.GetResourceState()
					switch ev.Action {
					case "FILE_CREATE":
						fsCreatesEmitted++
						recordByState(st, "fs_create")
					case "FILE_MODIFY":
						fsModifiesEmitted++
						recordByState(st, "fs_modify")
					default:
						fsOtherEmitted++
						recordByState(st, "fs_other")
					}
				case "inventory":
					now := time.Now()
					st := invCol.GetResourceState()
					invSnapshotsEmitted++
					recordByState(st, "inv_snapshot")
					if !lastInvAt.IsZero() {
						dt := now.Sub(lastInvAt).Seconds()
						if dt > invMaxObservedInterval {
							invMaxObservedInterval = dt
						}
						if st == governor.StateResourceSaver || lastInvState == governor.StateResourceSaver {
							invIntervalsSaver = append(invIntervalsSaver, dt)
						} else if st == governor.StateNormal && lastInvState == governor.StateNormal {
							invIntervalsNormal = append(invIntervalsNormal, dt)
						}
					}
					lastInvAt = now
					lastInvState = st
				}
			}
			for {
				select {
				case ev := <-collectorOut:
					handleColEv(ev)
				case <-stopCollectorDrain:
					for {
						select {
						case ev := <-collectorOut:
							handleColEv(ev)
						default:
							return
						}
					}
				}
			}
		}()

		if err := fsCol.Start(runCtx, collectorOut); err != nil {
			close(stopCollectorDrain)
			<-collectorDrainDone
			if supervisorStop != nil {
				_ = supervisorStop()
			}
			_ = fwd.Stop()
			_ = db.Close()
			return nil, fmt.Errorf("start filesystem collector: %w", err)
		}
		if err := invCol.Start(runCtx, collectorOut); err != nil {
			_ = fsCol.Stop()
			close(stopCollectorDrain)
			<-collectorDrainDone
			if supervisorStop != nil {
				_ = supervisorStop()
			}
			_ = fwd.Stop()
			_ = db.Close()
			return nil, fmt.Errorf("start inventory collector: %w", err)
		}

		go func() {
			defer close(fsProbeDone)
			ticker := time.NewTicker(fsProbeInterval)
			defer ticker.Stop()
			var seq int
			existingPath := filepath.Join(fsWatchDir, "probe_modify.txt")
			_ = os.WriteFile(existingPath, []byte("seed"), 0600)
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					seq++
					if seq%2 == 1 {
						_ = os.WriteFile(existingPath, []byte(fmt.Sprintf("mod_%d", seq)), 0600)
					} else {
						createPath := filepath.Join(fsWatchDir, fmt.Sprintf("probe_%d.txt", seq%8))
						_ = os.Remove(createPath)
						_ = os.WriteFile(createPath, []byte("create"), 0600)
					}
				}
			}
		}()
	} else {
		close(stopCollectorDrain)
		close(collectorDrainDone)
		close(fsProbeDone)
	}

	startObsSnap := CaptureCgroupSnapshot()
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
		unresolvedBudgetErr := governor.ErrMissingStorageBudget.Error()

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
			var writeIO float64
			var writeIOValid bool
			if idx > 1 && prevSnap.ProcIOWriteBytes != nil && currSnap.ProcIOWriteBytes != nil {
				if bps, ok := ComputeWriteIOBytesPerSec(*prevSnap.ProcIOWriteBytes, *currSnap.ProcIOWriteBytes, wallSec); ok {
					writeIO = bps
					writeIOValid = true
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
			snap := govMetrics.Snapshot()

			var fsDrop, invSkip uint64
			if fsCol != nil {
				fsDrop = fsCol.DroppedEventsTotal()
			}
			if invCol != nil {
				invSkip = invCol.SkippedCyclesTotal()
			}

			var sampErrStr string
			var sampErrPtr *string
			if snap.StorageBlocked && snap.StorageState == governor.StorageStateUnconfigured {
				sampErrStr = unresolvedBudgetErr
				sampErrPtr = &unresolvedBudgetErr
			} else if snap.TelemetryDegraded {
				sampErrStr = string(snap.StorageState)
				sampErrPtr = &sampErrStr
			}

			obs := MeasurementRecord{
				SampleIndex:            idx,
				Timestamp:              now.UTC().Format(time.RFC3339Nano),
				ElapsedSec:             elapsed.Seconds(),
				WindowName:             windowNameAt(spec.Windows, elapsed),
				ProviderCPUPercent:     snap.AgentCPUPercent.Value,
				ProviderCPUValid:       snap.AgentCPUPercent.Valid,
				CPUConfidence:          string(snap.CPUConfidence),
				CPUAuthoritative:       snap.CPUAuthoritative,
				CPUSource:              snap.CPUCapacitySource,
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
				WriteIOBytesPerSec:     writeIO,
				WriteIOValid:           writeIOValid,
				ProcIOWriteBytes:       currSnap.ProcIOWriteBytes,
				QueueDepth:             qd.Value,
				QueueCapacity:          qc.Value,
				QueueSaturationPercent: qs.Value,
				PressureEpisodesTotal:  eventQ.PressureEpisodesTotal(),
				BlockedEnqueueAttempts: eventQ.BlockedEnqueueAttemptsTotal(),
				GovernorState:          string(gov.CurrentState()),
				StorageState:           string(snap.StorageState),
				Connectivity:           string(fwd.NetworkState()),
				StorageBudgetBlocked:   snap.StorageBlocked,
				TelemetryDegraded:      snap.TelemetryDegraded,
				FSDroppedTotal:         fsDrop,
				InvSkippedCyclesTotal:  invSkip,
				SamplingError:          sampErrStr,
			}
			samplesMu.Lock()
			obsSamples = append(obsSamples, obs)
			samplesMu.Unlock()

			if len(obsSamples) > 0 && cfg.RetentionPrototypeKeep > 0 {
				_, _ = db.CompactAckedCleanScanStatuses(context.Background(), cfg.RetentionPrototypeKeep, 500)
			}
			if govMode != GovernorModeMeasurement {
				persBytes := dbSz + walSz + shmSz + spillSz
				var rssPtr *uint64
				if procRSS > 0 {
					v := procRSS
					rssPtr = &v
				}
				var ioPtr *float64
				if writeIOValid {
					v := writeIO
					ioPtr = &v
				}
				var cpuPtr *float64
				if snap.AgentCPUPercent.Valid {
					v := snap.AgentCPUPercent.Value
					cpuPtr = &v
				}
				var qdPtr, qcPtr *uint64
				if qd.Valid {
					v := qd.Value
					qdPtr = &v
				}
				if qc.Valid {
					v := qc.Value
					qcPtr = &v
				}
				var qsPtr *float64
				if qs.Valid {
					v := qs.Value
					qsPtr = &v
				}
				blocked := eventQ.BlockedEnqueueAttemptsTotal()
				ep := eventQ.PressureEpisodesTotal()
				_ = reporter.AddSample(resourcereport.Sample{
					SampleIndex:                 idx,
					Timestamp:                   now.UTC().Format(time.RFC3339),
					CPUPercent:                  cpuPtr,
					RSSBytes:                    rssPtr,
					PersistenceBytes:            &persBytes,
					ContributingFiles:           resourcereport.InspectContributingFiles(dbPath, spillPath),
					WriteIOBytesPerSec:          ioPtr,
					QueueDepth:                  qdPtr,
					QueueCapacity:               qcPtr,
					QueueSaturationPercent:      qsPtr,
					BlockedEnqueueAttemptsTotal: &blocked,
					PressureEpisodesTotal:       &ep,
					BackpressureEventsTotal:     &blocked,
					Connectivity:                string(fwd.NetworkState()),
					GovernorState:               string(gov.CurrentState()),
					SamplingError:               sampErrPtr,
				})
			}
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

	// Wait for qualification/measurement duration expiry or parent context cancellation.
	var interrupted bool
	if govMode == GovernorModeMeasurement {
		select {
		case <-runCtx.Done():
			if ctx.Err() != nil {
				interrupted = true
			}
		}
	} else {
		durTimer := time.NewTimer(spec.RequiredDuration)
		select {
		case <-durTimer.C:
			if ctx.Err() == nil {
				shutdownCoord.Trigger("QUALIFICATION_COMPLETE")
			} else {
				interrupted = true
			}
		case <-runCtx.Done():
			if !durTimer.Stop() {
				select {
				case <-durTimer.C:
				default:
				}
			}
			if ctx.Err() != nil {
				interrupted = true
			}
		}
	}

	<-genDone
	<-obsDone
	<-fsProbeDone
	<-healthDrainDone

	var preCloseCounters *SQLiteStateCounters
	var preCloseErr error
	var tableFootprints []storage.TableFootprint

	var colsToStop []interfaces.Stopper
	if fsCol != nil {
		colsToStop = append(colsToStop, fsCol)
	}
	if invCol != nil {
		colsToStop = append(colsToStop, invCol)
	}

	shutdownErr := resourcereport.ExecuteShutdown(resourcereport.ShutdownParams{
		Context:        runCtx,
		ShutdownCoord:  shutdownCoord,
		Collectors:     colsToStop,
		EventQueue:     eventQ,
		IngestWait:     &ingestWg,
		Forwarder:      fwd,
		MeasureJoin:    measureJoin,
		SupervisorStop: supervisorStop,
		PreStorageCloseFlush: func(flushCtx context.Context) error {
			c, cancelFlush := context.WithTimeout(flushCtx, 5*time.Second)
			defer cancelFlush()
			flushErr := lossBridge.CloseAndFlush(c)
			preCloseCounters, preCloseErr = InspectSQLiteCounters(context.Background(), db.GetDB())
			tableFootprints, _ = db.InspectSQLiteTableFootprint(context.Background())
			return flushErr
		},
		Storage:             db,
		RawDB:               db.GetDB(),
		IngestionAccounting: ingestEngine.Accounting,
		ForwarderAccounting: fwd.Accounting,
		Reporter:            reporter,
	})

	if liveCollectors {
		close(stopCollectorDrain)
		<-collectorDrainDone
	}

	finishTime := time.Now().UTC()

	// Merge resource_report.json samples in measurement mode where aligned.
	var repParsed resourcereport.Report
	if rawRep, readRepErr := os.ReadFile(reportPath); readRepErr == nil {
		_ = json.Unmarshal(rawRep, &repParsed)
	}

	samplesMu.Lock()
	if govMode == GovernorModeMeasurement {
		for i := range obsSamples {
			if i < len(repParsed.Samples) {
				rs := repParsed.Samples[i]
				if rs.CPUPercent != nil {
					obsSamples[i].ProviderCPUPercent = *rs.CPUPercent
					obsSamples[i].ProviderCPUValid = true
				}
				if rs.SamplingError != nil {
					obsSamples[i].SamplingError = *rs.SamplingError
				}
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
	recvStats := mockSrv.Stats()
	writerDiag := db.WriterDiagnostics()

	reconcile := EventReconciliation{
		EventSourceClassification:    EventSourceClassificationSynthetic,
		CentralReceiverMode:          rcfg.ModeLabel(),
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
		ForwarderStatusAttemptsTotal: fwdAcc.StatusAttemptsTotal,
		ForwarderStatusDBAckedTotal:  fwdAcc.StatusDBAckedTotal,
		ForwarderStatusLocalAcked:    fwdAcc.StatusLocalAckedTotal,
		ForwarderStatusRetryTotal:    fwdAcc.StatusRetryTotal,
		ForwarderStatusConflictTotal: fwdAcc.StatusConflictTotal,
		ForwarderStatusPermFailTotal: fwdAcc.StatusPermanentFailureTotal,
		ForwarderStatus202NoCommit:   fwdAcc.StatusHTTPAcceptedWithoutCommitTotal,
		MockServerUniqueAccepted:     recvStats.UniqueEventsIngested,
		SQLiteCounters:               preCloseCounters,
	}
	reconcile.EvaluateConservation()

	supStepsMu.Lock()
	copiedSteps := append([]SupervisorStepRecord(nil), supervisorSteps...)
	supStepsMu.Unlock()

	transMu.Lock()
	copiedTrans := append([]SupervisorTransitionRecord(nil), transitions...)
	transMu.Unlock()

	var supSummary *SupervisorSummary
	if sup != nil {
		st := sup.Stats()
		sum := &SupervisorSummary{
			StepsExecuted:       st.StepsExecuted,
			SupervisoryBeats:    st.SupervisoryBeats,
			UrgentBypasses:      st.UrgentBypasses,
			UrgentDeferred:      st.UrgentDeferred,
			CooldownSuppressed:  st.CooldownSuppressed,
			RecoveryTimersFired: st.RecoveryTimersFired,
			Coalesced:           st.Coalesced,
			TriggerAttempts:     st.TriggerAttempts,
			TransitionCount:     len(copiedTrans),
			Transitions:         copiedTrans,
		}
		var driftSum, driftMax float64
		var driftCount int
		for _, step := range copiedSteps {
			if step.ExpectedCeilingDriftMs != nil {
				d := *step.ExpectedCeilingDriftMs
				driftSum += d
				if driftCount == 0 || d > driftMax {
					driftMax = d
				}
				driftCount++
			}
		}
		if driftCount > 0 {
			avg := driftSum / float64(driftCount)
			sum.MaxCeilingDriftMs = &driftMax
			sum.AvgCeilingDriftMs = &avg
		}
		supSummary = sum
	}

	var colSummary *CollectorAdaptationSummary
	if liveCollectors && fsCol != nil && invCol != nil {
		colMu.Lock()
		copiedEventsByState := make(map[string]map[string]uint64, len(eventsByGovState))
		for k, v := range eventsByGovState {
			inner := make(map[string]uint64, len(v))
			for ik, iv := range v {
				inner[ik] = iv
			}
			copiedEventsByState[k] = inner
		}
		cs := &CollectorAdaptationSummary{
			Enabled:                        true,
			RegisteredCollectors:           []string{"filesystem", "inventory"},
			UnthrottledCriticalCollectors:  []string{"process", "network", "usb"},
			FSCreatesEmitted:               fsCreatesEmitted,
			FSModifiesEmitted:              fsModifiesEmitted,
			FSOtherEmitted:                 fsOtherEmitted,
			FSDroppedTotal:                 fsCol.DroppedEventsTotal(),
			FSFinalState:                   string(fsCol.GetResourceState()),
			InvConfiguredIntervalSec:       invInterval.Seconds(),
			InvSnapshotsEmittedTotal:       invSnapshotsEmitted,
			InvSkippedCyclesTotal:          invCol.SkippedCyclesTotal(),
			InvFinalState:                  string(invCol.GetResourceState()),
			InvNormalIntervalSamples:       len(invIntervalsNormal),
			InvSaverIntervalSamples:        len(invIntervalsSaver),
			EventsByGovernorState:          copiedEventsByState,
			RecoveryObservedAfterElevation: recoveredAfterElevation.Load(),
		}
		if len(invIntervalsNormal) > 0 {
			var sum float64
			for _, v := range invIntervalsNormal {
				sum += v
			}
			mean := sum / float64(len(invIntervalsNormal))
			cs.InvMeanIntervalNormalSec = &mean
		}
		if len(invIntervalsSaver) > 0 {
			var sum float64
			for _, v := range invIntervalsSaver {
				sum += v
			}
			mean := sum / float64(len(invIntervalsSaver))
			cs.InvMeanIntervalSaverSec = &mean
		}
		if invMaxObservedInterval > 0 {
			mx := invMaxObservedInterval
			cs.InvMaxObservedIntervalSec = &mx
		}
		colMu.Unlock()
		colSummary = cs
	}

	finalSnap := govMetrics.Snapshot()
	res := buildRunResult(runID, runDir, govMode, spec, startTime, finishTime, interrupted, copiedSamples, &repParsed, finalSnap, supSummary, colSummary, int(govTransitions.Load()), reconcile, allErrors)
	envSnap := CaptureCgroupSnapshot()
	res.ReceiverMode = rmode
	res.ReceiverStats = recvStats
	res.GroupWriterDiag = &writerDiag
	res.TableFootprints = tableFootprints
	if startObsSnap.ProcIOWriteBytes != nil && envSnap.ProcIOWriteBytes != nil && *envSnap.ProcIOWriteBytes >= *startObsSnap.ProcIOWriteBytes {
		res.TotalWriteBytes = *envSnap.ProcIOWriteBytes - *startObsSnap.ProcIOWriteBytes
		if res.ActualDurationSec > 0 {
			res.AvgWriteIOBytesPerSec = float64(res.TotalWriteBytes) / res.ActualDurationSec
		}
	}
	rollSamples := make([]RollingWIOSample, 0, len(copiedSamples)+1)
	if startObsSnap.ProcIOWriteBytes != nil {
		rollSamples = append(rollSamples, RollingWIOSample{
			ElapsedSec:    0,
			TimestampUTC:  startTime.Format(time.RFC3339Nano),
			CumWriteBytes: startObsSnap.ProcIOWriteBytes,
		})
	}
	for _, s := range copiedSamples {
		rollSamples = append(rollSamples, RollingWIOSample{
			ElapsedSec:        s.ElapsedSec,
			TimestampUTC:      s.Timestamp,
			CumWriteBytes:     s.ProcIOWriteBytes,
			IntervalRateBPS:   s.WriteIOBytesPerSec,
			IntervalRateValid: s.WriteIOValid,
		})
	}
	rollRes := ComputeMax60sRollingWriteIO(rollSamples, 60.0)
	res.Max60sRollingWriteIOBytesPerSec = rollRes.MaxBytesPerSec
	res.Max60sRollingWriteIOKBPerSecSI = rollRes.MaxKBPerSecSI
	res.Max60sRollingWriteIOKiBPerSec = rollRes.MaxKiBPerSec
	res.Max60sRollingWindowValid = rollRes.WindowValid
	res.Max60sRollingWindowStartSec = rollRes.WindowStartSec
	res.Max60sRollingWindowEndSec = rollRes.WindowEndSec
	res.Max60sRollingWindowStartUTC = rollRes.WindowStartUTC
	res.Max60sRollingWindowEndUTC = rollRes.WindowEndUTC
	res.Max60sRollingWindowBytes = rollRes.WindowBytesDelta

	if err := writeQualificationPackage(runDir, cfg, envSnap, copiedSamples, copiedSteps, spec.Windows, res, reconcile, allErrors); err != nil {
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
	runID, runDir, govMode string,
	spec ScenarioSpec,
	startTime, finishTime time.Time,
	interrupted bool,
	samples []MeasurementRecord,
	rep *resourcereport.Report,
	finalSnap governor.MetricsSnapshot,
	supSummary *SupervisorSummary,
	colSummary *CollectorAdaptationSummary,
	transitions int,
	reconcile EventReconciliation,
	allErrors []string,
) *RunResult {
	res := &RunResult{
		RunID:                       runID,
		RunDir:                      runDir,
		GovernorMode:                govMode,
		Scenario:                    spec,
		StartUTC:                    startTime.Format(time.RFC3339),
		FinishUTC:                   finishTime.Format(time.RFC3339),
		ActualDurationSec:           finishTime.Sub(startTime).Seconds(),
		Interrupted:                 interrupted,
		CPUConfidenceFinal:          string(finalSnap.CPUConfidence),
		CPUAuthoritativeFinal:       finalSnap.CPUAuthoritative,
		CPUCapacitySourceFinal:      finalSnap.CPUCapacitySource,
		CPUCapacityCoresFinal:       finalSnap.CPUCapacityCores,
		StorageBudgetBytesSetting:   0,
		GovernorTransitionsObserved: transitions,
		Supervisor:                  supSummary,
		CollectorAdaptation:         colSummary,
		Reconciliation:              reconcile,
		Errors:                      allErrors,
	}

	if rep != nil {
		res.DegradedSamples = rep.Summary.DegradedSamples
		res.TotalSamples = rep.Summary.TotalSamples
	} else {
		res.TotalSamples = len(samples)
	}

	var sumProvCPU, sumCgCPU, sumWriteIO float64
	var provCPUCount, writeIOCount int
	for i, s := range samples {
		if s.ProviderCPUValid {
			sumProvCPU += s.ProviderCPUPercent
			provCPUCount++
			if s.ProviderCPUPercent > res.PeakProviderCPUPercent {
				res.PeakProviderCPUPercent = s.ProviderCPUPercent
			}
		}
		sumCgCPU += s.CgroupAdjustedCPUPct
		if s.CgroupAdjustedCPUPct > res.PeakCgroupAdjustedCPUPercent {
			res.PeakCgroupAdjustedCPUPercent = s.CgroupAdjustedCPUPct
		}
		if s.WriteIOValid {
			sumWriteIO += s.WriteIOBytesPerSec
			writeIOCount++
			if s.WriteIOBytesPerSec > res.PeakWriteIOBytesPerSec {
				res.PeakWriteIOBytesPerSec = s.WriteIOBytesPerSec
			}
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
	if provCPUCount > 0 {
		res.AvgProviderCPUPercent = sumProvCPU / float64(provCPUCount)
	}
	if len(samples) > 0 {
		res.AvgCgroupAdjustedCPUPercent = sumCgCPU / float64(len(samples))
	}
	if writeIOCount > 0 {
		res.AvgWriteIOBytesPerSec = sumWriteIO / float64(writeIOCount)
	}
	var burstBytes float64
	var burstDur float64
	for i := 1; i < len(samples); i++ {
		if !strings.Contains(samples[i].WindowName, "burst") {
			continue
		}
		dt := samples[i].ElapsedSec - samples[i-1].ElapsedSec
		if dt <= 0 {
			continue
		}
		if samples[i].ProcIOWriteBytes != nil && samples[i-1].ProcIOWriteBytes != nil && *samples[i].ProcIOWriteBytes >= *samples[i-1].ProcIOWriteBytes {
			burstBytes += float64(*samples[i].ProcIOWriteBytes - *samples[i-1].ProcIOWriteBytes)
			burstDur += dt
		} else if samples[i].WriteIOValid {
			burstBytes += samples[i].WriteIOBytesPerSec * dt
			burstDur += dt
		}
	}
	if burstDur > 0 {
		res.BurstOnlyWriteIOBytesPerSec = burstBytes / burstDur
		res.BurstOnlyWriteIOKBPerSecSI = res.BurstOnlyWriteIOBytesPerSec / 1000.0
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
				if s.WriteIOValid && s.WriteIOBytesPerSec > ws.PeakWriteIOBytesPerSec {
					ws.PeakWriteIOBytesPerSec = s.WriteIOBytesPerSec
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
	steps []SupervisorStepRecord,
	windows []RateWindow,
	res *RunResult,
	reconcile EventReconciliation,
	allErrors []string,
) error {
	manifest := map[string]interface{}{
		"run_id":                       res.RunID,
		"scenario_id":                  res.Scenario.ID,
		"governor_mode":                res.GovernorMode,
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
	if len(steps) > 0 {
		if err := writeJSONLFile(filepath.Join(runDir, "supervisor_steps.jsonl"), steps); err != nil {
			return err
		}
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

func writeJSONLFile[T any](path string, records []T) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	for _, s := range records {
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
