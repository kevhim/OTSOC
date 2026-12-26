//go:build qualification

package qualification

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

// ProdRateBenchConfig configures a controlled production-pipeline rate benchmark against real
// SQLiteStorage (with SQLiteGroupWriter either disabled or enabled).
type ProdRateBenchConfig struct {
	GroupWriterEnabled               bool
	TargetEPS                        float64
	Duration                         time.Duration
	WorkDir                          string
	PositiveFindingEveryN            uint64
	ForwardScanStatuses              bool
	QuotaBytes                       int64
	ReceiverMode                     ReceiverMode
	AsyncCommitDelay                 time.Duration
	OutageAfter                      time.Duration
	OutageDuration                   time.Duration
	DrainTimeout                     time.Duration
	SkipDetection                    bool
	SkipForwarder                    bool
	DeferRemoval                     bool
	PrepopulateRemoveOnly            bool
	PageSize                         int
	PreCloseSnapshotDir              string
	GroupWriterLinger                time.Duration
	GroupWriterMaxAccumWait          time.Duration
	ExperimentalV2Ranges             bool
	ExperimentalCompactSeqRanges     bool
	ExperimentalGroupScanRangeWrites bool
}

// ProdRateBenchResult captures throughput, CPU, memory, write I/O (SI KB/s & KiB/s), SQLite
// triad growth, separate EventQueue vs Accumulation vs Writer latencies, recovery time, and conservation.
type ProdRateBenchResult struct {
	GroupWriterEnabled              bool                       `json:"group_writer_enabled"`
	WriterMode                      string                     `json:"writer_mode"`
	ReceiverMode                    ReceiverMode               `json:"receiver_mode"`
	ReceiverStats                   ReceiverStats              `json:"receiver_stats"`
	OS                              string                     `json:"os"`
	Arch                            string                     `json:"arch"`
	GoVersion                       string                     `json:"go_version"`
	TargetEPS                       float64                    `json:"target_eps"`
	DurationSec                     float64                    `json:"duration_sec"`
	AchievedEPS                     float64                    `json:"achieved_eps"`
	GeneratedEvents                 uint64                     `json:"generated_events"`
	EventsCommitted                 uint64                     `json:"events_committed"`
	FindingsCommitted               uint64                     `json:"findings_committed"`
	ScanStatusesCommitted           uint64                     `json:"scan_statuses_committed"`
	EventsRemoved                   uint64                     `json:"events_removed"`
	ScanStatusesAcked               uint64                     `json:"scan_statuses_acked"`
	StatusesCommittedAndAcked       bool                       `json:"statuses_committed_and_acked"`
	ForwarderStatusAttemptsTotal    uint64                     `json:"forwarder_status_attempts_total"`
	ForwarderStatusAckedTotal       uint64                     `json:"forwarder_status_acked_total"`
	ForwarderStatusRetryTotal       uint64                     `json:"forwarder_status_retry_total"`
	Attribution                     storage.WriteOpAttribution `json:"attribution"`
	TableFootprints                 []storage.TableFootprint   `json:"table_footprints,omitempty"`
	CommitCount                     uint64                     `json:"commit_count"`
	OpsPerTxAvg                     float64                    `json:"ops_per_tx_avg"`
	TxPerEvent                      float64                    `json:"tx_per_event"`
	GroupCoalescedBatches           uint64                     `json:"group_coalesced_batches"`
	SavepointFallbacks              uint64                     `json:"savepoint_fallbacks"`
	QuotaChecksExecuted             uint64                     `json:"quota_checks_executed"`
	MaxWriterQueueDepth             int                        `json:"max_writer_queue_depth"`
	AvgCPUPercent                   float64                    `json:"avg_cpu_percent"`
	P95CPUPercent                   float64                    `json:"p95_cpu_percent"`
	P99CPUPercent                   float64                    `json:"p99_cpu_percent"`
	PeakCPUPercent                  float64                    `json:"peak_cpu_percent"`
	AvgWriteIOBytesPerSec           float64                    `json:"avg_write_io_bytes_per_sec"`
	AvgWriteIOKBPerSecSI            float64                    `json:"avg_write_io_kb_per_sec_si"`
	AvgWriteIOKiBPerSec             float64                    `json:"avg_write_io_kib_per_sec"`
	PeakWriteIOBytesPerSec          float64                    `json:"peak_write_io_bytes_per_sec"`
	PeakWriteIOKBPerSecSI           float64                    `json:"peak_write_io_kb_per_sec_si"`
	PeakWriteIOKiBPerSec            float64                    `json:"peak_write_io_kib_per_sec"`
	Max60sRollingWriteIOBytesPerSec float64                    `json:"max_60s_rolling_write_io_bytes_per_sec"`
	Max60sRollingWriteIOKBPerSecSI  float64                    `json:"max_60s_rolling_write_io_kb_per_sec_si"`
	Max60sRollingWriteIOKiBPerSec   float64                    `json:"max_60s_rolling_write_io_kib_per_sec"`
	Max60sRollingWindowValid        bool                       `json:"max_60s_rolling_window_valid"`
	Max60sRollingWindowStartSec     float64                    `json:"max_60s_rolling_window_start_sec"`
	Max60sRollingWindowEndSec       float64                    `json:"max_60s_rolling_window_end_sec"`
	Max60sRollingWindowBytes        uint64                     `json:"max_60s_rolling_window_bytes"`
	TotalWriteBytes                 uint64                     `json:"total_write_bytes"`
	WriteBytesPerEvent              float64                    `json:"write_bytes_per_event"`
	PeakWALBytes                    int64                      `json:"peak_wal_bytes"`
	FinalWALBytes                   int64                      `json:"final_wal_bytes"`
	PeakDBBytes                     int64                      `json:"peak_db_bytes"`
	FinalDBBytes                    int64                      `json:"final_db_bytes"`
	PeakPersistenceBytes            int64                      `json:"peak_persistence_bytes"`
	FinalPersistenceBytes           int64                      `json:"final_persistence_bytes"`
	MaxEventQueueDepth              int                        `json:"max_event_queue_depth"`
	AvgEventQueueWaitMs             float64                    `json:"avg_event_queue_wait_ms"`
	MaxEventQueueWaitMs             float64                    `json:"max_event_queue_wait_ms"`
	AvgIngestAccumWaitMs            float64                    `json:"avg_ingest_accum_wait_ms"`
	MaxIngestAccumWaitMs            float64                    `json:"max_ingest_accum_wait_ms"`
	AvgWriterQueueWaitMs            float64                    `json:"avg_writer_queue_wait_ms"`
	MaxWriterQueueWaitMs            float64                    `json:"max_writer_queue_wait_ms"`
	AvgWriterAccumWaitMs            float64                    `json:"avg_writer_accum_wait_ms"`
	MaxWriterAccumWaitMs            float64                    `json:"max_writer_accum_wait_ms"`
	AvgCommitLatencyMs              float64                    `json:"avg_commit_latency_ms"`
	MaxCommitLatencyMs              float64                    `json:"max_commit_latency_ms"`
	AvgRSSBytes                     uint64                     `json:"avg_rss_bytes"`
	PeakRSSBytes                    uint64                     `json:"peak_rss_bytes"`
	RecoveryTimeMs                  float64                    `json:"recovery_time_ms"`
	ShutdownIncomplete              bool                       `json:"shutdown_incomplete"`
	MockUniqueIngested              uint64                     `json:"mock_unique_ingested"`
	Conserved                       bool                       `json:"conserved"`
	FinalCounters                   *SQLiteStateCounters       `json:"final_counters,omitempty"`
}

func statProdSQLiteTriad(dbPath string) (dbBytes, walBytes, shmBytes int64) {
	if fi, err := os.Stat(dbPath); err == nil {
		dbBytes = fi.Size()
	}
	if fi, err := os.Stat(dbPath + "-wal"); err == nil {
		walBytes = fi.Size()
	}
	if fi, err := os.Stat(dbPath + "-shm"); err == nil {
		shmBytes = fi.Size()
	}
	return dbBytes, walBytes, shmBytes
}

func percentileFloat64(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// RunProductionRateBenchmark executes a controlled rate benchmark using real production
// EventQueue, IngestionEngine, DetectionEngine, Forwarder, and SQLiteStorage components.
func RunProductionRateBenchmark(ctx context.Context, cfg ProdRateBenchConfig) (*ProdRateBenchResult, error) {
	if cfg.TargetEPS <= 0 {
		return nil, errors.New("target EPS must be positive")
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 12 * time.Second
	}
	if cfg.QuotaBytes <= 0 {
		cfg.QuotaBytes = SQLiteDefaultQuota
	}

	workDir := cfg.WorkDir
	cleanupWork := false
	if workDir == "" {
		var err error
		workDir, err = os.MkdirTemp("", "otsoc_prod_bench_*")
		if err != nil {
			return nil, err
		}
		cleanupWork = true
	} else if err := os.MkdirAll(workDir, 0700); err != nil {
		return nil, err
	}
	if cleanupWork {
		defer os.RemoveAll(workDir)
	}

	dbPath := filepath.Join(workDir, "agent.db")
	idPath := filepath.Join(workDir, "identity.json")
	spillPath := filepath.Join(workDir, "agent_emergency_spill.log")

	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = cfg.GroupWriterEnabled
	if cfg.GroupWriterLinger > 0 {
		gwCfg.Linger = cfg.GroupWriterLinger
	}
	if cfg.GroupWriterMaxAccumWait > 0 {
		gwCfg.MaxAccumulationWait = cfg.GroupWriterMaxAccumWait
	}
	if cfg.PageSize > 0 {
		gwCfg.PageSize = cfg.PageSize
	}
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, idPath, cfg.QuotaBytes, gwCfg)
	if err := db.Init(ctx); err != nil {
		return nil, fmt.Errorf("init storage: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	tenantID := "tenant-bench"
	siteID := "site-bench"
	deviceID := db.GetDeviceID()

	// Isolated HTTP mock receiver explicitly configured in ReceiverMode A-E (never claims PG durability).
	rmode := cfg.ReceiverMode
	if rmode == "" {
		if cfg.ForwardScanStatuses {
			rmode = ReceiverModeHTTP200
		} else {
			rmode = ReceiverModeHTTP404
		}
	}
	rcfg := ReceiverConfig{
		Mode:             rmode,
		AsyncCommitDelay: cfg.AsyncCommitDelay,
		OutageAfter:      cfg.OutageAfter,
		OutageDuration:   cfg.OutageDuration,
	}
	mockSrv := NewQualificationReceiver(rcfg)
	defer mockSrv.Close()

	rules := []detection.Rule{&detection.RealIOCExecRule{}}
	detEngine := detection.NewEngine(db, rules)
	eventQ := eventqueue.New(QueueDefaultSlots)
	var fwdStorage = any(db).(interface {
		RemoveEvent(context.Context, string) error
	})
	_ = fwdStorage
	var fwd *forwarder.Forwarder
	if cfg.DeferRemoval {
		fwd = forwarder.NewForwarder(mockSrv.URL(), tenantID, newDeferRemovalStorage(db))
	} else {
		fwd = forwarder.NewForwarder(mockSrv.URL(), tenantID, db)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var findingsCommitted atomic.Uint64
	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID:           tenantID,
		SiteID:             siteID,
		AssetID:            deviceID,
		DeviceID:           deviceID,
		EmergencySpillPath: spillPath,
		OnCommitted: func(cctx context.Context, ev *events.CanonicalEvent) {
			if !cfg.SkipDetection {
				res := detEngine.Evaluate(cctx, ev)
				if res != nil && res.FindingsCount > 0 {
					findingsCommitted.Add(uint64(res.FindingsCount))
				}
			}
			fwd.Wakeup()
		},
		OnCommittedBatch: func(cctx context.Context, committed []*events.CanonicalEvent) {
			if !cfg.SkipDetection {
				results := detEngine.EvaluateBatch(cctx, committed)
				var fCnt uint64
				for _, res := range results {
					if res != nil && res.FindingsCount > 0 {
						fCnt += uint64(res.FindingsCount)
					}
				}
				if fCnt > 0 {
					findingsCommitted.Add(fCnt)
				}
			}
			fwd.Wakeup()
		},
	})

	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		ingestEngine.Run(runCtx, ctx, eventQ.Out())
	}()

	if cfg.PrepopulateRemoveOnly {
		// Experiment C: prepopulate 2,000 events, snapshot I/O baseline, then measure RemoveEventsBatch only.
		totalTarget := int(cfg.TargetEPS * cfg.Duration.Seconds())
		if totalTarget < 1 {
			totalTarget = 2000
		}
		var ids []string
		for off := 0; off < totalTarget; off += 50 {
			end := off + 50
			if end > totalTarget {
				end = totalTarget
			}
			batch := make([]*events.CanonicalEvent, 0, end-off)
			for k := off; k < end; k++ {
				ev := buildProdBenchEvent(tenantID, siteID, deviceID, uint64(k+1), false)
				ev.DeviceID = deviceID
				ev.StreamGenerationID = db.GetStreamGenerationID()
				batch = append(batch, ev)
				ids = append(ids, ev.EventID)
			}
			if _, err := db.StoreBatch(ctx, batch); err != nil {
				return nil, fmt.Errorf("prepopulate StoreBatch: %w", err)
			}
		}
		_ = db.FlushGroupWriter(ctx)
		preSnap := CaptureCgroupSnapshot()
		preDiag := db.WriterDiagnostics()
		t0 := time.Now()
		for off := 0; off < len(ids); off += 50 {
			end := off + 50
			if end > len(ids) {
				end = len(ids)
			}
			if err := db.RemoveEventsBatch(ctx, ids[off:end]); err != nil {
				return nil, fmt.Errorf("RemoveEventsBatch: %w", err)
			}
		}
		_ = db.FlushGroupWriter(ctx)
		dur := time.Since(t0).Seconds()
		postSnap := CaptureCgroupSnapshot()
		postDiag := db.WriterDiagnostics()
		var wBytes uint64
		if preSnap.ProcIOWriteBytes != nil && postSnap.ProcIOWriteBytes != nil && *postSnap.ProcIOWriteBytes >= *preSnap.ProcIOWriteBytes {
			wBytes = *postSnap.ProcIOWriteBytes - *preSnap.ProcIOWriteBytes
		}
		dB, wB, sB := statProdSQLiteTriad(dbPath)
		_ = db.CloseWithContext(ctx)
		closed = true
		commits := postDiag.CommitCount - preDiag.CommitCount
		attr := subWriteAttribution(postDiag.Attribution, preDiag.Attribution)
		return &ProdRateBenchResult{
			GroupWriterEnabled:    cfg.GroupWriterEnabled,
			WriterMode:            db.WriterMode(),
			TargetEPS:             cfg.TargetEPS,
			DurationSec:           dur,
			GeneratedEvents:       uint64(totalTarget),
			EventsRemoved:         uint64(len(ids)),
			CommitCount:           commits,
			TotalWriteBytes:       wBytes,
			WriteBytesPerEvent:    float64(wBytes) / float64(len(ids)),
			AvgWriteIOBytesPerSec: float64(wBytes) / dur,
			AvgWriteIOKBPerSecSI:  (float64(wBytes) / dur) / 1000.0,
			FinalDBBytes:          dB,
			FinalWALBytes:         wB,
			FinalPersistenceBytes: dB + wB + sB,
			Conserved:             true,
			Attribution:           attr,
		}, nil
	}

	if cfg.ExperimentalV2Ranges {
		if err := db.InitExperimentalScanRanges(ctx); err != nil {
			return nil, fmt.Errorf("init experimental scan ranges: %w", err)
		}
		detEngine.SetExperimentalV2Ranges(true)
		fwd.SetExperimentalV2Ranges(true)
		fmt.Fprintf(os.Stderr, "EXPERIMENTAL: Candidate B (detection_scan_ranges) + v2 range forwarder enabled\n")
	}
	if cfg.ExperimentalCompactSeqRanges {
		db.SetExperimentalCompactSeqRanges(true)
		fmt.Fprintf(os.Stderr, "EXPERIMENTAL: Compact sequence-range persistence enabled\n")
	}
	if cfg.ExperimentalGroupScanRangeWrites {
		if !cfg.ExperimentalCompactSeqRanges {
			return nil, fmt.Errorf("experimental-group-scan-range-writes requires experimental-compact-seq-ranges")
		}
		db.SetExperimentalGroupScanRangeWrites(true)
		fmt.Fprintf(os.Stderr, "EXPERIMENTAL: Group-writer scan-range routing enabled\n")
	}
	if !cfg.SkipForwarder {
		if err := fwd.Start(runCtx); err != nil {
			return nil, fmt.Errorf("start forwarder: %w", err)
		}
	}

	prov, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		return nil, fmt.Errorf("resource provider: %w", err)
	}
	_, _, _ = prov.SampleCPU(ctx)
	_, _, _, _ = prov.SampleStorage(ctx)

	var sampMu sync.Mutex
	var cpuSamples, wioSamples []float64
	var peakCPU, cpuSum float64
	var peakWIO, wioSum float64
	var rssSum, peakRSS uint64
	var rssCount int
	var maxEqDepth int
	var peakWAL, peakDB, peakTotal int64

	startSnap := CaptureCgroupSnapshot()
	startTime := time.Now()
	prevSnap := startSnap
	prevSnapTime := startTime
	var rollSamples []RollingWIOSample
	if startSnap.ProcIOWriteBytes != nil {
		rollSamples = append(rollSamples, RollingWIOSample{
			ElapsedSec:    0,
			TimestampUTC:  startTime.UTC().Format(time.RFC3339Nano),
			CumWriteBytes: startSnap.ProcIOWriteBytes,
		})
	}

	sampCtx, cancelSamp := context.WithCancel(ctx)
	var sampWg sync.WaitGroup
	sampWg.Add(1)
	go func() {
		defer sampWg.Done()
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-sampCtx.Done():
				return
			case now := <-tick.C:
				snap := CaptureCgroupSnapshot()
				dt := now.Sub(prevSnapTime).Seconds()
				dB, wB, sB := statProdSQLiteTriad(dbPath)
				eqD := int(eventQ.Depth().Value)

				var cpuVal float64
				var haveCPU bool
				if dt > 0 && prevSnap.ProcStatTicks != nil && snap.ProcStatTicks != nil && snap.EffectiveCgroupCores != nil && *snap.EffectiveCgroupCores > 0 {
					cpuVal, haveCPU = ComputeCgroupCPUPercent(*prevSnap.ProcStatTicks, *snap.ProcStatTicks, dt, *snap.EffectiveCgroupCores)
				}
				if !haveCPU {
					if cv, _, cErr := prov.SampleCPU(sampCtx); cErr == nil && cv.Valid {
						cpuVal = cv.Value
						haveCPU = true
					}
				}

				var wioVal float64
				var haveWIO bool
				if dt > 0 && prevSnap.ProcIOWriteBytes != nil && snap.ProcIOWriteBytes != nil {
					wioVal, haveWIO = ComputeWriteIOBytesPerSec(*prevSnap.ProcIOWriteBytes, *snap.ProcIOWriteBytes, dt)
				}
				if !haveWIO {
					if _, wr, _, sErr := prov.SampleStorage(sampCtx); sErr == nil && wr.Valid {
						wioVal = wr.Value
						haveWIO = true
					}
				}

				var rssVal uint64
				var haveRSS bool
				if snap.ProcRSSBytes != nil {
					rssVal = *snap.ProcRSSBytes
					haveRSS = true
				} else if mem, _, mErr := prov.SampleMemory(sampCtx); mErr == nil && mem.Valid {
					rssVal = mem.Value
					haveRSS = true
				}

				sampMu.Lock()
				if eqD > maxEqDepth {
					maxEqDepth = eqD
				}
				if wB > peakWAL {
					peakWAL = wB
				}
				if dB > peakDB {
					peakDB = dB
				}
				if dB+wB+sB > peakTotal {
					peakTotal = dB + wB + sB
				}
				if haveRSS {
					rssSum += rssVal
					rssCount++
					if rssVal > peakRSS {
						peakRSS = rssVal
					}
				}
				if haveCPU {
					cpuSamples = append(cpuSamples, cpuVal)
					cpuSum += cpuVal
					if cpuVal > peakCPU {
						peakCPU = cpuVal
					}
				}
				if haveWIO {
					wioSamples = append(wioSamples, wioVal)
					wioSum += wioVal
					if wioVal > peakWIO {
						peakWIO = wioVal
					}
				}
				rollSamples = append(rollSamples, RollingWIOSample{
					ElapsedSec:        now.Sub(startTime).Seconds(),
					TimestampUTC:      now.UTC().Format(time.RFC3339Nano),
					CumWriteBytes:     snap.ProcIOWriteBytes,
					IntervalRateBPS:   wioVal,
					IntervalRateValid: haveWIO,
				})
				sampMu.Unlock()
				prevSnap = snap
				prevSnapTime = now
			}
		}
	}()

	totalTarget := int(cfg.TargetEPS * cfg.Duration.Seconds())
	if totalTarget < 1 {
		totalTarget = 1
	}
	interval := cfg.Duration / time.Duration(totalTarget)
	var generated uint64
	for i := 0; i < totalTarget; i++ {
		if ctx.Err() != nil {
			break
		}
		due := startTime.Add(time.Duration(i) * interval)
		if d := time.Until(due); d > 0 {
			timer := time.NewTimer(d)
			select {
			case <-ctx.Done():
				timer.Stop()
				goto afterGen
			case <-timer.C:
			}
		}
		seq := uint64(i + 1)
		positive := cfg.PositiveFindingEveryN > 0 && seq%cfg.PositiveFindingEveryN == 0
		ev := buildProdBenchEvent(tenantID, siteID, deviceID, seq, positive)
		if err := eventQ.Enqueue(ctx, ev); err == nil {
			generated++
		}
	}

afterGen:
	eventQ.Close()
	eventQ.WaitDrain()
	ingestWg.Wait()

	// Drain pending events cleanly, plus scan statuses when mode eventually confirms DBCommitted=true.
	drainWait := cfg.DrainTimeout
	if drainWait <= 0 {
		drainWait = 30 * time.Second
		if !rcfg.ExpectsEventualStatusAck() {
			drainWait = 10 * time.Second
		}
	}
	drainDeadline := time.Now().Add(drainWait)
	for time.Now().Before(drainDeadline) {
		fwd.Wakeup()
		counters, _ := InspectSQLiteCounters(ctx, db.GetDB())
		fwdNow := fwd.Accounting()
		if counters != nil && counters.PendingSourceEventsCount == 0 && counters.PendingFindingsCount == 0 {
			if rcfg.ExpectsEventualStatusAck() && !cfg.SkipDetection && !cfg.SkipForwarder {
				if cfg.ExperimentalV2Ranges {
					pendingRanges, _ := db.GetPendingScanRanges(ctx, 1)
					if len(pendingRanges) == 0 && counters.ScanStatusAckedRowsCount >= counters.ScanStatusRowsCount {
						break
					}
				} else if counters.ScanStatusAckedRowsCount >= int64(generated) {
					break
				}
			} else if fwdNow.StatusAttemptsTotal > 0 || cfg.SkipDetection || cfg.SkipForwarder {
				break
			}
		}
		if cfg.SkipForwarder && counters != nil && counters.PendingSourceEventsCount >= int64(generated) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = fwd.Stop()
	_ = db.FlushGroupWriter(ctx)

	cancelSamp()
	sampWg.Wait()

	endSnap := CaptureCgroupSnapshot()
	wallDur := time.Since(startTime).Seconds()

	counters, _ := InspectSQLiteCounters(ctx, db.GetDB())
	tableFootprints, _ := db.InspectSQLiteTableFootprint(ctx)
	dBFinal, wBFinal, sBFinal := statProdSQLiteTriad(dbPath)
	eqWait := eventQ.QueueWaitMetrics()
	ingAcc := ingestEngine.Accounting()
	ingBatch := ingestEngine.BatchMetrics()
	fwdAcc := fwd.Accounting()
	writerMode := db.WriterMode()

	if cfg.PreCloseSnapshotDir != "" {
		_ = os.MkdirAll(cfg.PreCloseSnapshotDir, 0o755)
		for _, suffix := range []string{"", "-wal", "-shm"} {
			src := dbPath + suffix
			if data, rErr := os.ReadFile(src); rErr == nil {
				_ = os.WriteFile(filepath.Join(cfg.PreCloseSnapshotDir, "agent.db"+suffix), data, 0o644)
			}
		}
	}
	var rangeRows, rangeCoveredSeqs int64
	var v2PendingRanges int
	if cfg.ExperimentalV2Ranges {
		rangeRows, rangeCoveredSeqs, _ = db.InspectExperimentalScanRangeCoverage(ctx)
		pr, _ := db.GetPendingScanRanges(ctx, 1)
		v2PendingRanges = len(pr)
		v2Diag := detEngine.V2DiagnosticsSnapshot()
		fmt.Fprintf(os.Stderr, "EXPERIMENTAL V2 COVERAGE: range_rows=%d covered_seqs=%d singleClean=%d batchClean=%d singleFinding=%d batchFinding=%d singleErr=%d batchErr=%d rangeFallback=%d\n",
			rangeRows, rangeCoveredSeqs, v2Diag.SingleClean, v2Diag.BatchClean, v2Diag.SingleFinding, v2Diag.BatchFinding, v2Diag.SingleError, v2Diag.BatchError, v2Diag.RangeFallback)
	}
	if err := db.CloseWithContext(ctx); err != nil {
		return nil, fmt.Errorf("close storage: %w", err)
	}
	closed = true
	writerDiag := db.WriterDiagnostics()

	// Measure WAL reopen recovery latency cleanly.
	recT0 := time.Now()
	reopen := storage.NewSQLiteStorageWithGroupWriter(dbPath, idPath, cfg.QuotaBytes, gwCfg)
	if err := reopen.Init(ctx); err != nil {
		return nil, fmt.Errorf("reopen recovery failed: %w", err)
	}
	recMs := float64(time.Since(recT0).Nanoseconds()) / 1e6
	_ = reopen.Close()

	recvStats := mockSrv.Stats()
	uniqueIngested := recvStats.UniqueEventsIngested

	sampMu.Lock()
	sortedCPU := append([]float64(nil), cpuSamples...)
	sort.Float64s(sortedCPU)
	avgCPU := 0.0
	if len(cpuSamples) > 0 {
		avgCPU = cpuSum / float64(len(cpuSamples))
	}
	if wallDur > 0 && startSnap.ProcStatTicks != nil && endSnap.ProcStatTicks != nil && endSnap.EffectiveCgroupCores != nil && *endSnap.EffectiveCgroupCores > 0 {
		if c, ok := ComputeCgroupCPUPercent(*startSnap.ProcStatTicks, *endSnap.ProcStatTicks, wallDur, *endSnap.EffectiveCgroupCores); ok {
			avgCPU = c
		}
	}
	avgWIO := 0.0
	if len(wioSamples) > 0 {
		avgWIO = wioSum / float64(len(wioSamples))
	}
	var totalWriteBytes uint64
	if startSnap.ProcIOWriteBytes != nil && endSnap.ProcIOWriteBytes != nil && *endSnap.ProcIOWriteBytes >= *startSnap.ProcIOWriteBytes {
		totalWriteBytes = *endSnap.ProcIOWriteBytes - *startSnap.ProcIOWriteBytes
		if wallDur > 0 {
			avgWIO = float64(totalWriteBytes) / wallDur
		}
	} else if avgWIO > 0 && wallDur > 0 {
		totalWriteBytes = uint64(avgWIO * wallDur)
	}
	var avgRSS uint64
	if rssCount > 0 {
		avgRSS = rssSum / uint64(rssCount)
	}
	rollRes := ComputeMax60sRollingWriteIO(rollSamples, 60.0)
	sampMu.Unlock()

	bytesPerEv := 0.0
	if ingAcc.CommittedTotal > 0 {
		bytesPerEv = float64(totalWriteBytes) / float64(ingAcc.CommittedTotal)
	}

	commitCount := writerDiag.CommitCount
	opsPerTx := writerDiag.OpsPerTxAvg
	txPerEv := 0.0
	if ingAcc.CommittedTotal > 0 {
		if cfg.GroupWriterEnabled {
			txPerEv = float64(commitCount) / float64(ingAcc.CommittedTotal)
		} else {
			// Legacy mode executes separate sync tx for Store, StoreScanStatus, RemoveEvent (+ finding + ack).
			estLegacyTx := ingAcc.CommittedTotal + findingsCommitted.Load() + fwdAcc.LocalRemovedTotal
			if counters != nil {
				estLegacyTx += uint64(counters.ScanStatusRowsCount + counters.ScanStatusAckedRowsCount)
			}
			commitCount = estLegacyTx
			txPerEv = float64(estLegacyTx) / float64(ingAcc.CommittedTotal)
			if commitCount > 0 {
				opsPerTx = 1.0
			}
		}
	}

	statusesCommittedAndAcked := counters != nil && counters.ScanStatusAckedRowsCount == int64(ingAcc.CommittedTotal)
	if cfg.ExperimentalV2Ranges {
		statusesCommittedAndAcked = counters != nil && counters.ScanStatusAckedRowsCount == counters.ScanStatusRowsCount && v2PendingRanges == 0
	}
	statusAckRequirement := true
	if rcfg.ExpectsEventualStatusAck() && !cfg.SkipDetection && !cfg.SkipForwarder {
		statusAckRequirement = statusesCommittedAndAcked
	} else if rcfg.Mode == ReceiverModeHTTP202 && rcfg.AsyncCommitDelay <= 0 {
		// Unconfirmed HTTP 202 must NEVER locally ACK scan statuses.
		statusAckRequirement = counters != nil && counters.ScanStatusAckedRowsCount == 0
	}

	conserved := generated == ingAcc.CommittedTotal &&
		ingAcc.IngestionOutcomeReconciled() &&
		counters != nil &&
		(((cfg.SkipForwarder || cfg.DeferRemoval) && counters.PendingSourceEventsCount == int64(ingAcc.CommittedTotal)) ||
			(!(cfg.SkipForwarder || cfg.DeferRemoval) && counters.PendingSourceEventsCount == 0)) &&
		counters.PendingFindingsCount == 0 &&
		((cfg.SkipDetection || cfg.SkipForwarder) ||
			(!cfg.ExperimentalV2Ranges && counters.ScanStatusRowsCount == int64(ingAcc.CommittedTotal)) ||
			(cfg.ExperimentalV2Ranges && counters.ScanStatusRowsCount+rangeCoveredSeqs >= int64(ingAcc.CommittedTotal))) &&
		statusAckRequirement &&
		(cfg.SkipForwarder || uniqueIngested >= ingAcc.CommittedTotal)

	return &ProdRateBenchResult{
		GroupWriterEnabled:              cfg.GroupWriterEnabled,
		WriterMode:                      writerMode,
		ReceiverMode:                    rmode,
		ReceiverStats:                   recvStats,
		OS:                              runtime.GOOS,
		Arch:                            runtime.GOARCH,
		GoVersion:                       runtime.Version(),
		TargetEPS:                       cfg.TargetEPS,
		DurationSec:                     wallDur,
		AchievedEPS:                     float64(ingAcc.CommittedTotal) / wallDur,
		GeneratedEvents:                 generated,
		EventsCommitted:                 ingAcc.CommittedTotal,
		FindingsCommitted:               findingsCommitted.Load(),
		ScanStatusesCommitted:           uint64(counters.ScanStatusRowsCount),
		EventsRemoved:                   fwdAcc.LocalRemovedTotal,
		ScanStatusesAcked:               uint64(counters.ScanStatusAckedRowsCount),
		StatusesCommittedAndAcked:       statusesCommittedAndAcked,
		ForwarderStatusAttemptsTotal:    fwdAcc.StatusAttemptsTotal,
		ForwarderStatusAckedTotal:       fwdAcc.StatusLocalAckedTotal,
		ForwarderStatusRetryTotal:       fwdAcc.StatusRetryTotal,
		Attribution:                     writerDiag.Attribution,
		TableFootprints:                 tableFootprints,
		CommitCount:                     commitCount,
		OpsPerTxAvg:                     opsPerTx,
		TxPerEvent:                      txPerEv,
		GroupCoalescedBatches:           writerDiag.GroupCoalescedBatches,
		SavepointFallbacks:              writerDiag.SavepointFallbacks,
		QuotaChecksExecuted:             writerDiag.QuotaChecksExecuted,
		MaxWriterQueueDepth:             writerDiag.MaxObservedQueueDepth,
		AvgCPUPercent:                   avgCPU,
		P95CPUPercent:                   percentileFloat64(sortedCPU, 95),
		P99CPUPercent:                   percentileFloat64(sortedCPU, 99),
		PeakCPUPercent:                  peakCPU,
		AvgWriteIOBytesPerSec:           avgWIO,
		AvgWriteIOKBPerSecSI:            avgWIO / 1000.0,
		AvgWriteIOKiBPerSec:             avgWIO / 1024.0,
		PeakWriteIOBytesPerSec:          peakWIO,
		PeakWriteIOKBPerSecSI:           peakWIO / 1000.0,
		PeakWriteIOKiBPerSec:            peakWIO / 1024.0,
		Max60sRollingWriteIOBytesPerSec: rollRes.MaxBytesPerSec,
		Max60sRollingWriteIOKBPerSecSI:  rollRes.MaxKBPerSecSI,
		Max60sRollingWriteIOKiBPerSec:   rollRes.MaxKiBPerSec,
		Max60sRollingWindowValid:        rollRes.WindowValid,
		Max60sRollingWindowStartSec:     rollRes.WindowStartSec,
		Max60sRollingWindowEndSec:       rollRes.WindowEndSec,
		Max60sRollingWindowBytes:        rollRes.WindowBytesDelta,
		TotalWriteBytes:                 totalWriteBytes,
		WriteBytesPerEvent:              bytesPerEv,
		PeakWALBytes:                    peakWAL,
		FinalWALBytes:                   wBFinal,
		PeakDBBytes:                     peakDB,
		FinalDBBytes:                    dBFinal,
		PeakPersistenceBytes:            peakTotal,
		FinalPersistenceBytes:           dBFinal + wBFinal + sBFinal,
		MaxEventQueueDepth:              maxEqDepth,
		AvgEventQueueWaitMs:             eqWait.AvgWaitMS,
		MaxEventQueueWaitMs:             eqWait.MaxWaitMS,
		AvgIngestAccumWaitMs:            ingBatch.AvgAccumulationWaitMS,
		MaxIngestAccumWaitMs:            ingBatch.MaxAccumulationWaitMS,
		AvgWriterQueueWaitMs:            writerDiag.AvgQueueWaitMS,
		MaxWriterQueueWaitMs:            writerDiag.MaxQueueWaitMS,
		AvgWriterAccumWaitMs:            writerDiag.AvgAccumulationWaitMS,
		MaxWriterAccumWaitMs:            writerDiag.MaxAccumulationWaitObservedMS,
		AvgCommitLatencyMs:              writerDiag.AvgCommitLatencyMS,
		MaxCommitLatencyMs:              writerDiag.MaxCommitLatencyMS,
		AvgRSSBytes:                     avgRSS,
		PeakRSSBytes:                    peakRSS,
		RecoveryTimeMs:                  recMs,
		ShutdownIncomplete:              writerDiag.ShutdownIncomplete,
		MockUniqueIngested:              uniqueIngested,
		Conserved:                       conserved,
		FinalCounters:                   counters,
	}, nil
}

func buildProdBenchEvent(tenantID, siteID, deviceID string, seq uint64, positive bool) *events.CanonicalEvent {
	var cat, src string
	switch seq % 3 {
	case 0:
		cat, src = "process/start", "bench_process"
	case 1:
		cat, src = "network/connection", "bench_network"
	default:
		cat, src = "file/modify", "bench_filesystem"
	}
	execPath := fmt.Sprintf("/usr/bin/benign_ot_sim_%d", seq%16)
	if positive {
		cat = "process/start"
		execPath = "/opt/malicious/bin/miner"
	}
	return &events.CanonicalEvent{
		EventID:       uuid.New().String(),
		TenantID:      tenantID,
		SiteID:        siteID,
		AssetID:       deviceID,
		OccurredAt:    time.Now().UTC(),
		Source:        src,
		Category:      cat,
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"event_source_type": "synthetic_pipeline_traffic",
			"synthetic_seq":     seq,
			"executable_path":   execPath,
		},
	}
}

// deferRemovalStorage is a qualification-only wrapper for Experiment B (Store + Forward, removal deferred).
type deferRemovalStorage struct {
	*storage.SQLiteStorage
	mu          sync.Mutex
	deferredIDs map[string]struct{}
}

func newDeferRemovalStorage(s *storage.SQLiteStorage) *deferRemovalStorage {
	return &deferRemovalStorage{
		SQLiteStorage: s,
		deferredIDs:   make(map[string]struct{}),
	}
}

func (d *deferRemovalStorage) markDeferred(ids ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		d.deferredIDs[id] = struct{}{}
	}
}

func (d *deferRemovalStorage) GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error) {
	evs, err := d.SQLiteStorage.GetPendingEvents(ctx, limit)
	if err != nil || len(evs) == 0 {
		return evs, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]*events.CanonicalEvent, 0, len(evs))
	for _, ev := range evs {
		if _, ok := d.deferredIDs[ev.EventID]; !ok {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (d *deferRemovalStorage) RemoveEvent(_ context.Context, id string) error {
	d.markDeferred(id)
	return nil
}

func (d *deferRemovalStorage) RemoveEventsBatch(_ context.Context, ids []string) error {
	d.markDeferred(ids...)
	return nil
}

func (d *deferRemovalStorage) CommitForwarderBatch(ctx context.Context, batch storage.ForwarderMutationBatch) (storage.ForwarderBatchResult, error) {
	d.markDeferred(batch.RemoveEventIDs...)
	batch.RemoveEventIDs = nil
	if len(batch.StatusAcks) == 0 && len(batch.StatusFailures) == 0 && len(batch.StatusConflicts) == 0 && len(batch.StatusPermanentFailures) == 0 {
		return storage.ForwarderBatchResult{}, nil
	}
	return d.SQLiteStorage.CommitForwarderBatch(ctx, batch)
}

func subWriteAttribution(post, pre storage.WriteOpAttribution) storage.WriteOpAttribution {
	sub := func(a, b uint64) uint64 {
		if a >= b {
			return a - b
		}
		return 0
	}
	out := post
	out.EventInserts = sub(post.EventInserts, pre.EventInserts)
	out.FindingInserts = sub(post.FindingInserts, pre.FindingInserts)
	out.EventDeletes = sub(post.EventDeletes, pre.EventDeletes)
	out.EventRetryUpdates = sub(post.EventRetryUpdates, pre.EventRetryUpdates)
	out.DLQMoves = sub(post.DLQMoves, pre.DLQMoves)
	out.ScanStatusInserts = sub(post.ScanStatusInserts, pre.ScanStatusInserts)
	out.ScanStatusUpserts = sub(post.ScanStatusUpserts, pre.ScanStatusUpserts)
	out.ScanStatusAckUpdates = sub(post.ScanStatusAckUpdates, pre.ScanStatusAckUpdates)
	out.ScanStatusRetryUpdates = sub(post.ScanStatusRetryUpdates, pre.ScanStatusRetryUpdates)
	out.ScanStatusConflictUpdates = sub(post.ScanStatusConflictUpdates, pre.ScanStatusConflictUpdates)
	out.ScanStatusPermFailUpdates = sub(post.ScanStatusPermFailUpdates, pre.ScanStatusPermFailUpdates)
	out.EvidenceRefWrites = sub(post.EvidenceRefWrites, pre.EvidenceRefWrites)
	out.EvidenceRefCompactions = sub(post.EvidenceRefCompactions, pre.EvidenceRefCompactions)
	out.SequenceLedgerWrites = sub(post.SequenceLedgerWrites, pre.SequenceLedgerWrites)
	out.WatermarkWrites = sub(post.WatermarkWrites, pre.WatermarkWrites)
	out.LossAccountingWrites = sub(post.LossAccountingWrites, pre.LossAccountingWrites)
	out.WALCheckpointsObserved = sub(post.WALCheckpointsObserved, pre.WALCheckpointsObserved)
	out.WALBytesGrownTotal = sub(post.WALBytesGrownTotal, pre.WALBytesGrownTotal)
	out.DBBytesGrownTotal = sub(post.DBBytesGrownTotal, pre.DBBytesGrownTotal)
	out.StoreBatchTxCount = sub(post.StoreBatchTxCount, pre.StoreBatchTxCount)
	out.StoreDetectionTxCount = sub(post.StoreDetectionTxCount, pre.StoreDetectionTxCount)
	out.RemoveEventsTxCount = sub(post.RemoveEventsTxCount, pre.RemoveEventsTxCount)
	out.CommitForwarderTxCount = sub(post.CommitForwarderTxCount, pre.CommitForwarderTxCount)
	out.ScanStatusTxCount = sub(post.ScanStatusTxCount, pre.ScanStatusTxCount)
	out.OtherTxCount = sub(post.OtherTxCount, pre.OtherTxCount)
	out.WriteOpsSubmitted = sub(post.WriteOpsSubmitted, pre.WriteOpsSubmitted)
	out.WriteOpsCommitted = sub(post.WriteOpsCommitted, pre.WriteOpsCommitted)
	out.RolledBackOps = sub(post.RolledBackOps, pre.RolledBackOps)
	out.SavepointIsolatedOps = sub(post.SavepointIsolatedOps, pre.SavepointIsolatedOps)
	out.UncertainCommits = sub(post.UncertainCommits, pre.UncertainCommits)
	return out
}
