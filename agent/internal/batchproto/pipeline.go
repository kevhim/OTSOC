package batchproto

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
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
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/qualification"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

// RateBenchConfig parameterizes one isolated rate benchmark run against real production SQLite schema/driver.
type RateBenchConfig struct {
	Strategy              StrategyKind
	TargetEPS             float64
	Duration              time.Duration
	WorkDir               string
	PositiveFindingEveryN uint64 // e.g. 20 -> 5% positive finding + evidence lineage
	ForwardScanStatuses   bool   // whether to invoke /v1/scan-statuses forwarding
	ReceiverMode          ReceiverMode
	FaultAttempts         int
	RepeatPermanentFault  bool
	HTTPTimeout           time.Duration
	BatchWaitOverride     time.Duration
	BatchSizeOverride     int
	QuotaBytes            int64
}

// RateBenchResult captures all 12 required Phase 4.3.7 throughput, resource, latency, and recovery metrics
// alongside explicit local-commit, remote-receipt, and remote-ACK boundary accounting.
type RateBenchResult struct {
	Strategy                   StrategyKind                       `json:"strategy"`
	ReceiverMode               ReceiverMode                       `json:"receiver_mode"`
	CentralDurabilityVerified  bool                               `json:"central_durability_verified"`
	OS                         string                             `json:"os"`
	Arch                       string                             `json:"arch"`
	GoVersion                  string                             `json:"go_version"`
	TargetEPS                  float64                            `json:"target_eps"`
	DurationSec                float64                            `json:"duration_sec"`
	AchievedEPS                float64                            `json:"achieved_eps"`
	GeneratedEvents            uint64                             `json:"generated_events"`
	EventsCommitted            uint64                             `json:"events_committed"`
	FindingsCommitted          uint64                             `json:"findings_committed"`
	ScanStatusesCommitted      uint64                             `json:"scan_statuses_committed"`
	EventsRemoved              uint64                             `json:"events_removed"`
	ScanStatusesAcked          uint64                             `json:"scan_statuses_acked"`
	ScanStatusesRetryWaitCount int64                              `json:"scan_statuses_retry_wait_count"`
	CommitCount                uint64                             `json:"commit_count"`
	TxPerEvent                 float64                            `json:"tx_per_event"`
	QuotaChecksExecuted        uint64                             `json:"quota_checks_executed"`
	GroupCoalescedBatches      uint64                             `json:"group_coalesced_batches"`
	AvgCPUPercent              float64                            `json:"avg_cpu_percent"`
	PeakCPUPercent             float64                            `json:"peak_cpu_percent"`
	AvgWriteIOBytesPerSec      float64                            `json:"avg_write_io_bytes_per_sec"`
	PeakWriteIOBytesPerSec     float64                            `json:"peak_write_io_bytes_per_sec"`
	TotalProcessWriteBytes     uint64                             `json:"total_process_write_bytes"`
	PeakWALBytes               int64                              `json:"peak_wal_bytes"`
	FinalWALBytes              int64                              `json:"final_wal_bytes"`
	PeakDBBytes                int64                              `json:"peak_db_bytes"`
	FinalDBBytes               int64                              `json:"final_db_bytes"`
	PeakPersistenceBytes       int64                              `json:"peak_persistence_bytes"`
	FinalPersistenceBytes      int64                              `json:"final_persistence_bytes"`
	MaxEventQueueDepth         int                                `json:"max_event_queue_depth"`
	MaxWriterQueueDepth        int64                              `json:"max_writer_queue_depth"`
	AvgEventQueueWaitMs        float64                            `json:"avg_event_queue_wait_ms"`
	MaxEventQueueWaitMs        float64                            `json:"max_event_queue_wait_ms"`
	AvgWriterQueueWaitMs       float64                            `json:"avg_writer_queue_wait_ms"`
	MaxWriterQueueWaitMs       float64                            `json:"max_writer_queue_wait_ms"`
	CommitLatencyP50Ms         float64                            `json:"commit_latency_p50_ms"`
	CommitLatencyP95Ms         float64                            `json:"commit_latency_p95_ms"`
	CommitLatencyP99Ms         float64                            `json:"commit_latency_p99_ms"`
	AvgRSSBytes                uint64                             `json:"avg_rss_bytes"`
	PeakRSSBytes               uint64                             `json:"peak_rss_bytes"`
	RecoveryTimeMs             float64                            `json:"recovery_time_ms"`
	MockUniqueIngested         uint64                             `json:"mock_unique_ingested"`
	Receiver                   ReceiverAccounting                 `json:"receiver_accounting"`
	Conserved                  bool                               `json:"conserved"`
	FinalCounters              *qualification.SQLiteStateCounters `json:"final_counters,omitempty"`
}

// RunRateBenchmark executes an end-to-end rate benchmark against production SQLite schema & driver.
func RunRateBenchmark(ctx context.Context, cfg RateBenchConfig) (*RateBenchResult, error) {
	if cfg.TargetEPS <= 0 {
		return nil, errors.New("target EPS must be positive")
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 10 * time.Second
	}
	workDir := cfg.WorkDir
	cleanupWork := false
	if workDir == "" {
		var err error
		workDir, err = os.MkdirTemp("", "otsoc_batchproto_rate_*")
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
	pCfg := DefaultConfig(cfg.Strategy)
	if cfg.QuotaBytes > 0 {
		pCfg.QuotaBytes = cfg.QuotaBytes
	}
	if cfg.BatchSizeOverride > 0 {
		pCfg.MaxBatchSize = cfg.BatchSizeOverride
	}
	if cfg.BatchWaitOverride > 0 {
		pCfg.MaxBatchWait = cfg.BatchWaitOverride
		pCfg.WriterLinger = cfg.BatchWaitOverride
	}

	store, err := Open(ctx, dbPath, idPath, pCfg)
	if err != nil {
		return nil, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = store.Close()
		}
	}()

	tenantID := "tenant-batchproto"
	siteID := "site-batchproto"
	deviceID := store.DeviceID()
	rules := []detection.Rule{&detection.RealIOCExecRule{}}

	rxMode := cfg.ReceiverMode
	if rxMode == "" {
		if cfg.ForwardScanStatuses {
			rxMode = ModeAAck
		} else {
			rxMode = ModeB404
		}
	}
	rx := NewQualificationReceiver(ReceiverConfig{
		Mode:            rxMode,
		TenantID:        tenantID,
		DeviceID:        deviceID,
		TimeoutDelay:    250 * time.Millisecond,
		FaultAttempts:   cfg.FaultAttempts,
		RepeatPermanent: cfg.RepeatPermanentFault,
	})
	defer rx.Close()
	mockSrvURL := rx.URL()

	clientTimeout := cfg.HTTPTimeout
	if clientTimeout <= 0 {
		clientTimeout = 5 * time.Second
	}
	client := &http.Client{Timeout: clientTimeout}
	eventQ := eventqueue.New(200)
	defer eventQ.Close()

	// Track per-event EventQueue wait times fairly.
	enqueuedAtMu := sync.Mutex{}
	enqueuedAtMap := make(map[string]time.Time, 1024)
	var eqWaitSumNs, eqWaitMaxNs, eqWaitCnt int64

	fwdWake := make(chan struct{}, 1)
	triggerFwd := func() {
		select {
		case fwdWake <- struct{}{}:
		default:
		}
	}

	ingestCtx, cancelIngest := context.WithCancel(ctx)
	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		consumeEventsLoop(ingestCtx, store, eventQ, pCfg, rules, &enqueuedAtMu, enqueuedAtMap, &eqWaitSumNs, &eqWaitMaxNs, &eqWaitCnt, triggerFwd)
	}()

	fwdCtx, cancelFwd := context.WithCancel(ctx)
	var fwdWg sync.WaitGroup
	fwdWg.Add(1)
	go func() {
		defer fwdWg.Done()
		forwardLoop(fwdCtx, store, client, mockSrvURL, tenantID, cfg.ForwardScanStatuses, pCfg, fwdWake)
	}()

	// Sample process CPU, Write IO, RSS, WAL/DB sizes, and queue depth across 500ms windows.
	var sampMu sync.Mutex
	var peakCPU, cpuSum float64
	var cpuCount int
	var peakWIO float64
	var rssSum, peakRSS uint64
	var rssCount int
	var maxEqDepth int
	var peakWAL, peakDB, peakTotal int64

	startSnap := qualification.CaptureCgroupSnapshot()
	startTime := time.Now()
	prevSnap := startSnap
	prevSnapTime := startTime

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
				snap := qualification.CaptureCgroupSnapshot()
				dt := now.Sub(prevSnapTime).Seconds()
				dB, wB, sB := statSQLiteTriad(dbPath)
				eqD := int(eventQ.Depth().Value)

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
				if snap.ProcRSSBytes != nil {
					rssSum += *snap.ProcRSSBytes
					rssCount++
					if *snap.ProcRSSBytes > peakRSS {
						peakRSS = *snap.ProcRSSBytes
					}
				}
				if dt > 0 && prevSnap.ProcStatTicks != nil && snap.ProcStatTicks != nil && snap.EffectiveCgroupCores != nil && *snap.EffectiveCgroupCores > 0 {
					if cpuPct, ok := qualification.ComputeCgroupCPUPercent(*prevSnap.ProcStatTicks, *snap.ProcStatTicks, dt, *snap.EffectiveCgroupCores); ok {
						cpuSum += cpuPct
						cpuCount++
						if cpuPct > peakCPU {
							peakCPU = cpuPct
						}
					}
				}
				if dt > 0 && prevSnap.ProcIOWriteBytes != nil && snap.ProcIOWriteBytes != nil {
					if wio, ok := qualification.ComputeWriteIOBytesPerSec(*prevSnap.ProcIOWriteBytes, *snap.ProcIOWriteBytes, dt); ok {
						if wio > peakWIO {
							peakWIO = wio
						}
					}
				}
				sampMu.Unlock()
				prevSnap = snap
				prevSnapTime = now
			}
		}
	}()

	// Deterministic event generation across exact Duration at TargetEPS.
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
			t := time.NewTimer(d)
			select {
			case <-ctx.Done():
				t.Stop()
				goto afterGen
			case <-t.C:
			}
		}
		seq := uint64(i + 1)
		positive := cfg.PositiveFindingEveryN > 0 && seq%cfg.PositiveFindingEveryN == 0
		ev := buildSourceOnlyEvent(tenantID, siteID, deviceID, "rate_bench", seq, positive)
		enqueuedAtMu.Lock()
		enqueuedAtMap[ev.EventID] = time.Now()
		enqueuedAtMu.Unlock()
		if err := eventQ.Enqueue(ctx, ev); err == nil {
			generated++
		}
	}
afterGen:
	// Close EventQueue first so outPump delivers every queued event before ingestion exits.
	eventQ.Close()
	eventQ.WaitDrain()
	ingestWg.Wait()
	cancelIngest()

	// Stop background forwarder goroutine BEFORE executing the final synchronous drain sweep.
	cancelFwd()
	fwdWg.Wait()

	// Drain remaining forwarder backlog synchronously until all committed events and expected scan statuses have settled.
	if rxMode != ModeCTimeout || !cfg.RepeatPermanentFault {
		store.SetClock(func() time.Time { return time.Now().Add(20 * time.Minute) })
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		drainForwarderSweep(context.Background(), store, client, mockSrvURL, tenantID, cfg.ForwardScanStatuses, pCfg)
		var pendingEvCnt int64
		_ = store.RawDB().QueryRow(`SELECT COUNT(*) FROM events WHERE state = 'PENDING'`).Scan(&pendingEvCnt)
		if pendingEvCnt == 0 {
			if !cfg.ForwardScanStatuses || rxMode == ModeB404 || (rxMode == ModeCTimeout && cfg.RepeatPermanentFault) {
				break
			}
			pendingSt, _ := store.Underlying().GetPendingScanStatuses(context.Background(), 1)
			if len(pendingSt) == 0 {
				break
			}
		} else if rxMode == ModeCTimeout && cfg.RepeatPermanentFault {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = store.Flush(context.Background())

	cancelSamp()
	sampWg.Wait()

	endSnap := qualification.CaptureCgroupSnapshot()
	wallDur := time.Since(startTime).Seconds()

	counters, _ := qualification.InspectSQLiteCounters(context.Background(), store.RawDB())
	var retryWaitCount int64
	_ = store.RawDB().QueryRow(`SELECT COUNT(*) FROM detection_scan_status WHERE transport_state = 'RETRY_WAIT'`).Scan(&retryWaitCount)
	stats := store.Snapshot()

	if err := store.Close(); err != nil {
		return nil, fmt.Errorf("close protostore: %w", err)
	}
	closed = true

	// Measure WAL reopen + production Init recovery latency.
	recT0 := time.Now()
	reopen := storage.NewSQLiteStorage(dbPath, idPath, pCfg.QuotaBytes)
	if err := reopen.Init(context.Background()); err != nil {
		return nil, fmt.Errorf("reopen recovery verify failed: %w", err)
	}
	recMs := float64(time.Since(recT0).Nanoseconds()) / 1e6
	_ = reopen.Close()

	rxSnap := rx.Snapshot()
	uniqueIngested := rxSnap.RemoteIngestUniqueReceived

	sampMu.Lock()
	avgCPU := 0.0
	if cpuCount > 0 {
		avgCPU = cpuSum / float64(cpuCount)
	}
	if wallDur > 0 && startSnap.ProcStatTicks != nil && endSnap.ProcStatTicks != nil && endSnap.EffectiveCgroupCores != nil && *endSnap.EffectiveCgroupCores > 0 {
		if totalCPU, ok := qualification.ComputeCgroupCPUPercent(*startSnap.ProcStatTicks, *endSnap.ProcStatTicks, wallDur, *endSnap.EffectiveCgroupCores); ok {
			avgCPU = totalCPU
		}
	}
	var totalWriteBytes uint64
	avgWIO := 0.0
	if startSnap.ProcIOWriteBytes != nil && endSnap.ProcIOWriteBytes != nil && *endSnap.ProcIOWriteBytes >= *startSnap.ProcIOWriteBytes {
		totalWriteBytes = *endSnap.ProcIOWriteBytes - *startSnap.ProcIOWriteBytes
		if wallDur > 0 {
			avgWIO = float64(totalWriteBytes) / wallDur
		}
	}
	var avgRSS uint64
	if rssCount > 0 {
		avgRSS = rssSum / uint64(rssCount)
	}
	sampMu.Unlock()

	var avgEQMs, maxEQMs float64
	if eqWaitCnt > 0 {
		avgEQMs = float64(eqWaitSumNs) / float64(eqWaitCnt) / 1e6
		maxEQMs = float64(eqWaitMaxNs) / 1e6
	}

	conserved := generated == stats.EventsCommitted &&
		stats.ScanStatusesCommitted == stats.EventsCommitted &&
		counters != nil
	if rxMode != ModeCTimeout || !cfg.RepeatPermanentFault {
		conserved = conserved &&
			uniqueIngested >= stats.EventsCommitted+stats.FindingsCommitted &&
			stats.EventsRemoved == stats.EventsCommitted+stats.FindingsCommitted &&
			counters.PendingSourceEventsCount == 0 && counters.PendingFindingsCount == 0
	} else {
		conserved = conserved &&
			stats.EventsRemoved == 0 &&
			counters.PendingSourceEventsCount == int64(stats.EventsCommitted)
	}

	return &RateBenchResult{
		Strategy:                   cfg.Strategy,
		ReceiverMode:               rxSnap.Mode,
		CentralDurabilityVerified:  rxSnap.CentralDurabilityVerified,
		OS:                         runtime.GOOS,
		Arch:                       runtime.GOARCH,
		GoVersion:                  runtime.Version(),
		TargetEPS:                  cfg.TargetEPS,
		DurationSec:                wallDur,
		AchievedEPS:                float64(stats.EventsCommitted) / wallDur,
		GeneratedEvents:            generated,
		EventsCommitted:            stats.EventsCommitted,
		FindingsCommitted:          stats.FindingsCommitted,
		ScanStatusesCommitted:      stats.ScanStatusesCommitted,
		EventsRemoved:              stats.EventsRemoved,
		ScanStatusesAcked:          stats.ScanStatusesAcked,
		ScanStatusesRetryWaitCount: retryWaitCount,
		CommitCount:                stats.CommitCount,
		TxPerEvent:                 stats.TxPerEvent,
		QuotaChecksExecuted:        stats.QuotaChecksExecuted,
		GroupCoalescedBatches:      stats.GroupCoalescedBatches,
		AvgCPUPercent:              avgCPU,
		PeakCPUPercent:             peakCPU,
		AvgWriteIOBytesPerSec:      avgWIO,
		PeakWriteIOBytesPerSec:     peakWIO,
		TotalProcessWriteBytes:     totalWriteBytes,
		PeakWALBytes:               peakWAL,
		FinalWALBytes:              stats.WALBytes,
		PeakDBBytes:                peakDB,
		FinalDBBytes:               stats.DBBytes,
		PeakPersistenceBytes:       peakTotal,
		FinalPersistenceBytes:      stats.TotalPersistenceBytes,
		MaxEventQueueDepth:         maxEqDepth,
		MaxWriterQueueDepth:        stats.MaxWriterQueueDepth,
		AvgEventQueueWaitMs:        avgEQMs,
		MaxEventQueueWaitMs:        maxEQMs,
		AvgWriterQueueWaitMs:       stats.AvgQueueWaitMs,
		MaxWriterQueueWaitMs:       stats.MaxQueueWaitMs,
		CommitLatencyP50Ms:         stats.CommitLatencyP50Ms,
		CommitLatencyP95Ms:         stats.CommitLatencyP95Ms,
		CommitLatencyP99Ms:         stats.CommitLatencyP99Ms,
		AvgRSSBytes:                avgRSS,
		PeakRSSBytes:               peakRSS,
		RecoveryTimeMs:             recMs,
		MockUniqueIngested:         uniqueIngested,
		Receiver:                   rxSnap,
		Conserved:                  conserved,
		FinalCounters:              counters,
	}, nil
}

func buildSourceOnlyEvent(tenantID, siteID, deviceID, window string, seq uint64, positive bool) *events.CanonicalEvent {
	var cat, sev, src string
	switch seq % 3 {
	case 0:
		cat, sev, src = "process/start", "INFO", "proto_process"
	case 1:
		cat, sev, src = "network/connection", "INFO", "proto_network"
	default:
		cat, sev, src = "file/modify", "INFO", "proto_filesystem"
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
		Severity:      sev,
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"event_source_type": "synthetic_pipeline_traffic",
			"window":            window,
			"synthetic_seq":     seq,
			"executable_path":   execPath,
		},
	}
}

func evaluateBatchItems(evList []*events.CanonicalEvent, deviceID, streamGenID string, rules []detection.Rule) []BatchItem {
	out := make([]BatchItem, 0, len(evList))
	for _, ev := range evList {
		if ev == nil {
			continue
		}
		t0 := time.Now()
		var findings []*events.CanonicalEvent
		evaluated := 0
		scannable := events.IsLocallyScannableCategory(ev.Category)
		if scannable {
			for _, r := range rules {
				matched, err := r.Evaluate(ev)
				evaluated++
				if err == nil && matched {
					fEv := &events.CanonicalEvent{
						EventID:       uuid.New().String(),
						TenantID:      ev.TenantID,
						SiteID:        ev.SiteID,
						AssetID:       deviceID,
						OccurredAt:    time.Now().UTC(),
						Source:        "detection/engine",
						Category:      "detection/finding",
						Severity:      r.Severity(),
						SchemaVersion: events.CurrentSchemaVersion,
						Metadata: map[string]interface{}{
							"rule_id":            r.ID(),
							"rule_version":       r.Version(),
							"source_event_id":    ev.EventID,
							"evidence_event_ids": []string{ev.EventID},
							"reason":             r.Reason(),
						},
					}
					findings = append(findings, fEv)
				}
			}
		}
		var rec *interfaces.ScanStatusRecord
		if scannable {
			st := "COMPLETE_NO_FINDINGS"
			if len(findings) > 0 {
				st = "COMPLETE_WITH_FINDINGS"
			}
			rec = &interfaces.ScanStatusRecord{
				StatusID:       deterministicStatusID(ev.TenantID, ev.EventID),
				Status:         st,
				SourceEventID:  ev.EventID,
				TenantID:       ev.TenantID,
				TotalRules:     len(rules),
				RulesEvaluated: evaluated,
				FindingsCount:  len(findings),
				DurationMS:     time.Since(t0).Milliseconds(),
			}
		}
		out = append(out, BatchItem{
			Event:      ev,
			Findings:   findings,
			ScanStatus: rec,
		})
	}
	return out
}

func consumeEventsLoop(
	ctx context.Context,
	store *ProtoStore,
	q *eventqueue.EventQueue,
	cfg Config,
	rules []detection.Rule,
	eqMu *sync.Mutex,
	eqMap map[string]time.Time,
	sumNs, maxNs, cnt *int64,
	wakeFwd func(),
) {
	maxBatch := cfg.MaxBatchSize
	if cfg.Strategy == StrategyBaseline || maxBatch <= 0 {
		maxBatch = 1
	}
	if cfg.Strategy == StrategyC && maxBatch > 32 {
		maxBatch = 32
	}
	maxWait := cfg.MaxBatchWait
	outCh := q.Out()

	drainAndPersist := func(first *events.CanonicalEvent) {
		evs := []*events.CanonicalEvent{first}
		if maxBatch > 1 {
			deadline := time.NewTimer(maxWait)
		collect:
			for len(evs) < maxBatch {
				select {
				case nextEv, ok := <-outCh:
					if !ok {
						break collect
					}
					if nextEv != nil {
						evs = append(evs, nextEv)
					}
				case <-deadline.C:
					break collect
				case <-ctx.Done():
					break collect
				}
			}
			if !deadline.Stop() {
				select {
				case <-deadline.C:
				default:
				}
			}
		}

		now := time.Now()
		eqMu.Lock()
		for _, e := range evs {
			if e == nil {
				continue
			}
			if t0, ok := eqMap[e.EventID]; ok {
				delete(eqMap, e.EventID)
				w := now.Sub(t0).Nanoseconds()
				atomic.AddInt64(sumNs, w)
				atomic.AddInt64(cnt, 1)
				for {
					prev := atomic.LoadInt64(maxNs)
					if w <= prev || atomic.CompareAndSwapInt64(maxNs, prev, w) {
						break
					}
				}
			}
		}
		eqMu.Unlock()

		items := evaluateBatchItems(evs, store.DeviceID(), store.StreamGenerationID(), rules)
		if err := store.IngestBatch(context.Background(), items); err != nil {
			log.Printf("[batchproto] ingestBatch(%s) error: %v", cfg.Strategy, err)
		} else if wakeFwd != nil {
			wakeFwd()
		}
	}

	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case ev, ok := <-outCh:
					if !ok {
						return
					}
					if ev != nil {
						drainAndPersist(ev)
					}
				default:
					return
				}
			}
		case ev, ok := <-outCh:
			if !ok {
				return
			}
			if ev != nil {
				drainAndPersist(ev)
			}
		}
	}
}

func forwardLoop(
	ctx context.Context,
	store *ProtoStore,
	client *http.Client,
	apiURL, tenantID string,
	forwardScanStatuses bool,
	cfg Config,
	wake <-chan struct{},
) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		drainForwarderSweep(ctx, store, client, apiURL, tenantID, forwardScanStatuses, cfg)
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-ticker.C:
		}
	}
}

func drainForwarderSweep(
	ctx context.Context,
	store *ProtoStore,
	client *http.Client,
	apiURL, tenantID string,
	forwardScanStatuses bool,
	cfg Config,
) {
	limit := cfg.AckBatchSize
	if limit <= 0 {
		limit = 50
	}
	for {
		if ctx.Err() != nil {
			return
		}
		pending, err := store.GetPendingEvents(context.Background(), limit)
		if err != nil || len(pending) == 0 {
			break
		}
		acked := make([]string, 0, len(pending))
		for _, ev := range pending {
			b, mErr := json.Marshal(ev)
			if mErr != nil {
				continue
			}
			req, rErr := http.NewRequestWithContext(context.Background(), http.MethodPost, apiURL+"/v1/ingest", bytes.NewReader(b))
			if rErr != nil {
				continue
			}
			req.Header.Set("Content-Type", "application/json")
			resp, dErr := client.Do(req)
			if dErr != nil {
				_ = store.MarkFailed(context.Background(), ev.EventID, 0, dErr)
				break
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
				if cfg.Strategy == StrategyBaseline {
					_ = store.RemoveEventsBatch(context.Background(), []string{ev.EventID})
				} else {
					acked = append(acked, ev.EventID)
				}
			} else {
				_ = store.MarkFailed(context.Background(), ev.EventID, 0, fmt.Errorf("HTTP %d", resp.StatusCode))
			}
		}
		if cfg.Strategy != StrategyBaseline && len(acked) > 0 {
			_ = store.RemoveEventsBatch(context.Background(), acked)
		}
		if len(pending) < limit {
			break
		}
	}

	if !forwardScanStatuses {
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		statuses, err := store.Underlying().GetPendingScanStatuses(context.Background(), 50)
		if err != nil || len(statuses) == 0 {
			break
		}
		items := make([]events.DurableScanStatus, 0, len(statuses))
		targets := make([]interfaces.ScanStatusAckTarget, 0, len(statuses))
		shaByID := make(map[string]string, len(statuses))
		queries := make([]events.ScanStatusReceiptQuery, 0, len(statuses))
		devID := store.DeviceID()
		for _, st := range statuses {
			if st == nil {
				continue
			}
			st.Normalize()
			sha, shaErr := st.PayloadSHA256()
			if shaErr != nil {
				continue
			}
			sid := strings.ToLower(strings.TrimSpace(st.StatusID))
			shaByID[sid] = sha
			items = append(items, *st)
			targets = append(targets, interfaces.ScanStatusAckTarget{StatusID: sid, PayloadSHA256: sha})
			queries = append(queries, events.ScanStatusReceiptQuery{StatusID: sid, PayloadSHA256: sha})
		}
		if len(items) == 0 {
			break
		}
		payload, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: devID, Statuses: items})
		req, rErr := http.NewRequestWithContext(context.Background(), http.MethodPost, apiURL+"/v1/scan-statuses", bytes.NewReader(payload))
		if rErr != nil {
			_ = store.MarkScanStatusTransportFailed(context.Background(), tenantID, targets, 0, rErr)
			break
		}
		req.Header.Set("Content-Type", "application/json")
		resp, dErr := client.Do(req)
		if dErr != nil {
			_ = store.MarkScanStatusTransportFailed(context.Background(), tenantID, targets, 0, dErr)
			break
		}
		rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()

		var parsed events.ScanStatusBatchResponse
		var applyResp *events.ScanStatusBatchResponse
		switch resp.StatusCode {
		case http.StatusAccepted:
			// HTTP 202 alone is NEVER an authoritative DB ACK: reconcile explicit /v1/scan-statuses/receipts.
			rPayload, _ := json.Marshal(events.ScanStatusReceiptRequest{DeviceID: devID, Statuses: queries})
			rReq, rrErr := http.NewRequestWithContext(context.Background(), http.MethodPost, apiURL+"/v1/scan-statuses/receipts", bytes.NewReader(rPayload))
			if rrErr == nil {
				rReq.Header.Set("Content-Type", "application/json")
				rResp, rdErr := client.Do(rReq)
				if rdErr == nil {
					rRaw, _ := io.ReadAll(io.LimitReader(rResp.Body, 1<<20))
					_ = rResp.Body.Close()
					if rResp.StatusCode == http.StatusOK && json.Unmarshal(rRaw, &parsed) == nil {
						applyResp = &parsed
					}
				}
			}
		case http.StatusOK:
			if json.Unmarshal(rawBody, &parsed) == nil {
				applyResp = &parsed
			}
		}

		if applyResp != nil && applyResp.DBCommitted && applyResp.TenantID == tenantID && applyResp.DeviceID == devID {
			seen := make(map[string]bool)
			ackTargets := make([]interfaces.ScanStatusAckTarget, 0, len(applyResp.CommittedStatusIDs))
			for _, rawID := range applyResp.CommittedStatusIDs {
				sid := strings.ToLower(strings.TrimSpace(rawID))
				if sha, ok := shaByID[sid]; ok && !seen[sid] {
					seen[sid] = true
					ackTargets = append(ackTargets, interfaces.ScanStatusAckTarget{StatusID: sid, PayloadSHA256: sha})
				}
			}
			if len(ackTargets) > 0 {
				_ = store.AckScanStatusBatch(context.Background(), tenantID, devID, ackTargets)
			}
			var rem []interfaces.ScanStatusAckTarget
			for _, t := range targets {
				if !seen[t.StatusID] {
					rem = append(rem, t)
				}
			}
			if len(rem) > 0 {
				_ = store.MarkScanStatusTransportFailed(context.Background(), tenantID, rem, 0, fmt.Errorf("awaiting explicit central DB commit confirmation"))
			}
		} else {
			_ = store.MarkScanStatusTransportFailed(context.Background(), tenantID, targets, 0, fmt.Errorf("HTTP %d without verified DBCommitted receipt", resp.StatusCode))
		}

		if len(statuses) < 50 {
			break
		}
	}
}

// ScenarioProtoConfig parameterizes a full-duration Scenario 3 or Scenario 4 prototype run.
type ScenarioProtoConfig struct {
	Scenario     qualification.ScenarioID
	Strategy     StrategyKind
	ReceiverMode ReceiverMode
	EvidenceDir  string
	RepoRoot     string
	WorkDir      string
	OptIn        bool
}

// ScenarioProtoResult mirrors qualification.RunResult for apples-to-apples constrained container comparisons.
type ScenarioProtoResult struct {
	RunID                       string                             `json:"run_id"`
	ScenarioID                  qualification.ScenarioID           `json:"scenario_id"`
	Strategy                    StrategyKind                       `json:"strategy"`
	ReceiverMode                ReceiverMode                       `json:"receiver_mode"`
	CentralDurabilityVerified   bool                               `json:"central_durability_verified"`
	GovernorMode                string                             `json:"governor_mode"`
	ActualDurationSec           float64                            `json:"actual_duration_sec"`
	EffectiveCgroupCores        float64                            `json:"effective_cgroup_cores"`
	PeakCgroupCPUPercent        float64                            `json:"peak_cgroup_cpu_percent"`
	AvgCgroupCPUPercent         float64                            `json:"avg_cgroup_cpu_percent"`
	PeakProcessRSSBytes         uint64                             `json:"peak_process_rss_bytes"`
	MinProcessRSSBytes          uint64                             `json:"min_process_rss_bytes"`
	PeakWriteIOBytesPerSec      float64                            `json:"peak_write_io_bytes_per_sec"`
	AvgWriteIOBytesPerSec       float64                            `json:"avg_write_io_bytes_per_sec"`
	TotalProcessWriteBytes      uint64                             `json:"total_process_write_bytes"`
	PeakPersistenceBytes        int64                              `json:"peak_persistence_bytes"`
	FinalPersistenceBytes       int64                              `json:"final_persistence_bytes"`
	PeakQueueSaturationPercent  float64                            `json:"peak_queue_saturation_percent"`
	TotalPressureEpisodes       uint64                             `json:"total_pressure_episodes"`
	TotalBlockedEnqueueAttempts uint64                             `json:"total_blocked_enqueue_attempts"`
	GovernorTransitionsObserved int                                `json:"governor_transitions_observed"`
	StorageBudgetBytesSetting   uint64                             `json:"storage_budget_bytes_setting"`
	GeneratedEvents             uint64                             `json:"generated_events"`
	MockServerUniqueAccepted    uint64                             `json:"mock_server_unique_accepted"`
	ScanStatusesRetryWaitCount  int64                              `json:"scan_statuses_retry_wait_count"`
	Receiver                    ReceiverAccounting                 `json:"receiver_accounting"`
	Stats                       StatsSnapshot                      `json:"stats"`
	SQLiteCounters              *qualification.SQLiteStateCounters `json:"sqlite_counters,omitempty"`
	ConservationValid           bool                               `json:"conservation_valid"`
	Outcome                     string                             `json:"outcome"`
}

// RunScenarioComparison executes the full-duration Scenario 3 or Scenario 4 schedule under live
// Design 3 governor supervision & live adaptable collectors using the specified isolated batching strategy.
func RunScenarioComparison(ctx context.Context, cfg ScenarioProtoConfig) (*ScenarioProtoResult, error) {
	if !cfg.OptIn {
		return nil, errors.New("explicit opt-in required")
	}
	spec, err := qualification.LookupScenario(cfg.Scenario)
	if err != nil {
		return nil, err
	}
	if cfg.EvidenceDir == "" {
		return nil, errors.New("external evidence directory required")
	}
	if err := os.MkdirAll(cfg.EvidenceDir, 0750); err != nil {
		return nil, err
	}

	startTime := time.Now().UTC()
	runID := fmt.Sprintf("%s_%s_%s_%d", spec.ID, cfg.Strategy, startTime.Format("20060102T150405Z"), os.Getpid())
	runDir := filepath.Join(cfg.EvidenceDir, runID)
	if err := os.MkdirAll(runDir, 0750); err != nil {
		return nil, err
	}

	workDir := cfg.WorkDir
	cleanupWork := false
	if workDir == "" {
		workDir, err = os.MkdirTemp("", "otsoc_proto_scen_*")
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
	pCfg := DefaultConfig(cfg.Strategy)
	store, err := Open(ctx, dbPath, idPath, pCfg)
	if err != nil {
		return nil, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = store.Close()
		}
	}()

	tenantID := "tenant-qualify-phase4"
	siteID := "site-qualify-phase4"
	deviceID := store.DeviceID()
	rules := []detection.Rule{&detection.RealIOCExecRule{}}

	rxMode := cfg.ReceiverMode
	if rxMode == "" {
		rxMode = ModeAAck
	}
	rx := NewQualificationReceiver(ReceiverConfig{
		Mode:     rxMode,
		TenantID: tenantID,
		DeviceID: deviceID,
	})
	defer rx.Close()
	mockSrvURL := rx.URL()

	eventQ := eventqueue.New(200)
	defer eventQ.Close()

	// Wire live Design 3 production_supervisor & adaptable collectors identically to harness.go.
	healthCh := make(chan *health.Signal, 128)
	healthMgr := health.NewManager(deviceID, tenantID, siteID, healthCh)
	govMetrics := governor.NewGovernorMetrics(time.Now)
	govCfg := governor.Config{
		CPUSaverThreshold: 80, CPUEmergencyThreshold: 90, CPURecoveryMargin: 5,
		MemorySaverBytes: 200 * 1024 * 1024, MemoryEmergencyBytes: 300 * 1024 * 1024, MemoryRecoveryMarginBytes: 10 * 1024 * 1024,
		StorageSaverRatio: 0.7, StorageEmergencyRatio: 0.9, StorageRecoveryMarginRatio: 0.05,
		QueueSaverRatio: 0.7, QueueEmergencyRatio: 0.9, QueueRecoveryMarginRatio: 0.05,
		RecoveryDuration: 30 * time.Second,
	}
	adaptMgr := governor.NewAdaptationManager()
	var transitions atomic.Int64
	gov, err := governor.NewGovernor(govCfg, time.Now, func(tr governor.Transition) {
		transitions.Add(1)
		govMetrics.RecordTransition(tr)
		adaptMgr.OnTransition(tr)
	})
	if err != nil {
		return nil, err
	}
	probeDir := filepath.Join(workDir, "fs_probe")
	_ = os.MkdirAll(probeDir, 0750)
	fsCol := filesystem.NewCollector(&config.Config{
		TenantID:     tenantID,
		SiteID:       siteID,
		MonitorPaths: []string{probeDir},
	})
	invCol := inventory.NewCollector(&config.Config{
		TenantID:          tenantID,
		SiteID:            siteID,
		InventoryInterval: "5s",
	})
	adaptMgr.Register(fsCol)
	adaptMgr.Register(invCol)

	provider, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		return nil, err
	}
	coord, err := governor.NewCoordinator(provider, gov, govMetrics, governor.CoordinatorConfig{
		StorageBudgetBytes: 0,
	}, time.Now)
	if err != nil {
		return nil, err
	}
	coord.SetHealthNotifier(healthMgr)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go func() { _ = healthMgr.Start(runCtx) }()
	go func() {
		for {
			select {
			case <-runCtx.Done():
				return
			case <-healthCh:
			}
		}
	}()

	collectorOut := make(chan *events.CanonicalEvent, 256)
	go func() {
		for {
			select {
			case <-runCtx.Done():
				return
			case <-collectorOut:
			}
		}
	}()
	_ = fsCol.Start(runCtx, collectorOut)
	_ = invCol.Start(runCtx, collectorOut)

	_, _ = coord.Step(runCtx, governor.RuntimeSignals{
		QueueDepth:        eventQ.Depth(),
		QueueCapacity:     eventQ.Capacity(),
		QueueOldestAgeSec: eventQ.OldestEventAge(),
		NetworkState:      governor.NetworkOnline,
	})

	sup, err := governor.NewSupervisor(coord, governor.SupervisorConfig{
		RuntimeSignalsFunc: func() governor.RuntimeSignals {
			return governor.RuntimeSignals{
				QueueDepth:        eventQ.Depth(),
				QueueCapacity:     eventQ.Capacity(),
				QueueOldestAgeSec: eventQ.OldestEventAge(),
				NetworkState:      governor.NetworkOnline,
			}
		},
	})
	if err != nil {
		return nil, err
	}
	if err := sup.Start(runCtx); err != nil {
		return nil, err
	}
	eventQ.SetPressureHook(func(urgent bool) {
		sup.TryTrigger("queue_pressure", urgent)
	})

	eqMu := sync.Mutex{}
	eqMap := make(map[string]time.Time, 1024)
	var eqSumNs, eqMaxNs, eqCnt int64
	fwdWake := make(chan struct{}, 1)
	client := &http.Client{Timeout: 5 * time.Second}

	ingestCtx, cancelIngest := context.WithCancel(context.Background())
	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		consumeEventsLoop(ingestCtx, store, eventQ, pCfg, rules, &eqMu, eqMap, &eqSumNs, &eqMaxNs, &eqCnt, func() {
			select {
			case fwdWake <- struct{}{}:
			default:
			}
		})
	}()

	fwdCtx, cancelFwd := context.WithCancel(context.Background())
	var fwdWg sync.WaitGroup
	fwdWg.Add(1)
	go func() {
		defer fwdWg.Done()
		forwardLoop(fwdCtx, store, client, mockSrvURL, tenantID, true, pCfg, fwdWake)
	}()

	// 1s observation sampler matching qualification/harness.go
	type secSample struct {
		OffsetSec     int     `json:"offset_sec"`
		CPUPercent    float64 `json:"cpu_percent"`
		RSSBytes      uint64  `json:"rss_bytes"`
		WriteIOBps    float64 `json:"write_io_bytes_per_sec"`
		QueueDepth    int     `json:"queue_depth"`
		DBWalShmBytes int64   `json:"persistence_bytes"`
	}
	var samples []secSample
	var sampMu sync.Mutex
	var peakCPU, peakWIO, peakQSat float64
	var peakRSS, minRSS uint64
	var peakPersist int64

	startSnap := qualification.CaptureCgroupSnapshot()
	prevSnap := startSnap
	prevTime := time.Now()
	if startSnap.ProcRSSBytes != nil {
		minRSS = *startSnap.ProcRSSBytes
		peakRSS = *startSnap.ProcRSSBytes
	}

	sampCtx, cancelSamp := context.WithCancel(runCtx)
	var sampWg sync.WaitGroup
	sampWg.Add(1)
	go func() {
		defer sampWg.Done()
		tick := time.NewTicker(1 * time.Second)
		defer tick.Stop()
		offset := 0
		for {
			select {
			case <-sampCtx.Done():
				return
			case now := <-tick.C:
				offset++
				snap := qualification.CaptureCgroupSnapshot()
				dt := now.Sub(prevTime).Seconds()
				dB, wB, sB := statSQLiteTriad(dbPath)
				persist := dB + wB + sB
				qDepth := int(eventQ.Depth().Value)
				qCap := float64(eventQ.Capacity().Value)
				var qSat float64
				if qCap > 0 {
					qSat = float64(qDepth) * 100.0 / qCap
				}

				var cpuPct, wio float64
				var rss uint64
				if snap.ProcRSSBytes != nil {
					rss = *snap.ProcRSSBytes
				}
				if dt > 0 && prevSnap.ProcStatTicks != nil && snap.ProcStatTicks != nil && snap.EffectiveCgroupCores != nil && *snap.EffectiveCgroupCores > 0 {
					if c, ok := qualification.ComputeCgroupCPUPercent(*prevSnap.ProcStatTicks, *snap.ProcStatTicks, dt, *snap.EffectiveCgroupCores); ok {
						cpuPct = c
					}
				}
				if dt > 0 && prevSnap.ProcIOWriteBytes != nil && snap.ProcIOWriteBytes != nil {
					if w, ok := qualification.ComputeWriteIOBytesPerSec(*prevSnap.ProcIOWriteBytes, *snap.ProcIOWriteBytes, dt); ok {
						wio = w
					}
				}

				sampMu.Lock()
				if cpuPct > peakCPU {
					peakCPU = cpuPct
				}
				if wio > peakWIO {
					peakWIO = wio
				}
				if qSat > peakQSat {
					peakQSat = qSat
				}
				if rss > peakRSS {
					peakRSS = rss
				}
				if rss > 0 && (minRSS == 0 || rss < minRSS) {
					minRSS = rss
				}
				if persist > peakPersist {
					peakPersist = persist
				}
				samples = append(samples, secSample{
					OffsetSec:     offset,
					CPUPercent:    cpuPct,
					RSSBytes:      rss,
					WriteIOBps:    wio,
					QueueDepth:    qDepth,
					DBWalShmBytes: persist,
				})
				sampMu.Unlock()
				prevSnap = snap
				prevTime = now
			}
		}
	}()

	// Generate scenario schedule identically to qualification/harness.go.
	var genSent uint64
	var eventSeq uint64
	for _, w := range spec.Windows {
		if runCtx.Err() != nil {
			break
		}
		if w.TargetEPS <= 0 {
			waitUntil := startTime.Add(w.End)
			if d := time.Until(waitUntil); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-runCtx.Done():
					t.Stop()
					goto doneGen
				case <-t.C:
				}
			}
			continue
		}
		winDur := w.End - w.Start
		totalForWin := int(float64(w.TargetEPS) * winDur.Seconds())
		interval := winDur / time.Duration(totalForWin)
		winStart := startTime.Add(w.Start)
		if d := time.Until(winStart); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-runCtx.Done():
				t.Stop()
				goto doneGen
			case <-t.C:
			}
		}
		for i := 0; i < totalForWin; i++ {
			if runCtx.Err() != nil {
				goto doneGen
			}
			due := winStart.Add(time.Duration(i) * interval)
			if d := time.Until(due); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-runCtx.Done():
					t.Stop()
					goto doneGen
				case <-t.C:
				}
			}
			eventSeq++
			ev := buildSourceOnlyEvent(tenantID, siteID, deviceID, w.Name, eventSeq, false)
			eqMu.Lock()
			eqMap[ev.EventID] = time.Now()
			eqMu.Unlock()
			if err := eventQ.Enqueue(runCtx, ev); err == nil {
				genSent++
			}
		}
	}
doneGen:
	// Wait out remaining scenario schedule window if generator finished slightly early.
	if rem := time.Until(startTime.Add(spec.RequiredDuration)); rem > 0 {
		t := time.NewTimer(rem)
		select {
		case <-ctx.Done():
			t.Stop()
		case <-t.C:
		}
	}

	cancelSamp()
	sampWg.Wait()

	eventQ.SetPressureHook(nil)
	_ = fsCol.Stop()
	_ = invCol.Stop()
	_ = sup.Stop()
	cancelRun()

	// Drain remaining queue first so every generated event commits cleanly before forwarder sweep.
	eventQ.Close()
	eventQ.WaitDrain()
	ingestWg.Wait()
	cancelIngest()

	// Stop background forwarder loop before final synchronous drain sweep.
	cancelFwd()
	fwdWg.Wait()

	drainDeadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(drainDeadline) {
		drainForwarderSweep(context.Background(), store, client, mockSrvURL, tenantID, true, pCfg)
		pending, _ := store.GetPendingEvents(context.Background(), 1)
		if len(pending) == 0 {
			if rxMode == ModeB404 {
				break
			}
			pendingSt, _ := store.Underlying().GetPendingScanStatuses(context.Background(), 1)
			if len(pendingSt) == 0 {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = store.Flush(context.Background())

	endSnap := qualification.CaptureCgroupSnapshot()
	actualDur := time.Since(startTime).Seconds()

	counters, _ := qualification.InspectSQLiteCounters(context.Background(), store.RawDB())
	var retryWaitCount int64
	_ = store.RawDB().QueryRow(`SELECT COUNT(*) FROM detection_scan_status WHERE transport_state = 'RETRY_WAIT'`).Scan(&retryWaitCount)
	stats := store.Snapshot()
	if err := store.Close(); err != nil {
		return nil, err
	}
	closed = true

	var avgCPU, avgWIO float64
	var totalWrite uint64
	var cores float64
	if endSnap.EffectiveCgroupCores != nil {
		cores = *endSnap.EffectiveCgroupCores
	}
	if actualDur > 0 && startSnap.ProcStatTicks != nil && endSnap.ProcStatTicks != nil && cores > 0 {
		if c, ok := qualification.ComputeCgroupCPUPercent(*startSnap.ProcStatTicks, *endSnap.ProcStatTicks, actualDur, cores); ok {
			avgCPU = c
		}
	}
	if startSnap.ProcIOWriteBytes != nil && endSnap.ProcIOWriteBytes != nil && *endSnap.ProcIOWriteBytes >= *startSnap.ProcIOWriteBytes {
		totalWrite = *endSnap.ProcIOWriteBytes - *startSnap.ProcIOWriteBytes
		if actualDur > 0 {
			avgWIO = float64(totalWrite) / actualDur
		}
	}

	rxSnap := rx.Snapshot()
	uniqueAccepted := rxSnap.RemoteIngestUniqueReceived

	conserved := genSent == spec.ExpectedGeneratedEvents &&
		stats.EventsCommitted == genSent &&
		stats.ScanStatusesCommitted == genSent &&
		stats.EventsRemoved == genSent &&
		uniqueAccepted == genSent &&
		counters != nil && counters.PendingSourceEventsCount == 0

	outcome := "PASS"
	if !conserved {
		outcome = "FAIL"
	} else if peakCPU > spec.ProposedPeakCPUPercent {
		outcome = "FAIL_THRESHOLD_EXCEEDED"
	}

	res := &ScenarioProtoResult{
		RunID:                       runID,
		ScenarioID:                  spec.ID,
		Strategy:                    cfg.Strategy,
		ReceiverMode:                rxSnap.Mode,
		CentralDurabilityVerified:   rxSnap.CentralDurabilityVerified,
		GovernorMode:                qualification.GovernorModeProduction,
		ActualDurationSec:           actualDur,
		EffectiveCgroupCores:        cores,
		PeakCgroupCPUPercent:        peakCPU,
		AvgCgroupCPUPercent:         avgCPU,
		PeakProcessRSSBytes:         peakRSS,
		MinProcessRSSBytes:          minRSS,
		PeakWriteIOBytesPerSec:      peakWIO,
		AvgWriteIOBytesPerSec:       avgWIO,
		TotalProcessWriteBytes:      totalWrite,
		PeakPersistenceBytes:        peakPersist,
		FinalPersistenceBytes:       stats.TotalPersistenceBytes,
		PeakQueueSaturationPercent:  peakQSat,
		TotalPressureEpisodes:       eventQ.PressureEpisodesTotal(),
		TotalBlockedEnqueueAttempts: eventQ.BlockedEnqueueAttemptsTotal(),
		GovernorTransitionsObserved: int(transitions.Load()),
		StorageBudgetBytesSetting:   0,
		GeneratedEvents:             genSent,
		MockServerUniqueAccepted:    uniqueAccepted,
		ScanStatusesRetryWaitCount:  retryWaitCount,
		Receiver:                    rxSnap,
		Stats:                       stats,
		SQLiteCounters:              counters,
		ConservationValid:           conserved,
		Outcome:                     outcome,
	}

	b, _ := json.MarshalIndent(res, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "prototype_report.json"), append(b, '\n'), 0640)
	if f, fErr := os.OpenFile(filepath.Join(runDir, "samples.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0640); fErr == nil {
		w := bufio.NewWriter(f)
		for _, s := range samples {
			sb, _ := json.Marshal(s)
			_, _ = w.Write(append(sb, '\n'))
		}
		_ = w.Flush()
		_ = f.Close()
	}
	writeProtoSHA256Sums(runDir)

	return res, nil
}

func writeProtoSHA256Sums(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && e.Name() != "SHA256SUMS.txt" {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	var lines []string
	for _, n := range names {
		if raw, rErr := os.ReadFile(filepath.Join(dir, n)); rErr == nil {
			sum := sha256.Sum256(raw)
			lines = append(lines, fmt.Sprintf("%s  %s", hex.EncodeToString(sum[:]), n))
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "SHA256SUMS.txt"), []byte(fmt.Sprintf("%s\n", joinLines(lines))), 0640)
}

func joinLines(lines []string) string {
	out := ""
	for i, l := range lines {
		if i > 0 {
			out += "\n"
		}
		out += l
	}
	return out
}
