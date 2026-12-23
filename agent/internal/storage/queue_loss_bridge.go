package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
)

const (
	// maxExternalLossBuckets bounds in-memory pending delta accumulation keys strictly in O(1) space.
	maxExternalLossBuckets = 64
)

var (
	errSidecarCorrupt           = errors.New("CORRUPT_SIDECAR: queue loss sidecar failed validation or checksum")
	errSidecarSequenceConflict  = errors.New("SIDECAR_SEQUENCE_CONFLICT: stale or conflicting batch_seq for sidecar generation")
	errSidecarRetiredGeneration = errors.New("SIDECAR_RETIRED_GENERATION: retired previous sidecar generation rejected")
)

type externalLossKey struct {
	DeviceID   string
	TenantID   string
	Source     string
	Severity   string
	LossKind   string
	LossReason string
}

type externalOverflowKey struct {
	LossKind string
	Severity string
}

type externalLossBucket struct {
	interfaces.ExternalLossRecord
}

type unrecordedQueueLossSidecar struct {
	SidecarGenerationID string                          `json:"sidecar_generation_id"`
	BatchSeq            int64                           `json:"batch_seq"`
	BatchID             string                          `json:"batch_id"`
	PayloadSHA256       string                          `json:"payload_sha256"`
	UpdatedAt           string                          `json:"updated_at"`
	Buckets             []interfaces.ExternalLossRecord `json:"buckets"`
}

type sidecarHashEnvelope struct {
	SidecarGenerationID string                          `json:"sidecar_generation_id"`
	BatchSeq            int64                           `json:"batch_seq"`
	BatchID             string                          `json:"batch_id"`
	UpdatedAt           string                          `json:"updated_at"`
	Buckets             []interfaces.ExternalLossRecord `json:"buckets"`
}

type sidecarRawCheck struct {
	SidecarGenerationID string                           `json:"sidecar_generation_id"`
	BatchSeq            int64                            `json:"batch_seq"`
	BatchID             string                           `json:"batch_id"`
	PayloadSHA256       string                           `json:"payload_sha256"`
	UpdatedAt           string                           `json:"updated_at"`
	Buckets             *[]interfaces.ExternalLossRecord `json:"buckets"`
}

type sidecarBatchRecorder interface {
	RecordSidecarLossBatch(ctx context.Context, batch unrecordedQueueLossSidecar) (alreadyApplied bool, err error)
}

type sidecarCursorProvider interface {
	LatestSidecarCursor(ctx context.Context) (generationID string, lastSeq int64, err error)
}

type sidecarCorruptRecorder interface {
	RecordSidecarCorruption(ctx context.Context, detail string) error
}

// ExternalLossBridge receives non-blocking overflow notifications from queues/collectors without holding
// queue locks, coalesces counts inside a strictly bounded 64-bucket accumulator plus at most 49 canonical
// (LossKind, Severity) overflow cells, flushes asynchronously or on shutdown to SQLite using an immutable
// single-in-flight sidecar batch protocol, and recovers safely across DB outages and crashes.
type ExternalLossBridge struct {
	recorder    interfaces.ExternalLossRecorder
	sidecarPath string

	mu                   sync.Mutex
	buckets              map[externalLossKey]*externalLossBucket
	overflowBuckets      map[externalOverflowKey]*externalLossBucket
	pendingBatch         *unrecordedQueueLossSidecar
	sidecarGenID         string
	nextBatchSeq         int64
	pendingCorruptInc    int64
	pendingCorruptDetail string
	flushCh              chan struct{}
	stopCh               chan struct{}
	doneCh               chan struct{}
	started              bool
	stopped              bool
	wg                   sync.WaitGroup

	reportedTotal        atomic.Int64
	flushedTotal         atomic.Int64
	flushErrorsTotal     atomic.Uint64
	corruptSidecarsFound atomic.Uint64
}

// NewExternalLossBridge creates a bounded decoupled bridge for queue/collector drop accounting.
func NewExternalLossBridge(recorder interfaces.ExternalLossRecorder, sidecarPath string) *ExternalLossBridge {
	return &ExternalLossBridge{
		recorder:        recorder,
		sidecarPath:     sidecarPath,
		buckets:         make(map[externalLossKey]*externalLossBucket, 8),
		overflowBuckets: make(map[externalOverflowKey]*externalLossBucket, 4),
		sidecarGenID:    newSidecarUUID(),
		nextBatchSeq:    1,
		flushCh:         make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
}

// SidecarGenerationID returns the current sidecar generation identifier for diagnostics and tests.
func (b *ExternalLossBridge) SidecarGenerationID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sidecarGenID
}

// ResetSidecarGeneration rotates the bridge's sidecar generation and restarts batch_seq from 1.
func (b *ExternalLossBridge) ResetSidecarGeneration() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sidecarGenID = newSidecarUUID()
	b.nextBatchSeq = 1
}

// Start begins asynchronous coalesced flushing and reconciles any persisted unrecorded sidecar from a prior crash.
func (b *ExternalLossBridge) Start(ctx context.Context) {
	b.mu.Lock()
	if b.started || b.stopped {
		b.mu.Unlock()
		return
	}
	b.started = true
	b.loadSidecarLocked()
	recorder := b.recorder
	if b.pendingBatch != nil {
		if b.pendingBatch.SidecarGenerationID == b.sidecarGenID && b.pendingBatch.BatchSeq >= b.nextBatchSeq {
			b.nextBatchSeq = b.pendingBatch.BatchSeq + 1
		}
	} else if cp, ok := recorder.(sidecarCursorProvider); ok {
		if genID, lastSeq, err := cp.LatestSidecarCursor(ctx); err == nil && genID != "" && genID == b.sidecarGenID && lastSeq >= b.nextBatchSeq {
			b.nextBatchSeq = lastSeq + 1
		}
	}
	b.mu.Unlock()

	if err := b.Flush(ctx); err != nil {
		log.Printf("WARN: [ExternalLossBridge] Initial sidecar reconciliation deferred: %v", err)
	}

	b.wg.Add(1)
	go b.loop()
}

func (b *ExternalLossBridge) loop() {
	defer b.wg.Done()
	defer close(b.doneCh)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopCh:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.Flush(ctx)
			cancel()
			return
		case <-b.flushCh:
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = b.Flush(ctx)
			cancel()
		case <-ticker.C:
			if b.PendingTotal() > 0 {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = b.Flush(ctx)
				cancel()
			}
		}
	}
}

// ReportExternalDrop safely accumulates a drop notification in O(1) time without blocking or touching SQLite.
// Omitted LossKind defaults to EXTERNAL_QUEUE_DROP for queue/collector caller compatibility; explicit non-empty
// LossKind and Severity values are canonicalized strictly.
func (b *ExternalLossBridge) ReportExternalDrop(rec interfaces.ExternalLossRecord) {
	if rec.Count <= 0 {
		rec.Count = 1
	}
	if rec.Source == "" {
		rec.Source = "eventqueue"
	}
	rec.Severity = canonicalLossSeverity(rec.Severity)
	if strings.TrimSpace(rec.LossKind) == "" {
		rec.LossKind = LossKindExternalQueueDrop
	} else {
		rec.LossKind = canonicalLossKind(rec.LossKind)
	}
	if rec.LossReason == "" {
		rec.LossReason = "queue_overflow"
	}

	b.reportedTotal.Add(rec.Count)

	b.mu.Lock()
	b.accumulateRecordLocked(rec)
	b.mu.Unlock()

	select {
	case b.flushCh <- struct{}{}:
	default:
	}
}

func (b *ExternalLossBridge) accumulateRecordLocked(rec interfaces.ExternalLossRecord) {
	if rec.Count <= 0 {
		return
	}
	if rec.Source == queueBucketOverflowSource {
		b.accumulateOverflowLocked(rec)
		return
	}
	key := externalLossKey{
		DeviceID:   rec.DeviceID,
		TenantID:   rec.TenantID,
		Source:     rec.Source,
		Severity:   canonicalLossSeverity(rec.Severity),
		LossKind:   canonicalLossKind(rec.LossKind),
		LossReason: rec.LossReason,
	}
	if existing, ok := b.buckets[key]; ok {
		existing.Count += rec.Count
		if rec.EventID != "" {
			existing.EventID = rec.EventID
		}
		return
	}
	if len(b.buckets) < maxExternalLossBuckets {
		copyRec := rec
		copyRec.Severity = key.Severity
		copyRec.LossKind = key.LossKind
		b.buckets[key] = &externalLossBucket{ExternalLossRecord: copyRec}
		return
	}
	b.accumulateOverflowLocked(rec)
}

func (b *ExternalLossBridge) accumulateOverflowLocked(rec interfaces.ExternalLossRecord) {
	canonKind := canonicalLossKind(rec.LossKind)
	canonSev := canonicalLossSeverity(rec.Severity)
	ovKey := externalOverflowKey{
		LossKind: canonKind,
		Severity: canonSev,
	}
	if existing, ok := b.overflowBuckets[ovKey]; ok {
		existing.Count += rec.Count
		if rec.EventID != "" {
			existing.EventID = rec.EventID
		}
		if rec.DeviceID != "" && existing.DeviceID != rec.DeviceID {
			if existing.DeviceID == "" {
				existing.DeviceID = rec.DeviceID
			} else {
				existing.DeviceID = LossDeviceBucketGlobal
			}
		}
		return
	}
	b.overflowBuckets[ovKey] = &externalLossBucket{
		ExternalLossRecord: interfaces.ExternalLossRecord{
			DeviceID:   rec.DeviceID,
			TenantID:   "",
			Source:     queueBucketOverflowSource,
			Severity:   canonSev,
			LossKind:   canonKind,
			LossReason: "external_loss_bucket_overflow",
			Count:      rec.Count,
			EventID:    rec.EventID,
		},
	}
}

// Flush commits any immutable in-flight pending batch first, then snapshots newly accumulated buckets into
// a new fsync-backed sidecar batch before clearing in-memory counters, removing the sidecar strictly after SQLite commits.
func (b *ExternalLossBridge) Flush(ctx context.Context) error {
	b.mu.Lock()
	recorder := b.recorder
	corruptCount := b.pendingCorruptInc
	corruptDetail := b.pendingCorruptDetail
	b.mu.Unlock()

	if corruptCount > 0 {
		if cr, ok := recorder.(sidecarCorruptRecorder); ok {
			if err := cr.RecordSidecarCorruption(ctx, corruptDetail); err == nil {
				b.mu.Lock()
				if b.pendingCorruptInc >= corruptCount {
					b.pendingCorruptInc -= corruptCount
				} else {
					b.pendingCorruptInc = 0
				}
				if b.pendingCorruptInc == 0 {
					b.pendingCorruptDetail = ""
				}
				b.mu.Unlock()
			}
		}
	}

	// Step 1: Drain an existing in-flight immutable pendingBatch first (never overwriting its sidecar).
	b.mu.Lock()
	pending := b.pendingBatch
	recorder = b.recorder
	b.mu.Unlock()

	if pending != nil {
		if err := b.commitPendingBatch(ctx, recorder, pending); err != nil {
			return err
		}
	}

	// Step 2: Snapshot newly accumulated live buckets into a new immutable batch.
	b.mu.Lock()
	if b.pendingBatch != nil {
		// Another caller staged a pendingBatch concurrently; flush that before touching live buckets.
		concurrentPending := b.pendingBatch
		recorder = b.recorder
		b.mu.Unlock()
		return b.commitPendingBatch(ctx, recorder, concurrentPending)
	}
	if len(b.buckets) == 0 && len(b.overflowBuckets) == 0 {
		b.mu.Unlock()
		return nil
	}

	batchRecords := b.snapshotLiveBucketsLocked()
	seq := b.nextBatchSeq
	b.nextBatchSeq++
	if b.sidecarGenID == "" {
		b.sidecarGenID = newSidecarUUID()
	}
	nextBatch := &unrecordedQueueLossSidecar{
		SidecarGenerationID: b.sidecarGenID,
		BatchSeq:            seq,
		BatchID:             newSidecarUUID(),
		UpdatedAt:           time.Now().UTC().Format(time.RFC3339Nano),
		Buckets:             batchRecords,
	}
	nextBatch.PayloadSHA256 = computeSidecarHash(*nextBatch)

	// Persist immutable sidecar BEFORE clearing live buckets so crashes cannot drop in-memory losses.
	sidecarErr := b.writeImmutableSidecarLocked(nextBatch)
	b.pendingBatch = nextBatch
	b.buckets = make(map[externalLossKey]*externalLossBucket, 8)
	b.overflowBuckets = make(map[externalOverflowKey]*externalLossBucket, 4)
	recorder = b.recorder
	b.mu.Unlock()

	if sidecarErr != nil {
		log.Printf("WARN: [ExternalLossBridge] Failed to persist sidecar before commit (retaining immutable batch in memory): %v", sidecarErr)
	}

	return b.commitPendingBatch(ctx, recorder, nextBatch)
}

func (b *ExternalLossBridge) commitPendingBatch(ctx context.Context, recorder interfaces.ExternalLossRecorder, pending *unrecordedQueueLossSidecar) error {
	var totalCount int64
	for _, r := range pending.Buckets {
		if r.Count > 0 {
			totalCount += r.Count
		}
	}

	if recorder == nil {
		b.flushErrorsTotal.Add(1)
		err := errors.New("external loss recorder unavailable")
		b.ensurePendingSidecarOnDisk(pending, err)
		return err
	}

	var alreadyApplied bool
	var recErr error
	if sbr, ok := recorder.(sidecarBatchRecorder); ok {
		alreadyApplied, recErr = sbr.RecordSidecarLossBatch(ctx, *pending)
	} else {
		recErr = recorder.RecordExternalLossBatch(ctx, pending.Buckets)
	}

	if recErr != nil {
		b.flushErrorsTotal.Add(1)
		b.ensurePendingSidecarOnDisk(pending, recErr)
		return recErr
	}

	if !alreadyApplied && totalCount > 0 {
		b.flushedTotal.Add(totalCount)
	}

	b.mu.Lock()
	if b.pendingBatch == pending {
		b.removeSidecarLocked()
		b.pendingBatch = nil
	}
	b.mu.Unlock()
	return nil
}

func (b *ExternalLossBridge) ensurePendingSidecarOnDisk(pending *unrecordedQueueLossSidecar, flushErr error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pendingBatch != pending {
		return
	}
	if b.sidecarPath == "" {
		return
	}
	if _, statErr := os.Stat(b.sidecarPath); statErr == nil {
		return
	}
	if err := b.writeImmutableSidecarLocked(pending); err != nil {
		log.Printf("ERROR: [ExternalLossBridge] SQLite flush failed (%v) AND sidecar persistence failed (%v); pending drops=%d",
			flushErr, err, b.pendingLocked())
	} else {
		log.Printf("ERROR: [ExternalLossBridge] SQLite unavailable (%v); preserved %d unrecorded queue drops in sidecar %s (gen=%s seq=%d)",
			flushErr, b.pendingLocked(), b.sidecarPath, pending.SidecarGenerationID, pending.BatchSeq)
	}
}

func (b *ExternalLossBridge) snapshotLiveBucketsLocked() []interfaces.ExternalLossRecord {
	keys := make([]externalLossKey, 0, len(b.buckets))
	for k := range b.buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, c := keys[i], keys[j]
		if a.DeviceID != c.DeviceID {
			return a.DeviceID < c.DeviceID
		}
		if a.TenantID != c.TenantID {
			return a.TenantID < c.TenantID
		}
		if a.Source != c.Source {
			return a.Source < c.Source
		}
		if a.LossKind != c.LossKind {
			return a.LossKind < c.LossKind
		}
		if a.Severity != c.Severity {
			return a.Severity < c.Severity
		}
		return a.LossReason < c.LossReason
	})

	ovKeys := make([]externalOverflowKey, 0, len(b.overflowBuckets))
	for k := range b.overflowBuckets {
		ovKeys = append(ovKeys, k)
	}
	sort.Slice(ovKeys, func(i, j int) bool {
		if ovKeys[i].LossKind != ovKeys[j].LossKind {
			return ovKeys[i].LossKind < ovKeys[j].LossKind
		}
		return ovKeys[i].Severity < ovKeys[j].Severity
	})

	out := make([]interfaces.ExternalLossRecord, 0, len(keys)+len(ovKeys))
	for _, k := range keys {
		out = append(out, b.buckets[k].ExternalLossRecord)
	}
	for _, k := range ovKeys {
		out = append(out, b.overflowBuckets[k].ExternalLossRecord)
	}
	return out
}

func (b *ExternalLossBridge) pendingLocked() int64 {
	var total int64
	if b.pendingBatch != nil {
		for _, r := range b.pendingBatch.Buckets {
			if r.Count > 0 {
				total += r.Count
			}
		}
	}
	for _, entry := range b.buckets {
		total += entry.Count
	}
	for _, entry := range b.overflowBuckets {
		total += entry.Count
	}
	return total
}

func (b *ExternalLossBridge) PendingTotal() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pendingLocked()
}

func (b *ExternalLossBridge) FlushErrorsTotal() uint64 {
	return b.flushErrorsTotal.Load()
}

func (b *ExternalLossBridge) ReportedTotal() int64 {
	return b.reportedTotal.Load()
}

func (b *ExternalLossBridge) FlushedTotal() int64 {
	return b.flushedTotal.Load()
}

func (b *ExternalLossBridge) writeImmutableSidecarLocked(payload *unrecordedQueueLossSidecar) error {
	if b.sidecarPath == "" {
		return nil
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(b.sidecarPath), 0700); err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d", b.sidecarPath, time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, b.sidecarPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (b *ExternalLossBridge) loadSidecarLocked() {
	if b.sidecarPath == "" {
		return
	}
	cleanupStaleTempSidecars(b.sidecarPath)
	data, err := os.ReadFile(b.sidecarPath)
	if err != nil {
		return
	}
	payload, decErr := decodeAndValidateSidecar(data)
	if decErr != nil {
		b.corruptSidecarsFound.Add(1)
		b.pendingCorruptInc++
		b.pendingCorruptDetail = decErr.Error()
		qPath := quarantineCorruptSidecar(b.sidecarPath)
		log.Printf("ERROR: [ExternalLossBridge] Quarantined corrupt sidecar %s -> %s: %v", b.sidecarPath, qPath, decErr)
		return
	}
	b.pendingBatch = &payload
}

func (b *ExternalLossBridge) removeSidecarLocked() {
	if b.sidecarPath == "" {
		return
	}
	_ = os.Remove(b.sidecarPath)
}

// CloseAndFlush stops background flushing and executes a final bounded flush before SQLite closes.
func (b *ExternalLossBridge) CloseAndFlush(ctx context.Context) error {
	b.mu.Lock()
	alreadyStopped := b.stopped
	wasStarted := b.started
	b.stopped = true
	b.mu.Unlock()

	if !alreadyStopped && wasStarted {
		close(b.stopCh)
		<-b.doneCh
	}
	return b.Flush(ctx)
}

// RecordExternalLossBatch persists a slice of external queue/collector overflow deltas atomically inside SQLite.
func (s *SQLiteStorage) RecordExternalLossBatch(ctx context.Context, batch []interfaces.ExternalLossRecord) error {
	if len(batch) == 0 {
		return nil
	}
	if w := s.activeWriter(); w != nil {
		if err := w.recordExternalLossBatch(ctx, batch, nil); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RecordExternalLossBatch(ctx, batch)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	attrDegraded, devLost, _, err := s.recordExternalLossBatchWithReceiptOn(ctx, s.db, batch, nil)
	if err == nil && attrDegraded {
		pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("external_loss_batch", devLost))
	}
	return err
}

// RecordSidecarLossBatch persists an immutable sidecar batch atomically alongside its idempotent receipt row.
func (s *SQLiteStorage) RecordSidecarLossBatch(ctx context.Context, batch unrecordedQueueLossSidecar) (bool, error) {
	if w := s.activeWriter(); w != nil {
		ap, err := w.recordSidecarLossBatch(ctx, batch)
		if !w.shouldFallbackOnRollback(err) {
			return ap, err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RecordSidecarLossBatch(ctx, batch)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return false, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	attrDegraded, devLost, alreadyApplied, err := s.recordExternalLossBatchWithReceiptOn(ctx, s.db, batch.Buckets, &batch)
	if err == nil && !alreadyApplied && attrDegraded {
		pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("external_loss_sidecar", devLost))
	}
	return alreadyApplied, err
}

// LatestSidecarCursor returns the currently persisted sidecar generation and last applied batch_seq.
func (s *SQLiteStorage) LatestSidecarCursor(ctx context.Context) (string, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return "", 0, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	var genID string
	var lastSeq int64
	err := s.db.QueryRowContext(ctx, `
		SELECT sidecar_generation_id, last_applied_batch_seq
		FROM external_loss_sidecar_state
		WHERE id = 1
	`).Scan(&genID, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	return genID, lastSeq, err
}

// RecordSidecarCorruption durably increments sidecar_corrupt_total and marks attribution_degraded = 1.
func (s *SQLiteStorage) RecordSidecarCorruption(ctx context.Context, detail string) error {
	if w := s.activeWriter(); w != nil {
		if err := w.recordSidecarCorruption(ctx, detail); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RecordSidecarCorruption(ctx, detail)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	if err := recordSidecarCorruptionOn(ctx, s.db); err != nil {
		return err
	}
	pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("corrupt_sidecar:"+clampRunes(detail, 64), false))
	return nil
}

func recordSidecarCorruptionOn(ctx context.Context, q interface {
	ExecContext(context.Context, string, ...interface{}) (sql.Result, error)
}) error {
	_, err := q.ExecContext(ctx, `
		UPDATE agent_state
		SET sidecar_corrupt_total = sidecar_corrupt_total + 1,
		    attribution_degraded = 1
		WHERE id = 1
	`)
	return err
}

func (s *SQLiteStorage) recordExternalLossBatchLocked(ctx context.Context, batch []interfaces.ExternalLossRecord) (bool, error) {
	attrDegraded, _, _, err := s.recordExternalLossBatchWithReceiptOn(ctx, s.db, batch, nil)
	return attrDegraded, err
}

func (s *SQLiteStorage) recordExternalLossBatchWithReceiptLocked(
	ctx context.Context,
	batch []interfaces.ExternalLossRecord,
	receipt *unrecordedQueueLossSidecar,
) (attrDegraded bool, devLost bool, alreadyApplied bool, err error) {
	return s.recordExternalLossBatchWithReceiptOn(ctx, s.db, batch, receipt)
}

func (s *SQLiteStorage) recordExternalLossBatchWithReceiptOn(
	ctx context.Context,
	runner sqlRunner,
	batch []interfaces.ExternalLossRecord,
	receipt *unrecordedQueueLossSidecar,
) (attrDegraded bool, devLost bool, alreadyApplied bool, err error) {
	if len(batch) == 0 && receipt == nil {
		return false, false, false, nil
	}

	tx, err := runner.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return false, false, false, err
	}
	defer tx.Rollback()

	var emptyCommit bool
	attrDegraded, devLost, alreadyApplied, emptyCommit, err = s.recordExternalLossBatchInTx(ctx, tx, batch, receipt)
	if err != nil {
		return false, false, false, err
	}
	if emptyCommit && receipt == nil {
		return false, false, false, nil
	}
	if s.testFaultInjectSidecarCommit != nil && !emptyCommit {
		if err := s.testFaultInjectSidecarCommit(); err != nil {
			return false, false, false, fmt.Errorf("injected sidecar commit fault: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, false, false, err
	}
	return attrDegraded, devLost, alreadyApplied, nil
}

func (s *SQLiteStorage) recordExternalLossBatchInTx(
	ctx context.Context,
	tx sqlQueryRunner,
	batch []interfaces.ExternalLossRecord,
	receipt *unrecordedQueueLossSidecar,
) (attrDegraded bool, devLost bool, alreadyApplied bool, noop bool, err error) {
	if len(batch) == 0 && receipt == nil {
		return false, false, false, true, nil
	}

	if receipt != nil {
		if receipt.SidecarGenerationID == "" || receipt.BatchSeq <= 0 || receipt.BatchID == "" || receipt.PayloadSHA256 == "" {
			return false, false, false, false, fmt.Errorf("%w: incomplete sidecar receipt metadata", errSidecarCorrupt)
		}
		var curGen, prevGen, curBatchID, curHash string
		var curSeq int64
		stateErr := tx.QueryRowContext(ctx, `
			SELECT sidecar_generation_id, prev_sidecar_generation_id,
			       last_applied_batch_seq, last_applied_batch_id, last_applied_payload_sha256
			FROM external_loss_sidecar_state
			WHERE id = 1
		`).Scan(&curGen, &prevGen, &curSeq, &curBatchID, &curHash)

		hasRow := true
		if errors.Is(stateErr, sql.ErrNoRows) {
			hasRow = false
		} else if stateErr != nil {
			return false, false, false, false, stateErr
		}

		nextPrevGen := prevGen
		if hasRow && curGen != "" {
			if receipt.SidecarGenerationID == curGen {
				if receipt.BatchSeq == curSeq &&
					receipt.BatchID == curBatchID &&
					receipt.PayloadSHA256 == curHash {
					return false, false, true, true, nil
				}
				if receipt.BatchSeq <= curSeq {
					return false, false, false, false, fmt.Errorf("%w: got gen=%s seq=%d batch_id=%s, already at seq=%d batch_id=%s",
						errSidecarSequenceConflict, receipt.SidecarGenerationID, receipt.BatchSeq, receipt.BatchID, curSeq, curBatchID)
				}
			} else if prevGen != "" && receipt.SidecarGenerationID == prevGen {
				return false, false, false, false, fmt.Errorf("%w: generation %s retired by active generation %s",
					errSidecarRetiredGeneration, receipt.SidecarGenerationID, curGen)
			} else {
				nextPrevGen = curGen
			}
		}

		if !hasRow {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO external_loss_sidecar_state (
					id, sidecar_generation_id, prev_sidecar_generation_id,
					last_applied_batch_seq, last_applied_batch_id, last_applied_payload_sha256, updated_at
				) VALUES (1, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
			`, receipt.SidecarGenerationID, nextPrevGen, receipt.BatchSeq, receipt.BatchID, receipt.PayloadSHA256); err != nil {
				return false, false, false, false, err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `
				UPDATE external_loss_sidecar_state
				SET sidecar_generation_id = ?,
				    prev_sidecar_generation_id = ?,
				    last_applied_batch_seq = ?,
				    last_applied_batch_id = ?,
				    last_applied_payload_sha256 = ?,
				    updated_at = CURRENT_TIMESTAMP
				WHERE id = 1
			`, receipt.SidecarGenerationID, nextPrevGen, receipt.BatchSeq, receipt.BatchID, receipt.PayloadSHA256); err != nil {
				return false, false, false, false, err
			}
		}
	}

	var droppedTotal, droppedDebug, droppedInfo, droppedWarning int64
	var rejectedTotal, extDropTotal, throttleTotal, satOverflowTotal, evidenceLossDelta int64

	groups := make([]lossGroup, 0, len(batch))
	for _, rec := range batch {
		if rec.Count <= 0 {
			continue
		}
		canonKind := canonicalLossKind(rec.LossKind)
		canonSev := canonicalLossSeverity(rec.Severity)

		switch canonKind {
		case LossKindExternalQueueDrop:
			extDropTotal += rec.Count
		case LossKindCollectorThrottled:
			throttleTotal += rec.Count
		case LossKindRejectedBeforeCommit:
			rejectedTotal += rec.Count
		case LossKindSaturatedOverflow:
			satOverflowTotal += rec.Count
		case LossKindQuotaPruned, LossKindQuotaPrunedEvidence, LossKindQuotaPrunedFinding:
			droppedTotal += rec.Count
			switch canonSev {
			case LossSeverityDebug:
				droppedDebug += rec.Count
			case LossSeverityInfo:
				droppedInfo += rec.Count
			case LossSeverityWarning:
				droppedWarning += rec.Count
			}
			if canonKind != LossKindQuotaPruned {
				evidenceLossDelta += rec.Count
			}
		}

		reason := rec.LossReason
		if reason == "" {
			reason = "queue_overflow"
		}
		src := rec.Source
		if src == "" {
			src = "eventqueue"
		}
		devID := rec.DeviceID
		if devID == "" {
			devID = s.deviceID
		}
		groups = append(groups, lossGroup{
			DeviceID:          devID,
			TenantID:          rec.TenantID,
			Source:            src,
			LossKind:          canonKind,
			Severity:          canonSev,
			SeqStart:          0,
			SeqEnd:            0,
			EventCount:        rec.Count,
			LastEventID:       rec.EventID,
			LossReason:        reason,
			RelatedFindingIDs: []string{},
		})
	}

	totalBatchEvents := droppedTotal + rejectedTotal + extDropTotal + throttleTotal + satOverflowTotal
	if totalBatchEvents == 0 {
		return false, false, false, true, nil
	}

	_, attrDegraded, devLost, err = recordLossGroupsTx(ctx, tx, groups)
	if err != nil {
		return false, false, false, false, err
	}

	if evidenceLossDelta > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE agent_state
			SET dropped_total = dropped_total + ?,
			    dropped_debug = dropped_debug + ?,
			    dropped_info = dropped_info + ?,
			    dropped_warning = dropped_warning + ?,
			    rejected_before_commit_total = rejected_before_commit_total + ?,
			    external_queue_dropped_total = external_queue_dropped_total + ?,
			    collector_throttled_total = collector_throttled_total + ?,
			    saturated_overflow_total = COALESCE(saturated_overflow_total, 0) + ?,
			    evidence_loss_total = evidence_loss_total + ?,
			    last_evidence_loss_at = CURRENT_TIMESTAMP
			WHERE id = 1
		`, droppedTotal, droppedDebug, droppedInfo, droppedWarning,
			rejectedTotal, extDropTotal, throttleTotal, satOverflowTotal, evidenceLossDelta); err != nil {
			return false, false, false, false, err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
			UPDATE agent_state
			SET dropped_total = dropped_total + ?,
			    dropped_debug = dropped_debug + ?,
			    dropped_info = dropped_info + ?,
			    dropped_warning = dropped_warning + ?,
			    rejected_before_commit_total = rejected_before_commit_total + ?,
			    external_queue_dropped_total = external_queue_dropped_total + ?,
			    collector_throttled_total = collector_throttled_total + ?,
			    saturated_overflow_total = COALESCE(saturated_overflow_total, 0) + ?
			WHERE id = 1
		`, droppedTotal, droppedDebug, droppedInfo, droppedWarning,
			rejectedTotal, extDropTotal, throttleTotal, satOverflowTotal); err != nil {
			return false, false, false, false, err
		}
	}

	return attrDegraded, devLost, false, false, nil
}

func (s *SQLiteStorage) reconcilePendingQueueLossSidecarLocked(ctx context.Context) error {
	if s.dbPath == "" || s.dbPath == ":memory:" {
		return nil
	}
	sidecarPath := s.dbPath + ".queue_loss_unrecorded.json"
	cleanupStaleTempSidecars(sidecarPath)

	data, err := os.ReadFile(sidecarPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}

	payload, decErr := decodeAndValidateSidecar(data)
	if decErr != nil {
		qPath := quarantineCorruptSidecar(sidecarPath)
		log.Printf("ERROR: [SQLiteStorage] Quarantined corrupt queue loss sidecar %s -> %s: %v", sidecarPath, qPath, decErr)
		if _, updErr := s.db.ExecContext(ctx, `
			UPDATE agent_state
			SET sidecar_corrupt_total = COALESCE(sidecar_corrupt_total, 0) + 1,
			    attribution_degraded = 1
			WHERE id = 1
		`); updErr != nil {
			return updErr
		}
		return nil
	}

	_, _, _, recErr := s.recordExternalLossBatchWithReceiptLocked(ctx, payload.Buckets, &payload)
	if recErr != nil {
		return recErr
	}

	if err := os.Remove(sidecarPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func decodeAndValidateSidecar(data []byte) (unrecordedQueueLossSidecar, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || !json.Valid([]byte(trimmed)) {
		return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: invalid JSON syntax", errSidecarCorrupt)
	}

	var check sidecarRawCheck
	if err := json.Unmarshal([]byte(trimmed), &check); err != nil {
		return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: %v", errSidecarCorrupt, err)
	}
	if check.Buckets == nil {
		return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: missing buckets array", errSidecarCorrupt)
	}
	for i, r := range *check.Buckets {
		if r.Count < 0 {
			return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: negative count %d at index %d", errSidecarCorrupt, r.Count, i)
		}
	}

	payload := unrecordedQueueLossSidecar{
		SidecarGenerationID: check.SidecarGenerationID,
		BatchSeq:            check.BatchSeq,
		BatchID:             check.BatchID,
		PayloadSHA256:       check.PayloadSHA256,
		UpdatedAt:           check.UpdatedAt,
		Buckets:             *check.Buckets,
	}

	// Backward-compatible deterministic upgrade for valid pre-Slice-3 sidecars lacking receipt metadata.
	if payload.SidecarGenerationID == "" && payload.BatchSeq == 0 && payload.BatchID == "" && payload.PayloadSHA256 == "" {
		rawSum := sha256.Sum256([]byte(trimmed))
		hexSum := hex.EncodeToString(rawSum[:])
		payload.SidecarGenerationID = "legacy-pre-slice3-" + hexSum[:16]
		payload.BatchSeq = 1
		payload.BatchID = "legacy-batch-" + hexSum[:16]
		payload.PayloadSHA256 = hexSum
		return payload, nil
	}

	if payload.SidecarGenerationID == "" || payload.BatchSeq <= 0 || payload.BatchID == "" || payload.PayloadSHA256 == "" {
		return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: incomplete receipt metadata", errSidecarCorrupt)
	}
	expectedHash := computeSidecarHash(payload)
	if payload.PayloadSHA256 != expectedHash {
		return unrecordedQueueLossSidecar{}, fmt.Errorf("%w: payload_sha256 mismatch (got %s, want %s)", errSidecarCorrupt, payload.PayloadSHA256, expectedHash)
	}
	return payload, nil
}

func computeSidecarHash(payload unrecordedQueueLossSidecar) string {
	env := sidecarHashEnvelope{
		SidecarGenerationID: payload.SidecarGenerationID,
		BatchSeq:            payload.BatchSeq,
		BatchID:             payload.BatchID,
		UpdatedAt:           payload.UpdatedAt,
		Buckets:             payload.Buckets,
	}
	if env.Buckets == nil {
		env.Buckets = []interfaces.ExternalLossRecord{}
	}
	raw, _ := json.Marshal(env)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func cleanupStaleTempSidecars(sidecarPath string) {
	if sidecarPath == "" {
		return
	}
	matches, err := filepath.Glob(sidecarPath + ".tmp.*")
	if err != nil {
		return
	}
	for _, m := range matches {
		_ = os.Remove(m)
	}
}

func quarantineCorruptSidecar(sidecarPath string) string {
	qPath := fmt.Sprintf("%s.corrupt.%d", sidecarPath, time.Now().UTC().UnixNano())
	if err := os.Rename(sidecarPath, qPath); err != nil {
		_ = os.Remove(sidecarPath)
		return ""
	}
	return qPath
}

func newSidecarUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		now := time.Now().UTC().UnixNano()
		return fmt.Sprintf("sc-%x", now)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
