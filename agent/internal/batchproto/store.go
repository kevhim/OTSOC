package batchproto

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type writeOpKind int

const (
	opIngestBatch writeOpKind = iota + 1
	opStoreScanStatuses
	opRemoveEvents
	opAckScanStatuses
	opMarkScanStatusFailed
	opMoveToDLQ
	opFlushBarrier
)

const (
	opStateQueued int32 = iota
	opStateAbortedBeforePickup
	opStatePickedUp
	opStateFinished
)

type dlqItem struct {
	Event  *events.CanonicalEvent
	Type   string
	Reason string
}

type writeOp struct {
	kind       writeOpKind
	ctx        context.Context
	items      []BatchItem
	statuses   []*interfaces.ScanStatusRecord
	removeIDs  []string
	ackTenant  string
	ackDevice  string
	ackTargets []interfaces.ScanStatusAckTarget
	failRetry  int
	failErr    error
	dlq        *dlqItem
	enqueuedAt time.Time
	immediate  bool
	state      atomic.Int32
	done       chan error
}

// ProtoStore wraps a real production storage.SQLiteStorage (same driver, WAL, NORMAL sync, schema,
// and 50 MiB quota) to evaluate Strategies A, B, and C cleanly in isolation from production runtime paths.
// It satisfies interfaces.Storage, interfaces.ScanStatusStore, interfaces.ScanStatusTransportStore,
// and resourcereport.RetentionReadinessInspector for pre-integration lifecycle verification.
type ProtoStore struct {
	cfg     Config
	dbPath  string
	idPath  string
	storage *storage.SQLiteStorage
	rawDB   *sql.DB

	deviceID    string
	streamGenID string

	faults FaultHooks

	mu                   sync.Mutex
	quotaMu              sync.Mutex
	closeMu              sync.RWMutex
	commitSeq            atomic.Uint64
	opsSinceQuotaCheck   int
	lastPressureDegraded bool
	clockFn              func() time.Time
	metrics              metricsRecorder
	lossBridge           *storage.ExternalLossBridge

	// Cached prepared statements (primarily for Strategy C single writer, closed before storage.Close).
	stmtDupEvent           *sql.Stmt
	stmtDupDLQ             *sql.Stmt
	stmtInsertEvent        *sql.Stmt
	stmtUpsertScanStatus   *sql.Stmt
	stmtSelectEventPayload *sql.Stmt
	stmtDeleteEvent        *sql.Stmt

	// Strategy C dedicated bounded group-commit writer state.
	writerCh     chan *writeOp
	writerStopCh chan struct{}
	writerWg     sync.WaitGroup
	closing      atomic.Bool
	closed       atomic.Bool
}

// Open initializes a production SQLiteStorage and wraps it with the requested prototype strategy.
func Open(ctx context.Context, dbPath, idPath string, cfg Config) (*ProtoStore, error) {
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyC
	}
	defaults := DefaultConfig(cfg.Strategy)
	if cfg.QuotaBytes <= 0 {
		cfg.QuotaBytes = defaults.QuotaBytes
	}
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = defaults.MaxBatchSize
	}
	if cfg.MaxBatchWait <= 0 {
		cfg.MaxBatchWait = defaults.MaxBatchWait
	}
	if cfg.WriterQueueCap <= 0 {
		cfg.WriterQueueCap = defaults.WriterQueueCap
	}
	if cfg.WriterLinger <= 0 {
		cfg.WriterLinger = defaults.WriterLinger
	}
	if cfg.AckBatchSize <= 0 {
		cfg.AckBatchSize = defaults.AckBatchSize
	}
	if cfg.QuotaCheckEveryOps <= 0 {
		cfg.QuotaCheckEveryOps = defaults.QuotaCheckEveryOps
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = defaults.ShutdownTimeout
	}

	st := storage.NewSQLiteStorage(filepath.Clean(dbPath), filepath.Clean(idPath), cfg.QuotaBytes)
	if cfg.HealthNotifier != nil {
		st.SetHealthNotifier(cfg.HealthNotifier)
	}
	if err := st.Init(ctx); err != nil {
		return nil, fmt.Errorf("init wrapped production sqlite: %w", err)
	}

	ps := &ProtoStore{
		cfg:         cfg,
		dbPath:      filepath.Clean(dbPath),
		idPath:      filepath.Clean(idPath),
		storage:     st,
		rawDB:       st.GetDB(),
		deviceID:    st.GetDeviceID(),
		streamGenID: st.GetStreamGenerationID(),
	}

	if cfg.Strategy != StrategyBaseline {
		ps.rawDB.SetMaxOpenConns(1)
		if err := ps.prepareStatements(ctx); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("prepare batchproto statements: %w", err)
		}
	}

	if cfg.Strategy == StrategyC {
		ps.writerCh = make(chan *writeOp, cfg.WriterQueueCap)
		ps.writerStopCh = make(chan struct{})
		ps.writerWg.Add(1)
		go ps.writerLoop()
	}

	return ps, nil
}

// Init satisfies interfaces.Storage (Open already initializes SQLiteStorage).
func (p *ProtoStore) Init(ctx context.Context) error {
	if p.rawDB != nil {
		return nil
	}
	return p.storage.Init(ctx)
}

// AttachExternalLossBridge links an external queue-overflow bridge so PreStorageCloseFlush
// drains loss accounting before InspectDurableStorage / InspectRetentionReadiness / Close.
func (p *ProtoStore) AttachExternalLossBridge(bridge *storage.ExternalLossBridge) {
	p.mu.Lock()
	p.lossBridge = bridge
	p.mu.Unlock()
}

// Underlying exposes the wrapped production SQLiteStorage for read-only inspection & forwarder reads.
func (p *ProtoStore) Underlying() *storage.SQLiteStorage {
	return p.storage
}

// GetDB exposes *sql.DB for resourcereport.InspectDurableStorage without breaking encapsulation.
func (p *ProtoStore) GetDB() *sql.DB {
	return p.rawDB
}

// RawDB exposes the underlying *sql.DB for post-test verification queries.
func (p *ProtoStore) RawDB() *sql.DB {
	return p.rawDB
}

// Faults returns mutable fault injection hooks for crash-matrix tests.
func (p *ProtoStore) Faults() *FaultHooks {
	return &p.faults
}

// DeviceID returns the durable device identity.
func (p *ProtoStore) DeviceID() string {
	return p.deviceID
}

// GetDeviceID satisfies interfaces.Storage / StreamIdentityProvider.
func (p *ProtoStore) GetDeviceID() string {
	return p.deviceID
}

// StreamGenerationID returns the active durable stream generation ID.
func (p *ProtoStore) StreamGenerationID() string {
	return p.streamGenID
}

// GetStreamGenerationID satisfies interfaces.StreamIdentityProvider.
func (p *ProtoStore) GetStreamGenerationID() string {
	return p.streamGenID
}

// Snapshot returns accumulated strategy execution metrics and current SQLite footprint.
func (p *ProtoStore) Snapshot() StatsSnapshot {
	return p.metrics.snapshot(p.cfg.Strategy, p.dbPath)
}

func (p *ProtoStore) prepareStatements(ctx context.Context) error {
	var err error
	if p.stmtDupEvent, err = p.rawDB.PrepareContext(ctx, `SELECT event_id FROM events WHERE event_id = ?`); err != nil {
		return err
	}
	if p.stmtDupDLQ, err = p.rawDB.PrepareContext(ctx, `SELECT event_id FROM dead_letter_queue WHERE event_id = ?`); err != nil {
		return err
	}
	if p.stmtInsertEvent, err = p.rawDB.PrepareContext(ctx, `
		INSERT INTO events (event_id, device_id, stream_generation_id, seq_no, severity, payload, state)
		VALUES (?, ?, ?, ?, ?, ?, 'PENDING')
	`); err != nil {
		return err
	}
	if p.stmtUpsertScanStatus, err = p.rawDB.PrepareContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id,
			device_id, stream_generation_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(tenant_id, source_event_id) DO UPDATE SET
			device_id = CASE WHEN excluded.device_id != '' THEN excluded.device_id ELSE detection_scan_status.device_id END,
			stream_generation_id = CASE WHEN excluded.stream_generation_id != '' THEN excluded.stream_generation_id ELSE detection_scan_status.stream_generation_id END,
			source_seq_no = CASE WHEN excluded.source_seq_no > 0 THEN excluded.source_seq_no ELSE detection_scan_status.source_seq_no END,
			scan_status = excluded.scan_status,
			total_rules = excluded.total_rules,
			rules_evaluated = excluded.rules_evaluated,
			rules_skipped = excluded.rules_skipped,
			rules_timed_out = excluded.rules_timed_out,
			findings_count = excluded.findings_count,
			partial_reasons = excluded.partial_reasons,
			errors = excluded.errors,
			duration_ms = excluded.duration_ms,
			status_acked = CASE WHEN (excluded.device_id = '' OR detection_scan_status.device_id = excluded.device_id) AND (excluded.stream_generation_id = '' OR detection_scan_status.stream_generation_id = excluded.stream_generation_id) AND (excluded.source_seq_no <= 0 OR detection_scan_status.source_seq_no = excluded.source_seq_no) AND detection_scan_status.scan_status = excluded.scan_status AND detection_scan_status.total_rules = excluded.total_rules AND detection_scan_status.rules_evaluated = excluded.rules_evaluated AND detection_scan_status.rules_skipped = excluded.rules_skipped AND detection_scan_status.rules_timed_out = excluded.rules_timed_out AND detection_scan_status.findings_count = excluded.findings_count AND detection_scan_status.partial_reasons = excluded.partial_reasons AND detection_scan_status.errors = excluded.errors AND detection_scan_status.duration_ms = excluded.duration_ms THEN detection_scan_status.status_acked ELSE 0 END,
			status_acked_at = CASE WHEN (excluded.device_id = '' OR detection_scan_status.device_id = excluded.device_id) AND (excluded.stream_generation_id = '' OR detection_scan_status.stream_generation_id = excluded.stream_generation_id) AND (excluded.source_seq_no <= 0 OR detection_scan_status.source_seq_no = excluded.source_seq_no) AND detection_scan_status.scan_status = excluded.scan_status AND detection_scan_status.total_rules = excluded.total_rules AND detection_scan_status.rules_evaluated = excluded.rules_evaluated AND detection_scan_status.rules_skipped = excluded.rules_skipped AND detection_scan_status.rules_timed_out = excluded.rules_timed_out AND detection_scan_status.findings_count = excluded.findings_count AND detection_scan_status.partial_reasons = excluded.partial_reasons AND detection_scan_status.errors = excluded.errors AND detection_scan_status.duration_ms = excluded.duration_ms THEN detection_scan_status.status_acked_at ELSE NULL END,
			transport_state = CASE WHEN (excluded.device_id = '' OR detection_scan_status.device_id = excluded.device_id) AND (excluded.stream_generation_id = '' OR detection_scan_status.stream_generation_id = excluded.stream_generation_id) AND (excluded.source_seq_no <= 0 OR detection_scan_status.source_seq_no = excluded.source_seq_no) AND detection_scan_status.scan_status = excluded.scan_status AND detection_scan_status.total_rules = excluded.total_rules AND detection_scan_status.rules_evaluated = excluded.rules_evaluated AND detection_scan_status.rules_skipped = excluded.rules_skipped AND detection_scan_status.rules_timed_out = excluded.rules_timed_out AND detection_scan_status.findings_count = excluded.findings_count AND detection_scan_status.partial_reasons = excluded.partial_reasons AND detection_scan_status.errors = excluded.errors AND detection_scan_status.duration_ms = excluded.duration_ms THEN detection_scan_status.transport_state ELSE 'PENDING' END,
			created_at = CURRENT_TIMESTAMP
	`); err != nil {
		return err
	}
	if p.stmtSelectEventPayload, err = p.rawDB.PrepareContext(ctx, `SELECT payload FROM events WHERE event_id = ?`); err != nil {
		return err
	}
	if p.stmtDeleteEvent, err = p.rawDB.PrepareContext(ctx, `DELETE FROM events WHERE event_id = ?`); err != nil {
		return err
	}
	return nil
}

func (p *ProtoStore) closePreparedStatements() {
	for _, st := range []*sql.Stmt{
		p.stmtDupEvent, p.stmtDupDLQ, p.stmtInsertEvent,
		p.stmtUpsertScanStatus, p.stmtSelectEventPayload, p.stmtDeleteEvent,
	} {
		if st != nil {
			_ = st.Close()
		}
	}
}

// Flush drains all pending Strategy C writer operations immediately with zero linger wait.
func (p *ProtoStore) Flush(ctx context.Context) error {
	if p.cfg.Strategy != StrategyC || p.closed.Load() {
		return nil
	}
	op := &writeOp{
		kind:       opFlushBarrier,
		ctx:        ctx,
		enqueuedAt: time.Now(),
		immediate:  true,
		done:       make(chan error, 1),
	}
	if err := p.submitOp(ctx, op); err != nil {
		if errors.Is(err, ErrStoreClosing) {
			return nil
		}
		return err
	}
	select {
	case err := <-op.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PreStorageCloseFlush matches resourcereport.ShutdownParams.PreStorageCloseFlush contract:
// flushes queued Strategy C writer work, closes/flushes any attached ExternalLossBridge, and flushes again
// before InspectDurableStorage & InspectRetentionReadiness execute.
func (p *ProtoStore) PreStorageCloseFlush(ctx context.Context) error {
	var errs []error
	if err := p.Flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("writer flush: %w", err))
	}
	p.mu.Lock()
	bridge := p.lossBridge
	p.mu.Unlock()
	if bridge != nil {
		if err := bridge.CloseAndFlush(ctx); err != nil {
			errs = append(errs, fmt.Errorf("external loss bridge close/flush: %w", err))
		}
	}
	if err := p.Flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("post-bridge writer flush: %w", err))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// InspectRetentionReadiness implements resourcereport.RetentionReadinessInspector safely by
// flushing queued writer batches first so point-in-time inspection never deadlocks with writerLoop.
func (p *ProtoStore) InspectRetentionReadiness(ctx context.Context) (*storage.RetentionReadinessReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.cfg.Strategy == StrategyC && !p.closing.Load() && !p.closed.Load() {
		if fErr := p.Flush(ctx); fErr != nil {
			return nil, fErr
		}
	}
	return p.storage.InspectRetentionReadiness(ctx)
}

// Close deterministically flushes queued writer work before closing statements and production SQLiteStorage.
func (p *ProtoStore) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.ShutdownTimeout)
	defer cancel()
	return p.CloseWithContext(ctx)
}

// CloseWithContext drains Strategy C writer mailbox cleanly while honoring the bounded shutdown deadline
// and preserving the invariant that *sql.DB never closes while writerLoop may still access it.
func (p *ProtoStore) CloseWithContext(ctx context.Context) error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	p.closing.Store(true)

	var writerWaitErr error
	if p.cfg.Strategy == StrategyC {
		close(p.writerStopCh)
		doneCh := make(chan struct{})
		go func() {
			p.writerWg.Wait()
			close(doneCh)
		}()
		select {
		case <-doneCh:
		case <-ctx.Done():
			writerWaitErr = fmt.Errorf("shutdown deadline expired waiting for Strategy C writer drain: %w", ctx.Err())
			// Never close prepared statements or underlying *sql.DB while writerLoop is still unwinding.
			<-doneCh
		}
	}

	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	p.closePreparedStatements()
	closeErr := p.storage.Close()
	if writerWaitErr != nil && closeErr != nil {
		return errors.Join(writerWaitErr, closeErr)
	}
	if writerWaitErr != nil {
		return writerWaitErr
	}
	return closeErr
}

func (p *ProtoStore) enterOp() bool {
	p.closeMu.RLock()
	if p.closing.Load() || p.closed.Load() {
		p.closeMu.RUnlock()
		return false
	}
	return true
}

func (p *ProtoStore) wrapPreCommit(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
		return err
	}
	return fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, err)
}

func (p *ProtoStore) wrapUncertain(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrStoreUncertain) {
		return err
	}
	return fmt.Errorf("%w: %w", storage.ErrStoreUncertain, err)
}

// Store satisfies interfaces.Storage cleanly by routing single events through IngestBatch.
func (p *ProtoStore) Store(ctx context.Context, event *events.CanonicalEvent) error {
	if event == nil {
		return fmt.Errorf("%w: nil canonical event", storage.ErrStoreFailedBeforeCommit)
	}
	return p.IngestBatch(ctx, []BatchItem{{Event: event}})
}

// StoreScanStatus satisfies interfaces.ScanStatusStore cleanly via StoreScanStatusBatch.
func (p *ProtoStore) StoreScanStatus(ctx context.Context, rec *interfaces.ScanStatusRecord) error {
	if rec == nil {
		return fmt.Errorf("%w: nil scan status record", storage.ErrStoreFailedBeforeCommit)
	}
	return p.StoreScanStatusBatch(ctx, []*interfaces.ScanStatusRecord{rec})
}

// RemoveEvent satisfies interfaces.Storage cleanly via RemoveEventsBatch.
func (p *ProtoStore) RemoveEvent(ctx context.Context, eventID string) error {
	if strings.TrimSpace(eventID) == "" {
		return nil
	}
	return p.RemoveEventsBatch(ctx, []string{eventID})
}

// MarkFailed delegates retry scheduling directly to production storage.
func (p *ProtoStore) MarkFailed(ctx context.Context, eventID string, retryAfter int, err error) error {
	return p.storage.MarkFailed(ctx, eventID, retryAfter, err)
}

// GetScanStatusRecord retrieves durable scan status cleanly from production storage.
func (p *ProtoStore) GetScanStatusRecord(ctx context.Context, tenantID, sourceEventID string) (*interfaces.ScanStatusRecord, error) {
	return p.storage.GetScanStatusRecord(ctx, tenantID, sourceEventID)
}

// LookupScanStatus retrieves structured scan status lookup outcomes from production storage.
func (p *ProtoStore) LookupScanStatus(ctx context.Context, tenantID, sourceEventID string) (*interfaces.ScanStatusLookup, error) {
	return p.storage.LookupScanStatus(ctx, tenantID, sourceEventID)
}

// GetPendingScanStatuses delegates pending transport scan-status retrieval directly to production storage.
func (p *ProtoStore) GetPendingScanStatuses(ctx context.Context, limit int) ([]*events.DurableScanStatus, error) {
	return p.storage.GetPendingScanStatuses(ctx, limit)
}

// MarkScanStatusTransportFailed routes retry bookkeeping cleanly (via Strategy C writer when Strategy C is active).
func (p *ProtoStore) MarkScanStatusTransportFailed(ctx context.Context, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) error {
	if len(targets) == 0 {
		return nil
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.cfg.Strategy != StrategyC {
		return p.storage.MarkScanStatusTransportFailed(ctx, tenantID, targets, retryAfter, sendErr)
	}
	op := &writeOp{
		kind:       opMarkScanStatusFailed,
		ctx:        ctx,
		ackTenant:  tenantID,
		ackTargets: targets,
		failRetry:  retryAfter,
		failErr:    sendErr,
		enqueuedAt: time.Now(),
		done:       make(chan error, 1),
	}
	if err := p.submitOp(ctx, op); err != nil {
		return err
	}
	return p.awaitOp(ctx, op)
}

// MarkScanStatusTransportConflict delegates permanent conflict quarantine directly to production storage.
func (p *ProtoStore) MarkScanStatusTransportConflict(ctx context.Context, tenantID, statusID, payloadSHA256, reason string) error {
	return p.storage.MarkScanStatusTransportConflict(ctx, tenantID, statusID, payloadSHA256, reason)
}

// MarkScanStatusTransportPermanentFailure delegates permanent transport failure transition to production storage.
func (p *ProtoStore) MarkScanStatusTransportPermanentFailure(ctx context.Context, tenantID, statusID, payloadSHA256, terminalState, reason string) error {
	return p.storage.MarkScanStatusTransportPermanentFailure(ctx, tenantID, statusID, payloadSHA256, terminalState, reason)
}

// IngestBatch synchronously persists a batch of events along with their findings & scan statuses
// according to the configured strategy, returning only after required WAL commits finish.
func (p *ProtoStore) IngestBatch(ctx context.Context, items []BatchItem) error {
	if len(items) == 0 {
		return nil
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.faults.SimulateDiskFull.Load() {
		return p.wrapPreCommit(ErrSimulatedDiskFull)
	}
	if p.faults.SimulateIOError.Load() {
		return p.wrapPreCommit(ErrSimulatedIOError)
	}

	switch p.cfg.Strategy {
	case StrategyBaseline:
		return p.ingestBaseline(ctx, items)
	case StrategyA:
		return p.ingestStrategyA(ctx, items)
	case StrategyB:
		return p.ingestStrategyB(ctx, items)
	case StrategyC:
		op := &writeOp{
			kind:       opIngestBatch,
			ctx:        ctx,
			items:      items,
			enqueuedAt: time.Now(),
			done:       make(chan error, 1),
		}
		if err := p.submitOp(ctx, op); err != nil {
			return err
		}
		return p.awaitOp(ctx, op)
	default:
		return p.wrapPreCommit(fmt.Errorf("unsupported strategy %q", p.cfg.Strategy))
	}
}

// StoreEventAndStatus submits one single event + findings + scan status through the configured strategy.
func (p *ProtoStore) StoreEventAndStatus(ctx context.Context, item BatchItem) error {
	return p.IngestBatch(ctx, []BatchItem{item})
}

// StoreScanStatusBatch persists scan statuses cleanly for independent or late YARA-X evaluations.
func (p *ProtoStore) StoreScanStatusBatch(ctx context.Context, recs []*interfaces.ScanStatusRecord) error {
	if len(recs) == 0 {
		return nil
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.faults.SimulateDiskFull.Load() {
		return p.wrapPreCommit(ErrSimulatedDiskFull)
	}
	if p.faults.SimulateIOError.Load() {
		return p.wrapPreCommit(ErrSimulatedIOError)
	}
	switch p.cfg.Strategy {
	case StrategyBaseline:
		for _, r := range recs {
			t0 := time.Now()
			if err := p.storage.StoreScanStatus(ctx, r); err != nil {
				return err
			}
			p.metrics.recordCommit(time.Since(t0), 0, 0, 1, 0, 0, false)
			p.metrics.incQuotaCheck()
		}
		return nil
	case StrategyA, StrategyB:
		return p.execStandaloneScanStatusBatch(ctx, recs)
	case StrategyC:
		op := &writeOp{
			kind:       opStoreScanStatuses,
			ctx:        ctx,
			statuses:   recs,
			enqueuedAt: time.Now(),
			done:       make(chan error, 1),
		}
		if err := p.submitOp(ctx, op); err != nil {
			return err
		}
		return p.awaitOp(ctx, op)
	default:
		return p.wrapPreCommit(fmt.Errorf("unsupported strategy %q", p.cfg.Strategy))
	}
}

// RemoveEventsBatch deletes central-HTTP-202-accepted events while preserving tenant-scoped finding_evidence_refs invariants.
func (p *ProtoStore) RemoveEventsBatch(ctx context.Context, eventIDs []string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.faults.SimulateDiskFull.Load() {
		return p.wrapPreCommit(ErrSimulatedDiskFull)
	}
	if p.faults.SimulateIOError.Load() {
		return p.wrapPreCommit(ErrSimulatedIOError)
	}
	switch p.cfg.Strategy {
	case StrategyBaseline:
		for _, id := range eventIDs {
			t0 := time.Now()
			if err := p.storage.RemoveEvent(ctx, id); err != nil {
				return err
			}
			p.metrics.recordCommit(time.Since(t0), 0, 0, 0, 1, 0, false)
		}
		return nil
	case StrategyA, StrategyB:
		p.mu.Lock()
		defer p.mu.Unlock()
		var sigs []health.Signal
		defer func() { p.dispatchSignals(sigs) }()
		return p.runTx(ctx, false, func(tx *sql.Tx) (uint64, uint64, uint64, uint64, uint64, error) {
			removed, evSat, err := p.execDeleteEventsInTx(ctx, tx, eventIDs)
			if evSat {
				p.metrics.incCompactedEvidenceRefs()
				sigs = append(sigs, evidenceRefsSatSignal("remove_event"))
			}
			return 0, 0, 0, uint64(removed), 0, err
		})
	case StrategyC:
		op := &writeOp{
			kind:       opRemoveEvents,
			ctx:        ctx,
			removeIDs:  eventIDs,
			enqueuedAt: time.Now(),
			done:       make(chan error, 1),
		}
		if err := p.submitOp(ctx, op); err != nil {
			return err
		}
		return p.awaitOp(ctx, op)
	default:
		return p.wrapPreCommit(fmt.Errorf("unsupported strategy %q", p.cfg.Strategy))
	}
}

// AckScanStatusBatch persists explicit central PostgreSQL status ACK confirmation cleanly
// using production canonical PayloadSHA256 validation, conflict guard, and tenant/device isolation.
func (p *ProtoStore) AckScanStatusBatch(ctx context.Context, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget) error {
	if len(acked) == 0 {
		return nil
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return fmt.Errorf("%w: tenant_id and device_id are required for ACK batch", storage.ErrStoreFailedBeforeCommit)
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.faults.SimulateDiskFull.Load() {
		return p.wrapPreCommit(ErrSimulatedDiskFull)
	}
	if p.faults.SimulateIOError.Load() {
		return p.wrapPreCommit(ErrSimulatedIOError)
	}
	if p.cfg.Strategy == StrategyBaseline {
		t0 := time.Now()
		err := p.storage.AckScanStatusBatch(ctx, tenantID, deviceID, acked)
		if err == nil {
			p.metrics.recordCommit(time.Since(t0), 0, 0, 0, 0, uint64(len(acked)), false)
		}
		return err
	}
	if p.cfg.Strategy != StrategyC {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.runTx(ctx, false, func(tx *sql.Tx) (uint64, uint64, uint64, uint64, uint64, error) {
			ackN, err := p.execAckScanStatusesTx(ctx, tx, tenantID, deviceID, acked)
			return 0, 0, 0, 0, ackN, err
		})
	}
	op := &writeOp{
		kind:       opAckScanStatuses,
		ctx:        ctx,
		ackTenant:  tenantID,
		ackDevice:  deviceID,
		ackTargets: acked,
		enqueuedAt: time.Now(),
		done:       make(chan error, 1),
	}
	if err := p.submitOp(ctx, op); err != nil {
		return err
	}
	return p.awaitOp(ctx, op)
}

// MoveToDLQ preserves DLQ routing, events removal, duplicate DLQ mismatch guard, and finding_evidence_refs transitions.
func (p *ProtoStore) MoveToDLQ(ctx context.Context, ev *events.CanonicalEvent, failureType, failureReason string) error {
	if ev == nil {
		return fmt.Errorf("%w: event is required for MoveToDLQ", storage.ErrStoreFailedBeforeCommit)
	}
	if !p.enterOp() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	defer p.closeMu.RUnlock()
	if p.cfg.Strategy != StrategyC {
		if p.cfg.Strategy != StrategyBaseline {
			p.mu.Lock()
			defer p.mu.Unlock()
		}
		t0 := time.Now()
		err := p.storage.MoveToDLQ(ctx, ev, failureType, failureReason)
		if err == nil {
			p.metrics.recordCommit(time.Since(t0), 0, 0, 0, 0, 0, false)
		}
		return err
	}
	op := &writeOp{
		kind:       opMoveToDLQ,
		ctx:        ctx,
		dlq:        &dlqItem{Event: ev, Type: failureType, Reason: failureReason},
		enqueuedAt: time.Now(),
		done:       make(chan error, 1),
	}
	if err := p.submitOp(ctx, op); err != nil {
		return err
	}
	return p.awaitOp(ctx, op)
}

// SetClock configures a deterministic clock seam on both ProtoStore and its wrapped storage.
func (p *ProtoStore) SetClock(fn func() time.Time) {
	p.mu.Lock()
	p.clockFn = fn
	p.mu.Unlock()
	p.storage.SetClock(fn)
}

func (p *ProtoStore) getClock() time.Time {
	p.mu.Lock()
	fn := p.clockFn
	p.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

// GetPendingEvents delegates bounded read selection directly to production storage.
func (p *ProtoStore) GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error) {
	return p.storage.GetPendingEvents(ctx, limit)
}

func evidenceRefsSatSignal(trigger string) health.Signal {
	return health.Signal{
		Type:       health.SignalTypeStorageEvidenceRefsSat,
		State:      health.StorageStateEvidenceRefsSat,
		Message:    "finding evidence reference ledger saturated: oldest terminal refs compacted into durable counters",
		OccurredAt: time.Now().UTC(),
		Metadata:   map[string]interface{}{"evidence_refs_saturated": true, "trigger": trigger},
	}
}

func rejectedScanStatusSignal(rec *interfaces.ScanStatusRecord, boundsErr error) health.Signal {
	return health.Signal{
		Type:       health.SignalTypeStorageRejected,
		State:      health.StorageStateRejected,
		Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, boundsErr),
		OccurredAt: time.Now().UTC(),
		Metadata: map[string]interface{}{
			"rejection_cause":       "scan_status_oversized",
			"tenant_id":             rec.TenantID,
			"source_event_id":       rec.SourceEventID,
			"errors_count":          len(rec.Errors),
			"partial_reasons_count": len(rec.PartialReasons),
		},
	}
}

func estimateBatchItemBytes(it BatchItem) quotaCandidate {
	var c quotaCandidate
	sev := "INFO"
	if it.Event != nil {
		c.ItemKey = it.Event.EventID
		c.TenantID = it.Event.TenantID
		c.Source = it.Event.Source
		if b, err := it.Event.Serialize(); err == nil {
			c.EstimatedBytes += int64(len(b)) + 1024
		} else {
			c.EstimatedBytes += 1536
		}
		sev = normalizeEventSeverity(it.Event.Severity)
	}
	for _, f := range it.Findings {
		if f != nil {
			if b, err := f.Serialize(); err == nil {
				c.EstimatedBytes += int64(len(b)) + 1024
			} else {
				c.EstimatedBytes += 1536
			}
			if isCriticalSeverity(f.Severity) && !isCriticalSeverity(sev) {
				sev = normalizeEventSeverity(f.Severity)
			}
		}
	}
	if it.ScanStatus != nil {
		c.EstimatedBytes += 512
		if it.Event == nil {
			c.ItemKey = it.ScanStatus.SourceEventID
			c.TenantID = it.ScanStatus.TenantID
			c.Source = "detection_scan_status"
			sev = scanStatusQuotaSeverity(it.ScanStatus.Status)
		}
	}
	if c.EstimatedBytes <= 0 {
		c.EstimatedBytes = 1024
	}
	c.Severity = sev
	return c
}

func estimateScanStatusCandidate(rec *interfaces.ScanStatusRecord) quotaCandidate {
	if rec == nil {
		return quotaCandidate{Severity: "INFO", EstimatedBytes: 512}
	}
	pBytes, _ := json.Marshal(nonNilSlice(rec.PartialReasons))
	eBytes, _ := json.Marshal(nonNilSlice(rec.Errors))
	return quotaCandidate{
		ItemKey:        deterministicStatusID(rec.TenantID, rec.SourceEventID),
		TenantID:       rec.TenantID,
		Source:         "detection_scan_status",
		Severity:       scanStatusQuotaSeverity(rec.Status),
		EstimatedBytes: int64(len(pBytes)+len(eBytes)) + 512,
	}
}

func (p *ProtoStore) ingestBaseline(ctx context.Context, items []BatchItem) error {
	for _, it := range items {
		t0 := time.Now()
		if err := p.storage.Store(ctx, it.Event); err != nil {
			return err
		}
		p.metrics.recordCommit(time.Since(t0), 1, 0, 0, 0, 0, false)
		p.metrics.incQuotaCheck()

		if p.faults.AfterStoreBeforeScanStatus != nil {
			if err := p.faults.AfterStoreBeforeScanStatus(); err != nil {
				return p.wrapPreCommit(err)
			}
		}

		for _, f := range it.Findings {
			tf := time.Now()
			if err := p.storage.Store(ctx, f); err != nil {
				return err
			}
			p.metrics.recordCommit(time.Since(tf), 0, 1, 0, 0, 0, false)
			p.metrics.incQuotaCheck()
		}

		if it.ScanStatus != nil {
			ts := time.Now()
			recCopy := *it.ScanStatus
			if recCopy.SeqNo <= 0 {
				recCopy.DeviceID = ""
				recCopy.StreamGenerationID = ""
				recCopy.SeqNo = 0
			}
			if err := p.storage.StoreScanStatus(ctx, &recCopy); err != nil {
				return err
			}
			p.metrics.recordCommit(time.Since(ts), 0, 0, 1, 0, 0, false)
			p.metrics.incQuotaCheck()
		}
	}
	return nil
}

// Strategy A keeps Commit #1 (events + findings + PENDING_SCAN/NON_SCANNABLE) separate from Commit #2 (scan_status + watermark).
func (p *ProtoStore) ingestStrategyA(ctx context.Context, items []BatchItem) error {
	p.mu.Lock()
	var sigs []health.Signal
	defer func() { p.dispatchSignals(sigs) }()

	cands := make([]quotaCandidate, len(items))
	for i, it := range items {
		cands[i] = estimateBatchItemBytes(it)
	}
	rejected, _, qSigs, qErr := p.enforceQuotaAdmissions(ctx, cands, false)
	sigs = append(sigs, qSigs...)
	if qErr != nil {
		p.mu.Unlock()
		return qErr
	}
	var allowed []BatchItem
	var firstRejErr error
	for i, it := range items {
		if rErr, bad := rejected[i]; bad {
			if firstRejErr == nil {
				firstRejErr = rErr
			}
			continue
		}
		allowed = append(allowed, it)
	}
	if len(allowed) == 0 {
		p.mu.Unlock()
		return firstRejErr
	}

	seqByEventID := make(map[string]int64, len(allowed))
	err := p.runTx(ctx, false, func(tx *sql.Tx) (uint64, uint64, uint64, uint64, uint64, error) {
		evN, fN, evSat, e := p.execEventsOnlyTx(ctx, tx, allowed, seqByEventID)
		if evSat {
			p.metrics.incCompactedEvidenceRefs()
			sigs = append(sigs, evidenceRefsSatSignal("finding_index"))
		}
		return evN, fN, 0, 0, 0, e
	})
	p.mu.Unlock()
	if err != nil {
		return err
	}
	if firstRejErr != nil {
		return firstRejErr
	}

	if p.faults.AfterStoreBeforeScanStatus != nil {
		if err := p.faults.AfterStoreBeforeScanStatus(); err != nil {
			return p.wrapPreCommit(err)
		}
	}

	var statuses []*interfaces.ScanStatusRecord
	for _, it := range allowed {
		if it.ScanStatus == nil {
			continue
		}
		c := *it.ScanStatus
		if seq, ok := seqByEventID[c.SourceEventID]; ok {
			c.SeqNo = seq
		}
		if c.SeqNo <= 0 {
			c.DeviceID = ""
			c.StreamGenerationID = ""
			c.SeqNo = 0
		} else {
			if c.DeviceID == "" {
				c.DeviceID = p.deviceID
			}
			if c.StreamGenerationID == "" {
				c.StreamGenerationID = p.streamGenID
			}
		}
		statuses = append(statuses, &c)
	}
	if len(statuses) == 0 {
		return nil
	}
	return p.execStandaloneScanStatusBatch(ctx, statuses)
}

func (p *ProtoStore) execStandaloneScanStatusBatch(ctx context.Context, recs []*interfaces.ScanStatusRecord) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var sigs []health.Signal
	defer func() { p.dispatchSignals(sigs) }()

	cands := make([]quotaCandidate, len(recs))
	for i, r := range recs {
		cands[i] = estimateScanStatusCandidate(r)
	}
	rejected, _, qSigs, qErr := p.enforceQuotaAdmissions(ctx, cands, false)
	sigs = append(sigs, qSigs...)
	if qErr != nil {
		return qErr
	}
	var allowed []*interfaces.ScanStatusRecord
	var firstRej error
	for i, r := range recs {
		if rErr, bad := rejected[i]; bad {
			if firstRej == nil {
				firstRej = rErr
			}
			continue
		}
		allowed = append(allowed, r)
	}
	if len(allowed) == 0 {
		return firstRej
	}

	txErr := p.runTx(ctx, false, func(tx *sql.Tx) (uint64, uint64, uint64, uint64, uint64, error) {
		n, txSigs, err := p.execScanStatusesOnlyTx(ctx, tx, allowed)
		sigs = append(sigs, txSigs...)
		return 0, 0, n, 0, 0, err
	})
	if txErr != nil {
		return txErr
	}
	return firstRej
}

// Strategy B merges events, findings, finding_evidence_refs, scan statuses, and watermark advancement into ONE atomic tx.
func (p *ProtoStore) ingestStrategyB(ctx context.Context, items []BatchItem) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var sigs []health.Signal
	defer func() { p.dispatchSignals(sigs) }()

	cands := make([]quotaCandidate, len(items))
	for i, it := range items {
		cands[i] = estimateBatchItemBytes(it)
	}
	rejected, _, qSigs, qErr := p.enforceQuotaAdmissions(ctx, cands, false)
	sigs = append(sigs, qSigs...)
	if qErr != nil {
		return qErr
	}
	var allowed []BatchItem
	var firstRej error
	for i, it := range items {
		if rErr, bad := rejected[i]; bad {
			if firstRej == nil {
				firstRej = rErr
			}
			continue
		}
		allowed = append(allowed, it)
	}
	if len(allowed) == 0 {
		return firstRej
	}

	txErr := p.runTx(ctx, false, func(tx *sql.Tx) (uint64, uint64, uint64, uint64, uint64, error) {
		evN, fN, stN, remN, ackN, txSigs, err := p.execCoordinatedAtomicBatchTx(ctx, tx, allowed)
		sigs = append(sigs, txSigs...)
		return evN, fN, stN, remN, ackN, err
	})
	if txErr != nil {
		return txErr
	}
	return firstRej
}

func (p *ProtoStore) runTx(ctx context.Context, coalesced bool, fn func(*sql.Tx) (evN, fN, stN, remN, ackN uint64, err error)) error {
	t0 := time.Now()
	if p.faults.SimulateDiskFull.Load() {
		return p.wrapPreCommit(ErrSimulatedDiskFull)
	}
	if p.faults.SimulateIOError.Load() {
		return p.wrapPreCommit(ErrSimulatedIOError)
	}

	tx, err := p.rawDB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return p.wrapPreCommit(fmt.Errorf("begin serializable tx: %w", err))
	}
	defer tx.Rollback()

	evN, fN, stN, remN, ackN, err := fn(tx)
	if err != nil {
		return p.wrapPreCommit(err)
	}

	nextCommitIdx := p.commitSeq.Add(1)
	if p.faults.BeforeTxCommit != nil {
		if fErr := p.faults.BeforeTxCommit(nextCommitIdx); fErr != nil {
			return p.wrapPreCommit(fErr)
		}
	}
	if p.faults.SimulateTxCommitError != nil {
		if cErr := p.faults.SimulateTxCommitError(); cErr != nil {
			return p.wrapUncertain(cErr)
		}
	}
	if err := tx.Commit(); err != nil {
		return p.wrapUncertain(fmt.Errorf("commit tx: %w", err))
	}
	p.metrics.recordCommit(time.Since(t0), evN, fN, stN, remN, ackN, coalesced)

	if p.faults.AfterCommitBeforeAck != nil {
		if aErr := p.faults.AfterCommitBeforeAck(nextCommitIdx); aErr != nil {
			return p.wrapUncertain(aErr)
		}
	}
	return nil
}

func (p *ProtoStore) execEventsOnlyTx(ctx context.Context, tx *sql.Tx, items []BatchItem, outSeq map[string]int64) (evN uint64, fN uint64, evRefsSat bool, err error) {
	var baseSeq int64
	var curStreamGen string
	if err := tx.QueryRowContext(ctx, `SELECT next_seq_no, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1`).Scan(&baseSeq, &curStreamGen); err != nil {
		return 0, 0, false, fmt.Errorf("read next_seq_no: %w", err)
	}
	if curStreamGen == "" {
		curStreamGen = p.streamGenID
	}
	nextSeq := baseSeq
	seqEntries := make([]sequenceStateEntry, 0, len(items))

	dupEvStmt := tx.StmtContext(ctx, p.stmtDupEvent)
	dupDLQStmt := tx.StmtContext(ctx, p.stmtDupDLQ)
	insEvStmt := tx.StmtContext(ctx, p.stmtInsertEvent)

	for _, it := range items {
		ev := it.Event
		if ev == nil {
			continue
		}
		if p.faults.MidBatchConstraintAtEventID != "" && ev.EventID == p.faults.MidBatchConstraintAtEventID {
			if _, cErr := tx.ExecContext(ctx, `INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('', '', -1, '', '', 'INVALID')`); cErr != nil {
				return 0, 0, false, fmt.Errorf("injected mid-batch constraint failure on %s: %w", ev.EventID, cErr)
			}
		}

		var existingSeq int64
		var existingPayload string
		if sErr := tx.QueryRowContext(ctx, `SELECT seq_no, payload FROM events WHERE event_id = ?`, ev.EventID).Scan(&existingSeq, &existingPayload); sErr == nil {
			if err := verifyIdempotentEventMatch(ev, p.deviceID, curStreamGen, existingSeq, existingPayload, "exists in events"); err != nil {
				return 0, 0, false, err
			}
			if outSeq != nil && existingSeq > 0 {
				outSeq[ev.EventID] = existingSeq
			}
			continue
		} else if !errors.Is(sErr, sql.ErrNoRows) {
			return 0, 0, false, sErr
		}
		var dummy string
		if sErr := dupDLQStmt.QueryRowContext(ctx, ev.EventID).Scan(&dummy); sErr == nil {
			return 0, 0, false, fmt.Errorf("DUPLICATE_IN_DLQ: event %s already failed permanently", ev.EventID)
		} else if !errors.Is(sErr, sql.ErrNoRows) {
			return 0, 0, false, sErr
		}

		seq := nextSeq
		nextSeq++
		payload, sev, scannable, pErr := prepareEventPayload(ev, p.deviceID, curStreamGen, seq)
		if pErr != nil {
			return 0, 0, false, pErr
		}
		if _, err := insEvStmt.ExecContext(ctx, ev.EventID, p.deviceID, curStreamGen, seq, sev, payload); err != nil {
			return 0, 0, false, fmt.Errorf("insert event %s: %w", ev.EventID, err)
		}
		evN++
		if outSeq != nil {
			outSeq[ev.EventID] = seq
		}
		disp := storage.SequenceDispositionPendingScan
		if !scannable {
			disp = storage.SequenceDispositionNonScannable
		}
		seqEntries = append(seqEntries, sequenceStateEntry{
			SeqNo:       seq,
			TenantID:    ev.TenantID,
			EventID:     ev.EventID,
			Disposition: disp,
		})

		for _, f := range it.Findings {
			if f == nil {
				continue
			}
			if sErr := dupEvStmt.QueryRowContext(ctx, f.EventID).Scan(&dummy); sErr == nil {
				continue
			} else if !errors.Is(sErr, sql.ErrNoRows) {
				return 0, 0, false, sErr
			}
			fSeq := nextSeq
			nextSeq++
			fCopy := *f
			fCopy.DeviceID = p.deviceID
			fCopy.StreamGenerationID = curStreamGen
			fCopy.SeqNo = fSeq
			fPayload, fSev, _, fpErr := prepareEventPayload(&fCopy, p.deviceID, curStreamGen, fSeq)
			if fpErr != nil {
				return 0, 0, false, fpErr
			}
			if _, err := insEvStmt.ExecContext(ctx, fCopy.EventID, p.deviceID, curStreamGen, fSeq, fSev, fPayload); err != nil {
				return 0, 0, false, fmt.Errorf("insert finding %s: %w", fCopy.EventID, err)
			}
			satNow, idxErr := indexFindingEvidenceBatchTx(ctx, tx, &fCopy)
			if idxErr != nil {
				return 0, 0, false, idxErr
			}
			if satNow {
				evRefsSat = true
			}
			fN++
			seqEntries = append(seqEntries, sequenceStateEntry{
				SeqNo:       fSeq,
				TenantID:    fCopy.TenantID,
				EventID:     fCopy.EventID,
				Disposition: storage.SequenceDispositionNonScannable,
			})
		}
	}

	if nextSeq > baseSeq {
		if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET next_seq_no = ? WHERE id = 1`, nextSeq); err != nil {
			return 0, 0, false, fmt.Errorf("advance next_seq_no: %w", err)
		}
		if err := commitSequenceBatchTx(ctx, tx, p.deviceID, curStreamGen, seqEntries); err != nil {
			return 0, 0, false, err
		}
	}
	return evN, fN, evRefsSat, nil
}

func (p *ProtoStore) execCoordinatedAtomicBatchTx(ctx context.Context, tx *sql.Tx, items []BatchItem) (evN, fN, stN, remN, ackN uint64, txSigs []health.Signal, err error) {
	var baseSeq int64
	var curStreamGen string
	if err := tx.QueryRowContext(ctx, `SELECT next_seq_no, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1`).Scan(&baseSeq, &curStreamGen); err != nil {
		return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("read next_seq_no: %w", err)
	}
	if curStreamGen == "" {
		curStreamGen = p.streamGenID
	}
	nextSeq := baseSeq
	seqEntries := make([]sequenceStateEntry, 0, len(items))

	dupEvStmt := tx.StmtContext(ctx, p.stmtDupEvent)
	dupDLQStmt := tx.StmtContext(ctx, p.stmtDupDLQ)
	insEvStmt := tx.StmtContext(ctx, p.stmtInsertEvent)
	upsStatusStmt := tx.StmtContext(ctx, p.stmtUpsertScanStatus)

	for _, it := range items {
		ev := it.Event
		if ev == nil {
			continue
		}
		if p.faults.MidBatchConstraintAtEventID != "" && ev.EventID == p.faults.MidBatchConstraintAtEventID {
			if _, cErr := tx.ExecContext(ctx, `INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition) VALUES ('', '', -1, '', '', 'INVALID')`); cErr != nil {
				return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("injected mid-batch constraint failure on %s: %w", ev.EventID, cErr)
			}
		}

		var dummy string
		if sErr := dupEvStmt.QueryRowContext(ctx, ev.EventID).Scan(&dummy); sErr == nil {
			continue
		} else if !errors.Is(sErr, sql.ErrNoRows) {
			return 0, 0, 0, 0, 0, txSigs, sErr
		}
		if sErr := dupDLQStmt.QueryRowContext(ctx, ev.EventID).Scan(&dummy); sErr == nil {
			return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("DUPLICATE_IN_DLQ: event %s already failed permanently", ev.EventID)
		} else if !errors.Is(sErr, sql.ErrNoRows) {
			return 0, 0, 0, 0, 0, txSigs, sErr
		}

		seq := nextSeq
		nextSeq++
		payload, sev, scannable, pErr := prepareEventPayload(ev, p.deviceID, curStreamGen, seq)
		if pErr != nil {
			return 0, 0, 0, 0, 0, txSigs, pErr
		}
		if _, err := insEvStmt.ExecContext(ctx, ev.EventID, p.deviceID, curStreamGen, seq, sev, payload); err != nil {
			return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("insert event %s: %w", ev.EventID, err)
		}
		evN++

		for _, f := range it.Findings {
			if f == nil {
				continue
			}
			if sErr := dupEvStmt.QueryRowContext(ctx, f.EventID).Scan(&dummy); sErr == nil {
				continue
			} else if !errors.Is(sErr, sql.ErrNoRows) {
				return 0, 0, 0, 0, 0, txSigs, sErr
			}
			fSeq := nextSeq
			nextSeq++
			fCopy := *f
			fCopy.DeviceID = p.deviceID
			fCopy.StreamGenerationID = curStreamGen
			fCopy.SeqNo = fSeq
			fPayload, fSev, _, fpErr := prepareEventPayload(&fCopy, p.deviceID, curStreamGen, fSeq)
			if fpErr != nil {
				return 0, 0, 0, 0, 0, txSigs, fpErr
			}
			if _, err := insEvStmt.ExecContext(ctx, fCopy.EventID, p.deviceID, curStreamGen, fSeq, fSev, fPayload); err != nil {
				return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("insert finding %s: %w", fCopy.EventID, err)
			}
			evSat, idxErr := indexFindingEvidenceBatchTx(ctx, tx, &fCopy)
			if idxErr != nil {
				return 0, 0, 0, 0, 0, txSigs, idxErr
			}
			if evSat {
				p.metrics.incCompactedEvidenceRefs()
				txSigs = append(txSigs, evidenceRefsSatSignal("finding_index"))
			}
			fN++
			seqEntries = append(seqEntries, sequenceStateEntry{
				SeqNo:       fSeq,
				TenantID:    fCopy.TenantID,
				EventID:     fCopy.EventID,
				Disposition: storage.SequenceDispositionNonScannable,
			})
		}

		disp := storage.SequenceDispositionPendingScan
		scanStatusVal := ""
		if !scannable {
			if it.ScanStatus != nil {
				return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("non-scannable event %s cannot record detection scan status", ev.EventID)
			}
			disp = storage.SequenceDispositionNonScannable
		} else if it.ScanStatus != nil {
			rec := it.ScanStatus
			if rec.TenantID != "" && ev.TenantID != "" && rec.TenantID != ev.TenantID {
				return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("scan status tenant_id %q does not match event tenant_id %q", rec.TenantID, ev.TenantID)
			}
			statusID := deterministicStatusID(rec.TenantID, rec.SourceEventID)
			if bErr := checkScanStatusBoundsProto(rec, statusID, p.deviceID, curStreamGen, seq); bErr != nil {
				txSigs = append(txSigs, rejectedScanStatusSignal(rec, bErr))
				return 0, 0, 0, 0, 0, txSigs, bErr
			}
			if _, err := upsStatusStmt.ExecContext(ctx,
				statusID, rec.SourceEventID, rec.TenantID,
				p.deviceID, curStreamGen, seq,
				rec.Status, rec.TotalRules, rec.RulesEvaluated, rec.RulesSkipped, rec.RulesTimedOut,
				rec.FindingsCount, encodeJSONStringSlice(rec.PartialReasons), encodeJSONStringSlice(rec.Errors), rec.DurationMS,
			); err != nil {
				return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("upsert scan status %s: %w", rec.SourceEventID, err)
			}
			stN++
			disp = storage.SequenceDispositionScanned
			scanStatusVal = rec.Status
		}
		seqEntries = append(seqEntries, sequenceStateEntry{
			SeqNo:       seq,
			TenantID:    ev.TenantID,
			EventID:     ev.EventID,
			Disposition: disp,
			ScanStatus:  scanStatusVal,
		})
	}

	if len(seqEntries) > 1 {
		for i := 1; i < len(seqEntries); i++ {
			for j := i; j > 0 && seqEntries[j-1].SeqNo > seqEntries[j].SeqNo; j-- {
				seqEntries[j-1], seqEntries[j] = seqEntries[j], seqEntries[j-1]
			}
		}
	}

	if nextSeq > baseSeq {
		if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET next_seq_no = ? WHERE id = 1`, nextSeq); err != nil {
			return 0, 0, 0, 0, 0, txSigs, fmt.Errorf("advance next_seq_no: %w", err)
		}
		if err := commitSequenceBatchTx(ctx, tx, p.deviceID, curStreamGen, seqEntries); err != nil {
			return 0, 0, 0, 0, 0, txSigs, err
		}
	}
	return evN, fN, stN, 0, 0, txSigs, nil
}

func (p *ProtoStore) resolveScanStatusTargetInTx(ctx context.Context, tx *sql.Tx, rec *interfaces.ScanStatusRecord) (devID, genID string, seqNo int64, err error) {
	if vErr := validatePartialScanStatusIdentityProto(rec); vErr != nil {
		return "", "", 0, vErr
	}
	var found bool
	var authDev, authGen, authTenant, authCat, authDisp string
	var authSeq int64

	qErr := tx.QueryRowContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no, tenant_id, disposition
		FROM detection_sequence_states WHERE source_event_id = ? LIMIT 1
	`, rec.SourceEventID).Scan(&authDev, &authGen, &authSeq, &authTenant, &authDisp)
	if qErr == nil {
		found = true
	} else if !errors.Is(qErr, sql.ErrNoRows) {
		return "", "", 0, qErr
	}

	for _, tbl := range []string{"events", "dead_letter_queue"} {
		var rowDev, rowGen, rowPayload string
		var rowSeq int64
		rowErr := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT device_id, COALESCE(stream_generation_id,''), seq_no, payload FROM %s WHERE event_id = ? LIMIT 1`, tbl), rec.SourceEventID).
			Scan(&rowDev, &rowGen, &rowSeq, &rowPayload)
		if rowErr == nil {
			tID, _, cat, _ := parsePayloadMeta(rowPayload)
			if !found {
				found = true
				authDev, authGen, authSeq, authTenant, authCat = rowDev, rowGen, rowSeq, tID, cat
			} else {
				if authTenant == "" {
					authTenant = tID
				}
				if authCat == "" {
					authCat = cat
				}
			}
			break
		} else if !errors.Is(rowErr, sql.ErrNoRows) {
			return "", "", 0, rowErr
		}
	}

	if found {
		if authTenant != "" && rec.TenantID != authTenant {
			return "", "", 0, fmt.Errorf("scan status tenant_id %q does not match event tenant_id %q", rec.TenantID, authTenant)
		}
		if rec.DeviceID != "" && authDev != "" && rec.DeviceID != authDev {
			return "", "", 0, fmt.Errorf("scan status device_id %q does not match event device_id %q", rec.DeviceID, authDev)
		}
		if rec.StreamGenerationID != "" && authGen != "" && !strings.EqualFold(rec.StreamGenerationID, authGen) {
			return "", "", 0, fmt.Errorf("scan status stream_generation_id %q does not match event stream_generation_id %q", rec.StreamGenerationID, authGen)
		}
		if rec.SeqNo > 0 && authSeq > 0 && rec.SeqNo != authSeq {
			return "", "", 0, fmt.Errorf("scan status seq_no %d does not match event seq_no %d", rec.SeqNo, authSeq)
		}
		if authDisp == storage.SequenceDispositionNonScannable || (authCat != "" && !events.IsLocallyScannableCategory(authCat)) {
			return "", "", 0, fmt.Errorf("non-scannable event %s cannot record detection scan status", rec.SourceEventID)
		}
		return authDev, authGen, authSeq, nil
	}

	devID = rec.DeviceID
	if devID == "" {
		devID = p.deviceID
	}
	genID = rec.StreamGenerationID
	if genID == "" {
		genID = p.streamGenID
	}
	if rec.SeqNo <= 0 {
		return "", "", 0, fmt.Errorf("scan status %s missing positive source seq_no", rec.SourceEventID)
	}
	return devID, genID, rec.SeqNo, nil
}

func (p *ProtoStore) execScanStatusesOnlyTx(ctx context.Context, tx *sql.Tx, recs []*interfaces.ScanStatusRecord) (uint64, []health.Signal, error) {
	upsStmt := tx.StmtContext(ctx, p.stmtUpsertScanStatus)
	var stN uint64
	var sigs []health.Signal
	affectedStreams := make(map[string]struct{})

	for _, rec := range recs {
		if rec == nil || rec.SourceEventID == "" {
			return 0, sigs, fmt.Errorf("scan status record and source_event_id are required")
		}
		devID, genID, seqNo, rErr := p.resolveScanStatusTargetInTx(ctx, tx, rec)
		if rErr != nil {
			return 0, sigs, rErr
		}
		statusID := deterministicStatusID(rec.TenantID, rec.SourceEventID)
		if bErr := checkScanStatusBoundsProto(rec, statusID, devID, genID, seqNo); bErr != nil {
			sigs = append(sigs, rejectedScanStatusSignal(rec, bErr))
			return 0, sigs, bErr
		}

		// Preserve unchanged payload idempotency + transport reset semantics matching sqlite.go:1209-1250!
		if _, err := upsStmt.ExecContext(ctx,
			statusID, rec.SourceEventID, rec.TenantID,
			devID, genID, seqNo,
			rec.Status, rec.TotalRules, rec.RulesEvaluated, rec.RulesSkipped, rec.RulesTimedOut,
			rec.FindingsCount, encodeJSONStringSlice(rec.PartialReasons), encodeJSONStringSlice(rec.Errors), rec.DurationMS,
		); err != nil {
			return 0, sigs, fmt.Errorf("upsert standalone scan status %s: %w", rec.SourceEventID, err)
		}
		stN++

		res, err := tx.ExecContext(ctx, `
			UPDATE detection_sequence_states
			SET disposition = ?, scan_status = ?, updated_at = CURRENT_TIMESTAMP
			WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
			  AND source_event_id = ? AND (tenant_id = ? OR ? = '')
			  AND disposition IN ('PENDING_SCAN', 'SCANNED', 'PRUNED_UNSCANNED', 'LEGACY_UNRESOLVED')
		`, storage.SequenceDispositionScanned, rec.Status, devID, genID, seqNo, rec.SourceEventID, rec.TenantID, rec.TenantID)
		if err != nil {
			return 0, sigs, err
		}
		if aff, _ := res.RowsAffected(); aff == 0 {
			var curDisp string
			_ = tx.QueryRowContext(ctx, `
				SELECT disposition FROM detection_sequence_states
				WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
			`, devID, genID, seqNo).Scan(&curDisp)
			if curDisp == "" {
				var curW int64
				_ = tx.QueryRowContext(ctx, `
					SELECT contiguous_prefix_seq FROM detection_status_watermarks
					WHERE device_id = ? AND stream_generation_id = ?
				`, devID, genID).Scan(&curW)
				if seqNo > curW {
					if _, insErr := tx.ExecContext(ctx, `
						INSERT OR IGNORE INTO detection_sequence_states (
							device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status
						) VALUES (?, ?, ?, ?, ?, ?, ?)
					`, devID, genID, seqNo, rec.TenantID, rec.SourceEventID, storage.SequenceDispositionScanned, rec.Status); insErr != nil {
						return 0, sigs, insErr
					}
				}
			}
		}
		affectedStreams[devID+"|"+genID] = struct{}{}
	}

	for key := range affectedStreams {
		parts := strings.SplitN(key, "|", 2)
		if err := advanceWatermarkContiguousTx(ctx, tx, parts[0], parts[1]); err != nil {
			return 0, sigs, err
		}
	}
	return stN, sigs, nil
}

func (p *ProtoStore) execDeleteEventsInTx(ctx context.Context, tx *sql.Tx, eventIDs []string) (int64, bool, error) {
	if len(eventIDs) == 0 {
		return 0, false, nil
	}
	var hasRefs int
	_ = tx.QueryRowContext(ctx, `SELECT 1 FROM finding_evidence_refs LIMIT 1`).Scan(&hasRefs)

	selStmt := tx.StmtContext(ctx, p.stmtSelectEventPayload)
	delStmt := tx.StmtContext(ctx, p.stmtDeleteEvent)

	var removed int64
	var anySat bool
	for _, id := range eventIDs {
		if id == "" {
			continue
		}
		if hasRefs == 0 {
			res, err := delStmt.ExecContext(ctx, id)
			if err != nil {
				return 0, false, err
			}
			aff, _ := res.RowsAffected()
			removed += aff
			continue
		}
		var payload string
		err := selStmt.QueryRowContext(ctx, id).Scan(&payload)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, false, err
		}
		tenantID, _, cat, _ := parsePayloadMeta(payload)
		isFinding := cat == "detection/finding"
		res, delErr := delStmt.ExecContext(ctx, id)
		if delErr != nil {
			return 0, false, delErr
		}
		aff, _ := res.RowsAffected()
		removed += aff

		if _, err := tx.ExecContext(ctx, `
			UPDATE finding_evidence_refs
			SET evidence_state = ?, loss_reason = '', updated_at = CURRENT_TIMESTAMP
			WHERE source_event_id = ? AND evidence_state = ? AND (tenant_id = ? OR ? = '')
		`, storage.EvidenceStateForwardedAcked, id, storage.EvidenceStateActive, tenantID, tenantID); err != nil {
			return 0, false, err
		}
		if isFinding {
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM finding_evidence_refs
				WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
				  AND evidence_state IN (?, ?, ?, ?)
			`, id, tenantID, tenantID,
				storage.EvidenceStateActive, storage.EvidenceStateForwardedAcked,
				storage.EvidenceStateSourceMissing, storage.EvidenceStateTenantMismatch); err != nil {
				return 0, false, err
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE finding_evidence_refs
				SET evidence_state = ?, updated_at = CURRENT_TIMESTAMP
				WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
				  AND evidence_state IN (?, ?)
			`, storage.EvidenceStateAckedAfterLoss, id, tenantID, tenantID,
				storage.EvidenceStatePrunedUnexported, storage.EvidenceStateSourceInDLQ); err != nil {
				return 0, false, err
			}
		}
		satNow, cErr := compactEvidenceRefsBatchTx(ctx, tx)
		if cErr != nil {
			return 0, false, fmt.Errorf("bound finding evidence refs on RemoveEvent: %w", cErr)
		}
		if satNow {
			anySat = true
		}
	}
	return removed, anySat, nil
}

// execAckScanStatusesTx implements production AckScanStatusBatch integrity inside a shared tx:
// canonical PayloadSHA256 verification, conflict/terminal guard, and strict tenant+device scoping.
func (p *ProtoStore) execAckScanStatusesTx(ctx context.Context, tx *sql.Tx, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget) (uint64, error) {
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return 0, fmt.Errorf("tenant_id and device_id are required for ACK batch")
	}
	var ackN uint64
	for _, tgt := range acked {
		sid := strings.TrimSpace(tgt.StatusID)
		if sid == "" {
			continue
		}
		state, found, qErr := loadScanStatusTransportStateProtoTx(ctx, tx, sid, tenantID, deviceID)
		if qErr != nil {
			return 0, qErr
		}
		if !found || state.conflicted || state.acked || state.transportState == interfaces.ScanStatusTransportStateConflict {
			continue
		}
		if tgt.PayloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, tgt.PayloadSHA256) {
			// Concurrent local mutation occurred after network transmission: never mark mutated payload ACKED!
			continue
		}
		res, aErr := tx.ExecContext(ctx, `
			UPDATE detection_scan_status
			SET status_acked = 1,
			    status_acked_at = COALESCE(status_acked_at, CURRENT_TIMESTAMP),
			    transport_state = 'ACKED',
			    next_transport_attempt_at = NULL,
			    last_transport_error = ''
			WHERE status_id = ? AND tenant_id = ? AND device_id = ? AND status_acked = 0
		`, sid, tenantID, deviceID)
		if aErr != nil {
			return 0, fmt.Errorf("mark scan status ACKed (%s): %w", sid, aErr)
		}
		aff, _ := res.RowsAffected()
		ackN += uint64(aff)
	}
	return ackN, nil
}

func (p *ProtoStore) execMarkScanStatusFailedTx(ctx context.Context, tx *sql.Tx, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) error {
	errMsg := ""
	if sendErr != nil {
		errMsg = clampRunes(sendErr.Error(), maxLossReasonRunes)
	}
	now := p.getClock().UTC()
	for _, tgt := range targets {
		sid := strings.TrimSpace(tgt.StatusID)
		if sid == "" {
			continue
		}
		state, found, qErr := loadScanStatusTransportStateProtoTx(ctx, tx, sid, tenantID, "")
		if qErr != nil {
			return qErr
		}
		if !found || state.acked || state.conflicted ||
			state.transportState == interfaces.ScanStatusTransportStateAcked ||
			state.transportState == interfaces.ScanStatusTransportStateConflict ||
			state.transportState == interfaces.ScanStatusTransportStateRetryExhausted ||
			state.transportState == interfaces.ScanStatusTransportStatePermanentOversized ||
			state.transportState == interfaces.ScanStatusTransportStatePermanentRejected {
			continue
		}
		if tgt.PayloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, tgt.PayloadSHA256) {
			continue
		}
		attemptCount := state.attemptCount + 1
		if attemptCount >= 20 {
			exhaustMsg := clampRunes(fmt.Sprintf("RETRY_EXHAUSTED after %d attempts: %s", attemptCount, errMsg), maxLossReasonRunes)
			if _, err := tx.ExecContext(ctx, `
				UPDATE detection_scan_status
				SET transport_attempt_count = ?, next_transport_attempt_at = NULL, transport_state = 'RETRY_EXHAUSTED', last_transport_error = ?
				WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
			`, attemptCount, exhaustMsg, sid, tenantID); err != nil {
				return err
			}
			continue
		}
		backoff := int64(5 * (1 << attemptCount))
		if backoff > 3600 {
			backoff = 3600
		}
		if retryAfter > 0 {
			backoff = int64(retryAfter)
			if backoff > 86400 {
				backoff = 86400
			}
		}
		nextAt := now.Add(time.Duration(backoff) * time.Second).UTC().Format("2006-01-02 15:04:05")
		if _, err := tx.ExecContext(ctx, `
			UPDATE detection_scan_status
			SET transport_attempt_count = ?, next_transport_attempt_at = ?, transport_state = 'RETRY_WAIT', last_transport_error = ?
			WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
		`, attemptCount, nextAt, errMsg, sid, tenantID); err != nil {
			return err
		}
	}
	return nil
}

func (p *ProtoStore) execMoveToDLQTx(ctx context.Context, tx *sql.Tx, item *dlqItem) (bool, error) {
	if item == nil || item.Event == nil {
		return false, nil
	}
	ev := item.Event
	payloadBytes, err := ev.Serialize()
	if err != nil {
		return false, fmt.Errorf("serialize DLQ event %s: %w", ev.EventID, err)
	}
	payload := string(payloadBytes)
	devID := ev.DeviceID
	genID := ev.StreamGenerationID
	if devID == "" || genID == "" {
		var colDev, colGen string
		if qErr := tx.QueryRowContext(ctx, `SELECT device_id, COALESCE(stream_generation_id, '') FROM events WHERE event_id = ?`, ev.EventID).Scan(&colDev, &colGen); qErr == nil {
			if devID == "" {
				devID = colDev
			}
			if genID == "" {
				genID = colGen
			}
		}
	}
	if devID == "" {
		devID = p.deviceID
	}
	if genID == "" {
		genID = p.streamGenID
	}

	var existingPayload string
	qErr := tx.QueryRowContext(ctx, `SELECT payload FROM dead_letter_queue WHERE event_id = ?`, ev.EventID).Scan(&existingPayload)
	if qErr == nil {
		if existingPayload != payload {
			return false, fmt.Errorf("integrity error: event_id %s already in DLQ with different payload", ev.EventID)
		}
	} else if errors.Is(qErr, sql.ErrNoRows) {
		if _, insErr := tx.ExecContext(ctx, `
			INSERT INTO dead_letter_queue (event_id, device_id, stream_generation_id, seq_no, payload, failure_type, failure_reason, first_seen)
			VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, ev.EventID, devID, genID, ev.SeqNo, payload, item.Type, item.Reason); insErr != nil {
			return false, insErr
		}
	} else {
		return false, qErr
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM events WHERE event_id = ?`, ev.EventID); err != nil {
		return false, err
	}

	tenantID, _, cat, _ := parsePayloadMeta(payload)
	if tenantID == "" {
		tenantID = ev.TenantID
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE finding_evidence_refs
		SET evidence_state = ?, loss_reason = 'source_in_dlq', updated_at = CURRENT_TIMESTAMP
		WHERE source_event_id = ? AND evidence_state = ? AND (tenant_id = ? OR ? = '')
	`, storage.EvidenceStateSourceInDLQ, ev.EventID, storage.EvidenceStateActive, tenantID, tenantID); err != nil {
		return false, err
	}
	if cat == "detection/finding" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE finding_evidence_refs
			SET evidence_state = ?, loss_reason = 'finding_in_dlq', updated_at = CURRENT_TIMESTAMP
			WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
			  AND evidence_state IN (?, ?, ?, ?)
		`, storage.EvidenceStateFindingInDLQ, ev.EventID, tenantID, tenantID,
			storage.EvidenceStateActive, storage.EvidenceStateForwardedAcked,
			storage.EvidenceStateSourceMissing, storage.EvidenceStateSourceInDLQ); err != nil {
			return false, err
		}
	}
	return compactEvidenceRefsBatchTx(ctx, tx)
}

func (p *ProtoStore) submitOp(ctx context.Context, op *writeOp) error {
	if p.closing.Load() || p.closed.Load() {
		return p.wrapPreCommit(ErrStoreClosing)
	}
	op.state.Store(opStateQueued)
	select {
	case p.writerCh <- op:
		return nil
	case <-ctx.Done():
		op.state.Store(opStateAbortedBeforePickup)
		return p.wrapPreCommit(ctx.Err())
	case <-p.writerStopCh:
		op.state.Store(opStateAbortedBeforePickup)
		return p.wrapPreCommit(ErrStoreClosing)
	}
}

// awaitOp distinguishes pre-pickup context cancellation (ErrStoreFailedBeforeCommit) from
// in-flight / mid-commit timeout (ErrStoreUncertain) so recoverable events are never silently dropped.
func (p *ProtoStore) awaitOp(ctx context.Context, op *writeOp) error {
	select {
	case err := <-op.done:
		return err
	case <-ctx.Done():
		// Give writerLoop a bounded grace window to deliver the synchronous commit result if already active.
		select {
		case err := <-op.done:
			return err
		case <-time.After(150 * time.Millisecond):
			if op.state.CompareAndSwap(opStateQueued, opStateAbortedBeforePickup) {
				return p.wrapPreCommit(ctx.Err())
			}
			return p.wrapUncertain(fmt.Errorf("writer transaction in flight when caller context canceled: %w", ctx.Err()))
		}
	}
}

func (p *ProtoStore) writerLoop() {
	defer p.writerWg.Done()

	maxOps := p.cfg.MaxBatchSize
	if maxOps <= 0 {
		maxOps = 64
	}
	linger := p.cfg.WriterLinger
	if linger <= 0 {
		linger = 15 * time.Millisecond
	}

	drainQueued := func(first *writeOp) []*writeOp {
		batch := make([]*writeOp, 0, maxOps)
		batch = append(batch, first)
		countItems := opItemCount(first)
		immediate := first.immediate || countItems >= maxOps

		if !immediate {
			timer := time.NewTimer(linger)
		collect:
			for countItems < maxOps {
				select {
				case nextOp := <-p.writerCh:
					batch = append(batch, nextOp)
					countItems += opItemCount(nextOp)
					if nextOp.immediate || countItems >= maxOps {
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						break collect
					}
				case <-p.writerStopCh:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					break collect
				case <-timer.C:
					break collect
				}
			}
		}

		for countItems < maxOps {
			select {
			case nextOp := <-p.writerCh:
				batch = append(batch, nextOp)
				countItems += opItemCount(nextOp)
			default:
				return batch
			}
		}
		return batch
	}

	for {
		select {
		case first := <-p.writerCh:
			batch := drainQueued(first)
			p.executeWriterBatch(batch)
		case <-p.writerStopCh:
			for {
				select {
				case first := <-p.writerCh:
					batch := []*writeOp{first}
					countItems := opItemCount(first)
					for countItems < maxOps {
						select {
						case nextOp := <-p.writerCh:
							batch = append(batch, nextOp)
							countItems += opItemCount(nextOp)
						default:
							goto flushNow
						}
					}
				flushNow:
					p.executeWriterBatch(batch)
				default:
					return
				}
			}
		}
	}
}

func opItemCount(op *writeOp) int {
	switch op.kind {
	case opIngestBatch:
		if len(op.items) > 0 {
			return len(op.items)
		}
		return 1
	case opStoreScanStatuses:
		if len(op.statuses) > 0 {
			return len(op.statuses)
		}
		return 1
	case opRemoveEvents:
		if len(op.removeIDs) > 0 {
			return len(op.removeIDs)
		}
		return 1
	case opAckScanStatuses:
		if len(op.ackTargets) > 0 {
			return len(op.ackTargets)
		}
		return 1
	default:
		return 1
	}
}

func (p *ProtoStore) executeWriterBatch(batch []*writeOp) {
	now := time.Now()
	qDepth := int64(len(p.writerCh) + len(batch))
	for _, op := range batch {
		p.metrics.recordQueueWait(qDepth, now.Sub(op.enqueuedAt))
	}

	// Atomically claim queued ops and short-circuit any ops canceled before pickup.
	var activeBatch []*writeOp
	preCancelled := make(map[*writeOp]error)
	for _, op := range batch {
		if !op.state.CompareAndSwap(opStateQueued, opStatePickedUp) {
			preCancelled[op] = p.wrapPreCommit(context.Canceled)
			continue
		}
		if op.kind != opFlushBarrier && op.ctx != nil && op.ctx.Err() != nil {
			op.state.Store(opStateAbortedBeforePickup)
			preCancelled[op] = p.wrapPreCommit(op.ctx.Err())
			continue
		}
		activeBatch = append(activeBatch, op)
	}
	for op, cErr := range preCancelled {
		op.done <- cErr
	}
	if len(activeBatch) == 0 {
		return
	}

	// Enforce hard quota admissions across all write candidates before opening SQLite write tx.
	var sigs []health.Signal
	defer func() { p.dispatchSignals(sigs) }()

	type candOwner struct {
		op *writeOp
	}
	var cands []quotaCandidate
	var owners []candOwner
	for _, op := range activeBatch {
		switch op.kind {
		case opIngestBatch:
			for _, it := range op.items {
				cands = append(cands, estimateBatchItemBytes(it))
				owners = append(owners, candOwner{op: op})
			}
		case opStoreScanStatuses:
			for _, st := range op.statuses {
				cands = append(cands, estimateScanStatusCandidate(st))
				owners = append(owners, candOwner{op: op})
			}
		}
	}

	if len(cands) > 0 {
		rejectedIdx, _, qSigs, qErr := p.enforceQuotaAdmissions(context.Background(), cands, false)
		sigs = append(sigs, qSigs...)
		if qErr != nil {
			for _, op := range activeBatch {
				op.state.Store(opStateFinished)
				if op.kind == opFlushBarrier {
					op.done <- nil
				} else {
					op.done <- qErr
				}
			}
			return
		}
		if len(rejectedIdx) > 0 {
			opRejectedErr := make(map[*writeOp]error)
			for idx, rErr := range rejectedIdx {
				owner := owners[idx].op
				if _, seen := opRejectedErr[owner]; !seen {
					opRejectedErr[owner] = rErr
				}
			}
			var remaining []*writeOp
			for _, op := range activeBatch {
				if rErr, bad := opRejectedErr[op]; bad {
					op.state.Store(opStateFinished)
					op.done <- rErr
					continue
				}
				remaining = append(remaining, op)
			}
			activeBatch = remaining
			if len(activeBatch) == 0 {
				return
			}
		}
	}

	// Fast-path: single serializable group commit covering all admitted queued write ops.
	txSigs, err := p.runGroupCommitTx(activeBatch)
	sigs = append(sigs, txSigs...)
	if err == nil {
		for _, op := range activeBatch {
			op.state.Store(opStateFinished)
			op.done <- nil
		}
		return
	}

	// Systemic disk-full, I/O error, or outer tx uncertainty applies directly across non-splittable ops;
	// Wait: if outer tx.Commit() or AfterCommitBeforeAck failed, DO NOT retry via SAVEPOINTs because tx might have committed!
	if errors.Is(err, ErrSimulatedDiskFull) || errors.Is(err, ErrSimulatedIOError) || errors.Is(err, storage.ErrStoreUncertain) ||
		(len(activeBatch) == 1 && len(activeBatch[0].items) <= 1 && len(activeBatch[0].statuses) <= 1 && len(activeBatch[0].removeIDs) <= 1 && len(activeBatch[0].ackTargets) <= 1) {
		for _, op := range activeBatch {
			op.state.Store(opStateFinished)
			op.done <- err
		}
		return
	}

	// Partial failure isolation fallback using SQLite SAVEPOINT per individual unit with dependency propagation!
	p.metrics.incSavepointFallback()
	expanded := expandBatchForIsolation(activeBatch)
	opErrs, spSigs := p.runIsolatedSavepointTx(expanded)
	sigs = append(sigs, spSigs...)

	errByOriginal := make(map[*writeOp]error, len(activeBatch))
	for i, sub := range expanded {
		if opErrs[i] != nil {
			if prev, exists := errByOriginal[sub.parent]; !exists || errors.Is(opErrs[i], storage.ErrStoreUncertain) && !errors.Is(prev, storage.ErrStoreUncertain) {
				errByOriginal[sub.parent] = opErrs[i]
			}
		}
	}
	for _, op := range activeBatch {
		op.state.Store(opStateFinished)
		op.done <- errByOriginal[op]
	}
}

type isolatedUnit struct {
	parent *writeOp
	unit   *writeOp
}

func expandBatchForIsolation(batch []*writeOp) []isolatedUnit {
	var out []isolatedUnit
	for _, op := range batch {
		switch {
		case op.kind == opIngestBatch && len(op.items) > 1:
			for _, it := range op.items {
				out = append(out, isolatedUnit{
					parent: op,
					unit:   &writeOp{kind: opIngestBatch, ctx: op.ctx, items: []BatchItem{it}},
				})
			}
		case op.kind == opStoreScanStatuses && len(op.statuses) > 1:
			for _, st := range op.statuses {
				out = append(out, isolatedUnit{
					parent: op,
					unit:   &writeOp{kind: opStoreScanStatuses, ctx: op.ctx, statuses: []*interfaces.ScanStatusRecord{st}},
				})
			}
		case op.kind == opRemoveEvents && len(op.removeIDs) > 1:
			for _, id := range op.removeIDs {
				out = append(out, isolatedUnit{
					parent: op,
					unit:   &writeOp{kind: opRemoveEvents, ctx: op.ctx, removeIDs: []string{id}},
				})
			}
		case op.kind == opAckScanStatuses && len(op.ackTargets) > 1:
			for _, tgt := range op.ackTargets {
				out = append(out, isolatedUnit{
					parent: op,
					unit:   &writeOp{kind: opAckScanStatuses, ctx: op.ctx, ackTenant: op.ackTenant, ackDevice: op.ackDevice, ackTargets: []interfaces.ScanStatusAckTarget{tgt}},
				})
			}
		default:
			out = append(out, isolatedUnit{parent: op, unit: op})
		}
	}
	return out
}

func (p *ProtoStore) runGroupCommitTx(batch []*writeOp) ([]health.Signal, error) {
	ctx := context.Background()
	coalesced := len(batch) > 1
	var sigs []health.Signal
	err := p.runTx(ctx, coalesced, func(tx *sql.Tx) (evN, fN, stN, remN, ackN uint64, err error) {
		for _, op := range batch {
			e, f, s, r, a, opSigs, opErr := p.applyOpInTx(ctx, tx, op)
			sigs = append(sigs, opSigs...)
			if opErr != nil {
				return 0, 0, 0, 0, 0, opErr
			}
			evN += e
			fN += f
			stN += s
			remN += r
			ackN += a
		}
		return evN, fN, stN, remN, ackN, nil
	})
	if err != nil {
		// Retain only non-commit-dependent rejection signals (e.g. scan status oversized); drop post-commit signals on rollback.
		var kept []health.Signal
		for _, s := range sigs {
			if s.Type == health.SignalTypeStorageRejected {
				kept = append(kept, s)
			}
		}
		return kept, err
	}
	return sigs, nil
}

func (p *ProtoStore) unitPrerequisiteFailure(ctx context.Context, tx *sql.Tx, unit *writeOp, failedEvents, failedStatuses map[string]error) error {
	switch unit.kind {
	case opIngestBatch:
		for _, it := range unit.items {
			if it.Event != nil && failedEvents[it.Event.EventID] != nil {
				return fmt.Errorf("%w: prerequisite event %s failed in same batch (%v)", storage.ErrStoreFailedBeforeCommit, it.Event.EventID, failedEvents[it.Event.EventID])
			}
			for _, f := range it.Findings {
				for _, evID := range extractEvidenceIDs(f) {
					if failedEvents[evID] != nil {
						return fmt.Errorf("%w: prerequisite evidence event %s failed in same batch (%v)", storage.ErrStoreFailedBeforeCommit, evID, failedEvents[evID])
					}
				}
			}
			if it.ScanStatus != nil {
				if failedEvents[it.ScanStatus.SourceEventID] != nil {
					return fmt.Errorf("%w: prerequisite source event %s failed in same batch (%v)", storage.ErrStoreFailedBeforeCommit, it.ScanStatus.SourceEventID, failedEvents[it.ScanStatus.SourceEventID])
				}
				sid := deterministicStatusID(it.ScanStatus.TenantID, it.ScanStatus.SourceEventID)
				if failedStatuses[sid] != nil {
					return fmt.Errorf("%w: prerequisite scan status %s failed in same batch (%v)", storage.ErrStoreFailedBeforeCommit, sid, failedStatuses[sid])
				}
			}
		}
	case opStoreScanStatuses:
		for _, rec := range unit.statuses {
			if rec == nil {
				continue
			}
			if failedEvents[rec.SourceEventID] != nil {
				return fmt.Errorf("%w: prerequisite source event %s failed before StoreScanStatus (%v)", storage.ErrStoreFailedBeforeCommit, rec.SourceEventID, failedEvents[rec.SourceEventID])
			}
		}
	case opRemoveEvents:
		for _, id := range unit.removeIDs {
			if failedEvents[id] != nil {
				return fmt.Errorf("%w: prerequisite event %s failed before RemoveEvent (%v)", storage.ErrStoreFailedBeforeCommit, id, failedEvents[id])
			}
		}
	case opAckScanStatuses:
		for _, tgt := range unit.ackTargets {
			sid := strings.TrimSpace(tgt.StatusID)
			if sid == "" {
				continue
			}
			if failedStatuses[sid] != nil {
				return fmt.Errorf("%w: prerequisite scan status %s failed before AckScanStatus (%v)", storage.ErrStoreFailedBeforeCommit, sid, failedStatuses[sid])
			}
			var srcEvID string
			if tx.QueryRowContext(ctx, `SELECT source_event_id FROM detection_scan_status WHERE status_id = ?`, sid).Scan(&srcEvID) == nil && srcEvID != "" {
				if failedEvents[srcEvID] != nil {
					return fmt.Errorf("%w: prerequisite source event %s failed before AckScanStatus (%v)", storage.ErrStoreFailedBeforeCommit, srcEvID, failedEvents[srcEvID])
				}
			}
		}
	case opMoveToDLQ:
		if unit.dlq != nil && unit.dlq.Event != nil && failedEvents[unit.dlq.Event.EventID] != nil {
			return fmt.Errorf("%w: prerequisite event %s failed before MoveToDLQ (%v)", storage.ErrStoreFailedBeforeCommit, unit.dlq.Event.EventID, failedEvents[unit.dlq.Event.EventID])
		}
	}
	return nil
}

func recordUnitFailureDeps(unit *writeOp, err error, failedEvents, failedStatuses map[string]error) {
	switch unit.kind {
	case opIngestBatch:
		for _, it := range unit.items {
			if it.Event != nil && it.Event.EventID != "" {
				failedEvents[it.Event.EventID] = err
				failedStatuses[deterministicStatusID(it.Event.TenantID, it.Event.EventID)] = err
			}
			for _, f := range it.Findings {
				if f != nil && f.EventID != "" {
					failedEvents[f.EventID] = err
				}
			}
			if it.ScanStatus != nil && it.ScanStatus.SourceEventID != "" {
				failedEvents[it.ScanStatus.SourceEventID] = err
				failedStatuses[deterministicStatusID(it.ScanStatus.TenantID, it.ScanStatus.SourceEventID)] = err
			}
		}
	case opStoreScanStatuses:
		for _, rec := range unit.statuses {
			if rec != nil && rec.SourceEventID != "" {
				failedStatuses[deterministicStatusID(rec.TenantID, rec.SourceEventID)] = err
			}
		}
	case opRemoveEvents:
		for _, id := range unit.removeIDs {
			if id != "" {
				failedEvents[id] = err
			}
		}
	case opAckScanStatuses:
		for _, tgt := range unit.ackTargets {
			if tgt.StatusID != "" {
				failedStatuses[tgt.StatusID] = err
			}
		}
	case opMoveToDLQ:
		if unit.dlq != nil && unit.dlq.Event != nil && unit.dlq.Event.EventID != "" {
			failedEvents[unit.dlq.Event.EventID] = err
		}
	}
}

func (p *ProtoStore) runIsolatedSavepointTx(units []isolatedUnit) ([]error, []health.Signal) {
	errs := make([]error, len(units))
	var sigs []health.Signal
	ctx := context.Background()
	t0 := time.Now()

	tx, err := p.rawDB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		preErr := p.wrapPreCommit(fmt.Errorf("begin isolated savepoint tx: %w", err))
		for i := range errs {
			errs[i] = preErr
		}
		return errs, sigs
	}
	defer tx.Rollback()

	failedEvents := make(map[string]error)
	failedStatuses := make(map[string]error)
	var evN, fN, stN, remN, ackN uint64

	for i, u := range units {
		if u.unit.kind == opFlushBarrier {
			continue
		}
		if depErr := p.unitPrerequisiteFailure(ctx, tx, u.unit, failedEvents, failedStatuses); depErr != nil {
			errs[i] = depErr
			recordUnitFailureDeps(u.unit, depErr, failedEvents, failedStatuses)
			continue
		}

		spName := fmt.Sprintf("sp_op_%d", i)
		if _, err := tx.ExecContext(ctx, "SAVEPOINT "+spName); err != nil {
			preErr := p.wrapPreCommit(err)
			errs[i] = preErr
			recordUnitFailureDeps(u.unit, preErr, failedEvents, failedStatuses)
			continue
		}
		e, f, s, r, a, opSigs, opErr := p.applyOpInTx(ctx, tx, u.unit)
		if opErr != nil {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
			preErr := p.wrapPreCommit(opErr)
			errs[i] = preErr
			recordUnitFailureDeps(u.unit, preErr, failedEvents, failedStatuses)
			for _, sig := range opSigs {
				if sig.Type == health.SignalTypeStorageRejected {
					sigs = append(sigs, sig)
				}
			}
			continue
		}
		if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
			preErr := p.wrapPreCommit(relErr)
			errs[i] = preErr
			recordUnitFailureDeps(u.unit, preErr, failedEvents, failedStatuses)
			continue
		}
		sigs = append(sigs, opSigs...)
		evN += e
		fN += f
		stN += s
		remN += r
		ackN += a
	}

	nextCommitIdx := p.commitSeq.Add(1)
	if p.faults.BeforeTxCommit != nil {
		if fErr := p.faults.BeforeTxCommit(nextCommitIdx); fErr != nil {
			preErr := p.wrapPreCommit(fErr)
			for i := range errs {
				if errs[i] == nil {
					errs[i] = preErr
				}
			}
			return errs, sigs
		}
	}
	if p.faults.SimulateTxCommitError != nil {
		if cErr := p.faults.SimulateTxCommitError(); cErr != nil {
			uncErr := p.wrapUncertain(cErr)
			for i := range errs {
				if errs[i] == nil {
					errs[i] = uncErr
				}
			}
			return errs, sigs
		}
	}
	if err := tx.Commit(); err != nil {
		uncErr := p.wrapUncertain(fmt.Errorf("commit isolated savepoint outer tx: %w", err))
		for i := range errs {
			if errs[i] == nil {
				errs[i] = uncErr
			}
		}
		return errs, sigs
	}

	p.metrics.recordCommit(time.Since(t0), evN, fN, stN, remN, ackN, len(units) > 1)
	if p.faults.AfterCommitBeforeAck != nil {
		if aErr := p.faults.AfterCommitBeforeAck(nextCommitIdx); aErr != nil {
			uncErr := p.wrapUncertain(aErr)
			for i := range errs {
				if errs[i] == nil {
					errs[i] = uncErr
				}
			}
		}
	}
	return errs, sigs
}

func (p *ProtoStore) applyOpInTx(ctx context.Context, tx *sql.Tx, op *writeOp) (evN, fN, stN, remN, ackN uint64, sigs []health.Signal, err error) {
	switch op.kind {
	case opFlushBarrier:
		return 0, 0, 0, 0, 0, nil, nil
	case opIngestBatch:
		return p.execCoordinatedAtomicBatchTx(ctx, tx, op.items)
	case opStoreScanStatuses:
		s, opSigs, sErr := p.execScanStatusesOnlyTx(ctx, tx, op.statuses)
		return 0, 0, s, 0, 0, opSigs, sErr
	case opRemoveEvents:
		r, evSat, rErr := p.execDeleteEventsInTx(ctx, tx, op.removeIDs)
		if evSat {
			p.metrics.incCompactedEvidenceRefs()
			sigs = append(sigs, evidenceRefsSatSignal("remove_event"))
		}
		return 0, 0, 0, uint64(r), 0, sigs, rErr
	case opAckScanStatuses:
		a, aErr := p.execAckScanStatusesTx(ctx, tx, op.ackTenant, op.ackDevice, op.ackTargets)
		return 0, 0, 0, 0, a, nil, aErr
	case opMarkScanStatusFailed:
		fErr := p.execMarkScanStatusFailedTx(ctx, tx, op.ackTenant, op.ackTargets, op.failRetry, op.failErr)
		return 0, 0, 0, 0, 0, nil, fErr
	case opMoveToDLQ:
		evSat, dErr := p.execMoveToDLQTx(ctx, tx, op.dlq)
		if evSat {
			p.metrics.incCompactedEvidenceRefs()
			sigs = append(sigs, evidenceRefsSatSignal("move_to_dlq"))
		}
		return 0, 0, 0, 0, 0, sigs, dErr
	default:
		return 0, 0, 0, 0, 0, nil, fmt.Errorf("unknown write op kind %d", op.kind)
	}
}
