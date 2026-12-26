package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

type writeOpKind uint8

const (
	opStoreEvents writeOpKind = iota + 1
	opStoreScanStatuses
	opStoreDetectionBatch
	opForwarderBatch
	opRemoveEvents
	opAckScanStatusSingle
	opAckScanStatuses
	opMarkScanStatusFailed
	opMarkScanStatusConflict
	opMarkScanStatusPermanentFailure
	opRecoverScanStatuses
	opMoveToDLQ
	opCustomTx
	opMarkEventFailed
	opRecordExternalLoss
	opRecordSidecarLoss
	opRecordSidecarCorruption
	opResetStreamGeneration
	opCheckPressureRecovery
	opMaintenanceCheckpoint
	opFlushBarrier
)

const (
	opStateQueued int32 = iota
	opStateAbortedBeforePickup
	opStatePickedUp
	opStateFinished
)

type writeOpResult struct {
	err            error
	itemErrs       []error
	secondaryErrs  []error
	fwdResult      ForwarderBatchResult
	rowsAffected   int64
	oldGenID       string
	newGenID       string
	alreadyApplied bool
}

type writeOp struct {
	kind       writeOpKind
	ctx        context.Context
	enqueuedAt time.Time
	pickedAt   time.Time
	immediate  bool
	state      atomic.Int32
	done       chan writeOpResult

	// opStoreEvents / opStoreDetectionBatch
	eventsList         []*events.CanonicalEvent
	findingToStatusIdx []int

	// opStoreScanStatuses / opStoreDetectionBatch
	scanRecords []*interfaces.ScanStatusRecord

	// opForwarderBatch
	fwdBatch ForwarderMutationBatch

	// opRemoveEvents
	removeEventIDs []string

	// opAckScanStatusSingle
	statusID string

	// opAckScanStatuses / opMarkScanStatusFailed
	tenantID   string
	deviceID   string
	ackTargets []interfaces.ScanStatusAckTarget
	retryAfter int
	sendErr    error

	// opMarkScanStatusConflict / opMarkScanStatusPermanentFailure
	payloadSHA256 string
	terminalState string
	reason        string

	// opRecoverScanStatuses
	targetStates []string
	statusIDs    []string

	// opMoveToDLQ
	dlqEventID     string
	dlqDeviceID    string
	dlqStreamGenID string
	dlqSeqNo       int64
	dlqPayload     string

	// opCustomTx
	customFn         func(context.Context, *sql.Conn) error
	dlqFailureType   string
	dlqFailureReason string
	dlqSignalSource  string

	// opMarkEventFailed
	failEventID string

	// opRecordExternalLoss / opRecordSidecarLoss / opRecordSidecarCorruption
	lossBatch     []interfaces.ExternalLossRecord
	sidecarBatch  *unrecordedQueueLossSidecar
	corruptDetail string
}

type writerPreparedStmts struct {
	dupEvent            *sql.Stmt
	dupDLQ              *sql.Stmt
	insertEvent         *sql.Stmt
	upsertScanStatus    *sql.Stmt
	insertScanStatus    *sql.Stmt
	selectEventPayload  *sql.Stmt
	deleteEvent         *sql.Stmt
	selectAgentState    *sql.Stmt
	updateAgentSeq      *sql.Stmt
	insertWatermark     *sql.Stmt
	insertSeqState      *sql.Stmt
	resolveSeqTarget    *sql.Stmt
	resolveEventTarget  *sql.Stmt
	resolveDLQTarget    *sql.Stmt
	selectScanStatus    *sql.Stmt
	selectSeqDisp       *sql.Stmt
	markSeqScanned      *sql.Stmt
	loadTransportDev    *sql.Stmt
	loadTransportNoDev  *sql.Stmt
	ackScanStatus       *sql.Stmt
	markTransportFailed *sql.Stmt
}

func (p *writerPreparedStmts) close() {
	for _, st := range []*sql.Stmt{
		p.dupEvent,
		p.dupDLQ,
		p.insertEvent,
		p.upsertScanStatus,
		p.insertScanStatus,
		p.selectEventPayload,
		p.deleteEvent,
		p.selectAgentState,
		p.updateAgentSeq,
		p.insertWatermark,
		p.insertSeqState,
		p.resolveSeqTarget,
		p.resolveEventTarget,
		p.resolveDLQTarget,
		p.selectScanStatus,
		p.selectSeqDisp,
		p.markSeqScanned,
		p.loadTransportDev,
		p.loadTransportNoDev,
		p.ackScanStatus,
		p.markTransportFailed,
	} {
		if st != nil {
			_ = st.Close()
		}
	}
}

type tenantEventKey struct {
	tenantID string
	eventID  string
}

type tenantStatusKey struct {
	tenantID string
	statusID string
}

type seqBarrierKey struct {
	deviceID    string
	streamGenID string
	seqNo       int64
}

// SQLiteGroupWriter serializes production SQLite mutations through a bounded coalescing
// mailbox onto one dedicated SQLite connection using Strategy C group commits with per-op
// SAVEPOINT isolation and owner-approved Decisions A-H.
type SQLiteGroupWriter struct {
	s   *SQLiteStorage
	cfg GroupWriterConfig

	conn  *sql.Conn
	stmts writerPreparedStmts

	pendingSeqMu       sync.Mutex
	pendingSeqBarriers map[seqBarrierKey]chan struct{}

	submitMu        sync.RWMutex
	closing         atomic.Bool
	rollbackClosing atomic.Bool
	closed          atomic.Bool
	drainExpired    atomic.Bool
	stopOnce        sync.Once
	closeOnce       sync.Once
	stopCh          chan struct{}
	doneCh          chan struct{}
	ch              chan *writeOp

	// Owned exclusively by writerLoop (never touches s.mu):
	opsSinceQuota                    int
	lastQuotaDegraded                bool
	pendingTxAttr                    WriteOpAttribution
	lastStatDBBytes                  int64
	lastStatWALBytes                 int64
	hasStatBaseline                  bool
	experimentalCompactSeqRanges     atomic.Bool
	experimentalGroupScanRangeWrites atomic.Bool

	diagMu                sync.Mutex
	maxObservedQueueDepth int
	commitCount           uint64
	groupCoalescedBatches uint64
	savepointFallbacks    uint64
	quotaChecksExecuted   uint64
	opsCommittedTotal     uint64
	accumWaitTotalNS      int64
	accumWaitCount        uint64
	maxAccumWaitNS        int64
	queueWaitTotalNS      int64
	queueWaitCount        uint64
	maxQueueWaitNS        int64
	lastCommitLatencyNS   int64
	commitLatencyTotalNS  int64
	maxCommitLatencyNS    int64
	shutdownAttempted     bool
	shutdownIncomplete    bool
	shutdownError         string
	attr                  WriteOpAttribution
}

func (s *SQLiteStorage) startGroupWriterLocked(ctx context.Context) error {
	// s.mu MUST already be held by caller (Init or SetGroupWriterEnabled).
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	if w := s.activeWriter(); w != nil {
		return nil
	}

	cfg := s.groupWriterCfg.normalized()
	connCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := s.db.Conn(connCtx)
	if err != nil {
		return fmt.Errorf("acquire dedicated SQLiteGroupWriter connection: %w", err)
	}

	var effPageSize int64
	if err := conn.QueryRowContext(connCtx, "PRAGMA page_size;").Scan(&effPageSize); err != nil || effPageSize <= 0 {
		effPageSize = 4096
	}
	effCkpt := s.effectiveWALAutoCheckpoint(effPageSize)
	connPragmas := []string{
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA temp_store = MEMORY;",
		"PRAGMA cache_size = -8000;",
		fmt.Sprintf("PRAGMA wal_autocheckpoint = %d;", effCkpt),
	}
	for _, p := range connPragmas {
		if _, err := conn.ExecContext(connCtx, p); err != nil {
			_ = conn.Close()
			return fmt.Errorf("configure SQLiteGroupWriter connection pragma (%s): %w", p, err)
		}
	}

	w := &SQLiteGroupWriter{
		s:      s,
		cfg:    cfg,
		conn:   conn,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		ch:     make(chan *writeOp, cfg.QueueCap),
	}
	w.attr.WALPageSize = effPageSize
	w.attr.WALAutoCheckpointFrames = effCkpt
	if _, dbSz0, walSz0, _, sErr := s.statSQLiteSizes(); sErr == nil {
		w.lastStatDBBytes = dbSz0
		w.lastStatWALBytes = walSz0
		w.hasStatBaseline = true
	}

	if err := w.prepareStatements(connCtx); err != nil {
		w.stmts.close()
		_ = conn.Close()
		return err
	}

	if s.healthTracker != nil {
		st := s.healthTracker.state()
		w.lastQuotaDegraded = st == health.StorageStatePruning || st == health.StorageStateEmergency
	}

	s.writerMu.Lock()
	s.writer = w
	s.writerMu.Unlock()

	go w.writerLoop()
	_ = ctx
	return nil
}

func (w *SQLiteGroupWriter) prepareStatements(ctx context.Context) error {
	var err error
	if w.stmts.dupEvent, err = w.conn.PrepareContext(ctx,
		`SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM events WHERE event_id = ?`); err != nil {
		return fmt.Errorf("prepare dupEvent statement: %w", err)
	}
	if w.stmts.dupDLQ, err = w.conn.PrepareContext(ctx,
		`SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM dead_letter_queue WHERE event_id = ?`); err != nil {
		return fmt.Errorf("prepare dupDLQ statement: %w", err)
	}
	if w.stmts.insertEvent, err = w.conn.PrepareContext(ctx, `
		INSERT INTO events (event_id, device_id, stream_generation_id, seq_no, severity, payload, state)
		VALUES (?, ?, ?, ?, ?, ?, 'PENDING')
	`); err != nil {
		return fmt.Errorf("prepare insertEvent statement: %w", err)
	}
	if w.stmts.upsertScanStatus, err = w.conn.PrepareContext(ctx, buildScanStatusUpsertSQL()); err != nil {
		return fmt.Errorf("prepare upsertScanStatus statement: %w", err)
	}
	if w.stmts.insertScanStatus, err = w.conn.PrepareContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id,
			device_id, stream_generation_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
	`); err != nil {
		return fmt.Errorf("prepare insertScanStatus statement: %w", err)
	}
	if w.stmts.selectEventPayload, err = w.conn.PrepareContext(ctx,
		`SELECT payload FROM events WHERE event_id = ?`); err != nil {
		return fmt.Errorf("prepare selectEventPayload statement: %w", err)
	}
	if w.stmts.deleteEvent, err = w.conn.PrepareContext(ctx,
		`DELETE FROM events WHERE event_id = ?`); err != nil {
		return fmt.Errorf("prepare deleteEvent statement: %w", err)
	}
	if w.stmts.selectAgentState, err = w.conn.PrepareContext(ctx,
		`SELECT next_seq_no, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1`); err != nil {
		return fmt.Errorf("prepare selectAgentState statement: %w", err)
	}
	if w.stmts.updateAgentSeq, err = w.conn.PrepareContext(ctx,
		`UPDATE agent_state SET next_seq_no = ? WHERE id = 1`); err != nil {
		return fmt.Errorf("prepare updateAgentSeq statement: %w", err)
	}
	if w.stmts.insertWatermark, err = w.conn.PrepareContext(ctx, `
		INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
		VALUES (?, ?)
	`); err != nil {
		return fmt.Errorf("prepare insertWatermark statement: %w", err)
	}
	if w.stmts.insertSeqState, err = w.conn.PrepareContext(ctx, `
		INSERT INTO detection_sequence_states (
			device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status
		) VALUES (?, ?, ?, ?, ?, ?, '')
	`); err != nil {
		return fmt.Errorf("prepare insertSeqState statement: %w", err)
	}
	if w.stmts.resolveSeqTarget, err = w.conn.PrepareContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no, tenant_id, disposition
		FROM detection_sequence_states
		WHERE source_event_id = ?
		LIMIT 1
	`); err != nil {
		return fmt.Errorf("prepare resolveSeqTarget statement: %w", err)
	}
	if w.stmts.resolveEventTarget, err = w.conn.PrepareContext(ctx,
		`SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM events WHERE event_id = ? LIMIT 1`); err != nil {
		return fmt.Errorf("prepare resolveEventTarget statement: %w", err)
	}
	if w.stmts.resolveDLQTarget, err = w.conn.PrepareContext(ctx,
		`SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM dead_letter_queue WHERE event_id = ? LIMIT 1`); err != nil {
		return fmt.Errorf("prepare resolveDLQTarget statement: %w", err)
	}
	if w.stmts.selectScanStatus, err = w.conn.PrepareContext(ctx, `
		SELECT scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0)
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`); err != nil {
		return fmt.Errorf("prepare selectScanStatus statement: %w", err)
	}
	if w.stmts.selectSeqDisp, err = w.conn.PrepareContext(ctx, `
		SELECT disposition
		FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
	`); err != nil {
		return fmt.Errorf("prepare selectSeqDisp statement: %w", err)
	}
	if w.stmts.markSeqScanned, err = w.conn.PrepareContext(ctx, `
		UPDATE detection_sequence_states
		SET disposition = 'SCANNED',
		    scan_status = ?,
		    updated_at = CURRENT_TIMESTAMP
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
		  AND source_event_id = ? AND (tenant_id = ? OR ? = '')
		  AND disposition IN ('PENDING_SCAN', 'SCANNED', 'PRUNED_UNSCANNED', 'LEGACY_UNRESOLVED')
	`); err != nil {
		return fmt.Errorf("prepare markSeqScanned statement: %w", err)
	}
	if w.stmts.loadTransportDev, err = w.conn.PrepareContext(ctx, `
		SELECT status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
		       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(status_acked, 0), COALESCE(transport_conflict, 0), COALESCE(transport_attempt_count, 0),
		       COALESCE(transport_state, 'PENDING')
		FROM detection_scan_status
		WHERE status_id = ? AND tenant_id = ? AND device_id = ?
	`); err != nil {
		return fmt.Errorf("prepare loadTransportDev statement: %w", err)
	}
	if w.stmts.loadTransportNoDev, err = w.conn.PrepareContext(ctx, `
		SELECT status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
		       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(status_acked, 0), COALESCE(transport_conflict, 0), COALESCE(transport_attempt_count, 0),
		       COALESCE(transport_state, 'PENDING')
		FROM detection_scan_status
		WHERE status_id = ? AND tenant_id = ?
	`); err != nil {
		return fmt.Errorf("prepare loadTransportNoDev statement: %w", err)
	}
	if w.stmts.ackScanStatus, err = w.conn.PrepareContext(ctx, `
		UPDATE detection_scan_status
		SET status_acked = 1,
		    status_acked_at = COALESCE(status_acked_at, CURRENT_TIMESTAMP),
		    transport_state = 'ACKED',
		    next_transport_attempt_at = NULL,
		    last_transport_error = ''
		WHERE status_id = ? AND tenant_id = ? AND device_id = ? AND status_acked = 0
	`); err != nil {
		return fmt.Errorf("prepare ackScanStatus statement: %w", err)
	}
	if w.stmts.markTransportFailed, err = w.conn.PrepareContext(ctx, `
		UPDATE detection_scan_status
		SET transport_attempt_count = ?,
		    next_transport_attempt_at = ?,
		    transport_state = 'RETRY_WAIT',
		    last_transport_error = ?
		WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
	`); err != nil {
		return fmt.Errorf("prepare markTransportFailed statement: %w", err)
	}
	return nil
}

func buildScanStatusUpsertSQL() string {
	unchangedPayloadPred := `
				(excluded.device_id = '' OR detection_scan_status.device_id = excluded.device_id)
				 AND (excluded.stream_generation_id = '' OR detection_scan_status.stream_generation_id = excluded.stream_generation_id)
				 AND (excluded.source_seq_no <= 0 OR detection_scan_status.source_seq_no = excluded.source_seq_no)
				 AND detection_scan_status.scan_status = excluded.scan_status
				 AND detection_scan_status.total_rules = excluded.total_rules
				 AND detection_scan_status.rules_evaluated = excluded.rules_evaluated
				 AND detection_scan_status.rules_skipped = excluded.rules_skipped
				 AND detection_scan_status.rules_timed_out = excluded.rules_timed_out
				 AND detection_scan_status.findings_count = excluded.findings_count
				 AND detection_scan_status.partial_reasons = excluded.partial_reasons
				 AND detection_scan_status.errors = excluded.errors
				 AND detection_scan_status.duration_ms = excluded.duration_ms`
	return fmt.Sprintf(`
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
			status_acked = CASE WHEN %[1]s THEN detection_scan_status.status_acked ELSE 0 END,
			status_acked_at = CASE WHEN %[1]s THEN detection_scan_status.status_acked_at ELSE NULL END,
			transport_attempt_count = CASE WHEN %[1]s THEN detection_scan_status.transport_attempt_count ELSE 0 END,
			next_transport_attempt_at = CASE WHEN %[1]s THEN detection_scan_status.next_transport_attempt_at ELSE NULL END,
			last_transport_error = CASE WHEN %[1]s THEN detection_scan_status.last_transport_error ELSE '' END,
			transport_conflict = CASE WHEN %[1]s THEN detection_scan_status.transport_conflict ELSE 0 END,
			transport_conflict_reason = CASE WHEN %[1]s THEN detection_scan_status.transport_conflict_reason ELSE '' END,
			transport_state = CASE WHEN %[1]s THEN detection_scan_status.transport_state ELSE 'PENDING' END,
			created_at = CURRENT_TIMESTAMP
	`, unchangedPayloadPred)
}

func (w *SQLiteGroupWriter) isClosed() bool {
	return w.closed.Load()
}

func (w *SQLiteGroupWriter) isRollbackClosing() bool {
	return w != nil && w.rollbackClosing.Load()
}

func (w *SQLiteGroupWriter) shouldFallbackOnRollback(err error) bool {
	return errors.Is(err, ErrGroupWriterClosing) && w.isRollbackClosing()
}

func (w *SQLiteGroupWriter) isClosingErr(wrapPreCommit bool) error {
	if wrapPreCommit {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, ErrGroupWriterClosing)
	}
	return ErrGroupWriterClosing
}

func (w *SQLiteGroupWriter) submit(ctx context.Context, op *writeOp, wrapPreCommit bool) writeOpResult {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		if wrapPreCommit {
			return writeOpResult{err: fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)}
		}
		return writeOpResult{err: err}
	}

	op.ctx = ctx
	op.enqueuedAt = time.Now()
	op.state.Store(opStateQueued)
	op.done = make(chan writeOpResult, 1)

	w.submitMu.RLock()
	if w.closing.Load() || w.closed.Load() {
		w.submitMu.RUnlock()
		return writeOpResult{err: w.isClosingErr(wrapPreCommit)}
	}

	var sent bool
	var abortedErr error
	if op.kind == opStoreEvents && len(op.eventsList) > 0 {
		w.registerSeqBarriers(op.eventsList)
	}
	if (op.kind == opStoreDetectionBatch || op.kind == opStoreScanStatuses) && len(op.scanRecords) > 0 {
		if err := w.waitForPendingSequences(ctx, op.scanRecords); err != nil {
			return writeOpResult{err: err}
		}
	}
	select {
	case w.ch <- op:
		sent = true
	case <-w.stopCh:
		abortedErr = w.isClosingErr(wrapPreCommit)
	case <-ctx.Done():
		if wrapPreCommit {
			abortedErr = fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, ctx.Err())
		} else {
			abortedErr = ctx.Err()
		}
	}
	qDepth := len(w.ch)
	w.submitMu.RUnlock()

	if !sent {
		return writeOpResult{err: abortedErr}
	}

	w.diagMu.Lock()
	if qDepth > w.maxObservedQueueDepth {
		w.maxObservedQueueDepth = qDepth
	}
	w.diagMu.Unlock()

	select {
	case res := <-op.done:
		return res
	case <-ctx.Done():
		// If writerLoop has not picked up the operation yet, abort cleanly before commit.
		// Once picked up, wait unconditionally for the durable commit outcome so callers
		// never observe a false failure or false success for an in-flight transaction.
		if op.state.CompareAndSwap(opStateQueued, opStateAbortedBeforePickup) {
			if wrapPreCommit {
				return writeOpResult{err: fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, ctx.Err())}
			}
			return writeOpResult{err: ctx.Err()}
		}
		return <-op.done
	}
}

// close implements Decision H: stops accepting new admissions immediately, attempts bounded
// drain until ctx expires, marks ShutdownIncomplete if expiry fires early, still waits
// unconditionally until writerLoop exits, and only then releases statements and conn.
func (w *SQLiteGroupWriter) close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	w.diagMu.Lock()
	w.shutdownAttempted = true
	w.diagMu.Unlock()

	w.closing.Store(true)
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
	w.submitMu.Lock()
	w.closeOnce.Do(func() {
		close(w.ch)
	})
	w.submitMu.Unlock()

	var timeoutErr error
	select {
	case <-w.doneCh:
	case <-ctx.Done():
		timeoutErr = ctx.Err()
		w.drainExpired.Store(true)
		w.diagMu.Lock()
		w.shutdownIncomplete = true
		if timeoutErr != nil {
			w.shutdownError = fmt.Sprintf("%v: %v", ErrGroupWriterDrainIncomplete, timeoutErr)
		} else {
			w.shutdownError = ErrGroupWriterDrainIncomplete.Error()
		}
		w.diagMu.Unlock()
		<-w.doneCh
	}

	w.closed.Store(true)
	w.stmts.close()
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
	}

	if timeoutErr != nil {
		return fmt.Errorf("%w: %w", ErrGroupWriterDrainIncomplete, timeoutErr)
	}
	return nil
}

func (w *SQLiteGroupWriter) diagnostics() GroupWriterDiagnostics {
	w.diagMu.Lock()
	defer w.diagMu.Unlock()

	mode := WriterModeSQLiteGroupWriter
	active := !w.closed.Load()
	if !active {
		mode = WriterModeDisabledLegacySync
	}

	d := GroupWriterDiagnostics{
		Mode:                          mode,
		Enabled:                       w.cfg.Enabled,
		Active:                        active,
		QueueCap:                      w.cfg.QueueCap,
		QueueDepth:                    len(w.ch),
		MaxObservedQueueDepth:         w.maxObservedQueueDepth,
		MaxBatchSize:                  w.cfg.MaxBatchSize,
		LingerMS:                      w.cfg.Linger.Milliseconds(),
		MaxAccumulationWaitMS:         w.cfg.MaxAccumulationWait.Milliseconds(),
		CommitCount:                   w.commitCount,
		GroupCoalescedBatches:         w.groupCoalescedBatches,
		SavepointFallbacks:            w.savepointFallbacks,
		QuotaChecksExecuted:           w.quotaChecksExecuted,
		OperationsCommittedTotal:      w.opsCommittedTotal,
		AvgQueueWaitMS:                avgNS(w.queueWaitTotalNS, w.queueWaitCount),
		MaxQueueWaitMS:                float64(w.maxQueueWaitNS) / float64(time.Millisecond),
		AvgAccumulationWaitMS:         avgNS(w.accumWaitTotalNS, w.accumWaitCount),
		MaxAccumulationWaitObservedMS: float64(w.maxAccumWaitNS) / float64(time.Millisecond),
		LastCommitLatencyMS:           float64(w.lastCommitLatencyNS) / float64(time.Millisecond),
		AvgCommitLatencyMS:            avgNS(w.commitLatencyTotalNS, w.commitCount),
		MaxCommitLatencyMS:            float64(w.maxCommitLatencyNS) / float64(time.Millisecond),
		ShutdownAttempted:             w.shutdownAttempted,
		ShutdownIncomplete:            w.shutdownIncomplete,
		ShutdownError:                 w.shutdownError,
		Attribution:                   w.attr,
	}
	if d.Attribution.WALPageSize > 0 {
		frameBytes := uint64(d.Attribution.WALPageSize) + 24
		d.Attribution.WALFramesWrittenEst = d.Attribution.WALBytesGrownTotal / frameBytes
	}
	if w.commitCount > 0 {
		d.OpsPerTxAvg = float64(w.opsCommittedTotal) / float64(w.commitCount)
	}
	return d
}

func avgNS(total int64, count uint64) float64 {
	if count == 0 {
		return 0
	}
	return (float64(total) / float64(count)) / float64(time.Millisecond)
}

func (w *SQLiteGroupWriter) storeBatch(ctx context.Context, eventsList []*events.CanonicalEvent) ([]error, error) {
	cp := make([]*events.CanonicalEvent, len(eventsList))
	copy(cp, eventsList)
	op := &writeOp{
		kind:       opStoreEvents,
		eventsList: cp,
	}
	res := w.submit(ctx, op, true)
	if res.err != nil {
		return nil, res.err
	}
	return res.itemErrs, nil
}

func (w *SQLiteGroupWriter) storeScanStatusBatch(ctx context.Context, records []*interfaces.ScanStatusRecord) ([]error, error) {
	cp := make([]*interfaces.ScanStatusRecord, len(records))
	copy(cp, records)
	op := &writeOp{
		kind:        opStoreScanStatuses,
		scanRecords: cp,
	}
	res := w.submit(ctx, op, true)
	if res.err != nil {
		return nil, res.err
	}
	return res.itemErrs, nil
}

func (w *SQLiteGroupWriter) storeDetectionBatch(ctx context.Context, findings []*events.CanonicalEvent, findingToStatusIdx []int, records []*interfaces.ScanStatusRecord) ([]error, []error, error) {
	cpFindings := make([]*events.CanonicalEvent, len(findings))
	copy(cpFindings, findings)
	cpMap := make([]int, len(findingToStatusIdx))
	copy(cpMap, findingToStatusIdx)
	cpRecs := make([]*interfaces.ScanStatusRecord, len(records))
	copy(cpRecs, records)
	op := &writeOp{
		kind:               opStoreDetectionBatch,
		eventsList:         cpFindings,
		findingToStatusIdx: cpMap,
		scanRecords:        cpRecs,
	}
	res := w.submit(ctx, op, true)
	if res.err != nil {
		return nil, nil, res.err
	}
	return res.itemErrs, res.secondaryErrs, nil
}

func (w *SQLiteGroupWriter) commitForwarderBatch(ctx context.Context, batch ForwarderMutationBatch) (ForwarderBatchResult, error) {
	cp := ForwarderMutationBatch{
		RemoveEventIDs:          append([]string(nil), batch.RemoveEventIDs...),
		StatusAcks:              make([]ForwarderStatusAck, len(batch.StatusAcks)),
		StatusFailures:          make([]ForwarderStatusFailure, len(batch.StatusFailures)),
		StatusConflicts:         append([]ForwarderStatusConflict(nil), batch.StatusConflicts...),
		StatusPermanentFailures: append([]ForwarderStatusPermanentFailure(nil), batch.StatusPermanentFailures...),
	}
	for i, a := range batch.StatusAcks {
		cp.StatusAcks[i] = ForwarderStatusAck{
			TenantID: a.TenantID,
			DeviceID: a.DeviceID,
			Targets:  append([]interfaces.ScanStatusAckTarget(nil), a.Targets...),
		}
	}
	for i, f := range batch.StatusFailures {
		cp.StatusFailures[i] = ForwarderStatusFailure{
			TenantID:   f.TenantID,
			Targets:    append([]interfaces.ScanStatusAckTarget(nil), f.Targets...),
			RetryAfter: f.RetryAfter,
			SendErr:    f.SendErr,
		}
	}
	op := &writeOp{
		kind:     opForwarderBatch,
		fwdBatch: cp,
	}
	res := w.submit(ctx, op, false)
	if res.err != nil {
		return ForwarderBatchResult{}, res.err
	}
	return res.fwdResult, nil
}

func (w *SQLiteGroupWriter) removeEvents(ctx context.Context, eventIDs []string) error {
	cp := make([]string, len(eventIDs))
	copy(cp, eventIDs)
	op := &writeOp{
		kind:           opRemoveEvents,
		removeEventIDs: cp,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) ackScanStatusSingle(ctx context.Context, statusID string) error {
	op := &writeOp{
		kind:     opAckScanStatusSingle,
		statusID: statusID,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) ackScanStatusBatch(ctx context.Context, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget) error {
	cp := make([]interfaces.ScanStatusAckTarget, len(acked))
	copy(cp, acked)
	op := &writeOp{
		kind:       opAckScanStatuses,
		tenantID:   tenantID,
		deviceID:   deviceID,
		ackTargets: cp,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) markScanStatusTransportFailed(ctx context.Context, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) error {
	cp := make([]interfaces.ScanStatusAckTarget, len(targets))
	copy(cp, targets)
	op := &writeOp{
		kind:       opMarkScanStatusFailed,
		tenantID:   tenantID,
		ackTargets: cp,
		retryAfter: retryAfter,
		sendErr:    sendErr,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) markScanStatusTransportConflict(ctx context.Context, tenantID, statusID, payloadSHA256, reason string) error {
	op := &writeOp{
		kind:          opMarkScanStatusConflict,
		tenantID:      tenantID,
		statusID:      statusID,
		payloadSHA256: payloadSHA256,
		reason:        reason,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) markScanStatusTransportPermanentFailure(ctx context.Context, tenantID, statusID, payloadSHA256, terminalState, reason string) error {
	op := &writeOp{
		kind:          opMarkScanStatusPermanentFailure,
		tenantID:      tenantID,
		statusID:      statusID,
		payloadSHA256: payloadSHA256,
		terminalState: terminalState,
		reason:        reason,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) recoverScanStatusesForRetry(ctx context.Context, tenantID string, targetStates, statusIDs []string) (int64, error) {
	statesCopy := make([]string, len(targetStates))
	copy(statesCopy, targetStates)
	idsCopy := make([]string, len(statusIDs))
	copy(idsCopy, statusIDs)
	op := &writeOp{
		kind:         opRecoverScanStatuses,
		tenantID:     tenantID,
		targetStates: statesCopy,
		statusIDs:    idsCopy,
		immediate:    true,
	}
	res := w.submit(ctx, op, false)
	return res.rowsAffected, res.err
}

func (w *SQLiteGroupWriter) moveRawToDLQ(ctx context.Context, eventID, deviceID, streamGenID string, seqNo int64, payload, failureType, failureReason, sigSource string) error {
	op := &writeOp{
		kind:             opMoveToDLQ,
		dlqEventID:       eventID,
		dlqDeviceID:      deviceID,
		dlqStreamGenID:   streamGenID,
		dlqSeqNo:         seqNo,
		dlqPayload:       payload,
		dlqFailureType:   failureType,
		dlqFailureReason: failureReason,
		dlqSignalSource:  sigSource,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) moveEventToDLQ(ctx context.Context, eventID, deviceID, streamGenID string, seqNo int64, payload, failureType, failureReason, sigSource string) error {
	return w.moveRawToDLQ(ctx, eventID, deviceID, streamGenID, seqNo, payload, failureType, failureReason, sigSource)
}

func (w *SQLiteGroupWriter) markEventFailed(ctx context.Context, eventID string, retryAfter int) error {
	op := &writeOp{
		kind:        opMarkEventFailed,
		failEventID: eventID,
		retryAfter:  retryAfter,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) recordExternalLossBatch(ctx context.Context, batch []interfaces.ExternalLossRecord, receipt *unrecordedQueueLossSidecar) error {
	cp := make([]interfaces.ExternalLossRecord, len(batch))
	copy(cp, batch)
	op := &writeOp{
		kind:         opRecordExternalLoss,
		lossBatch:    cp,
		sidecarBatch: receipt,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) recordSidecarLossBatch(ctx context.Context, batch unrecordedQueueLossSidecar) (bool, error) {
	cp := batch
	bucketsCopy := make([]interfaces.ExternalLossRecord, len(batch.Buckets))
	copy(bucketsCopy, batch.Buckets)
	cp.Buckets = bucketsCopy
	op := &writeOp{
		kind:         opRecordSidecarLoss,
		lossBatch:    bucketsCopy,
		sidecarBatch: &cp,
		immediate:    true,
	}
	res := w.submit(ctx, op, false)
	return res.alreadyApplied, res.err
}

func (w *SQLiteGroupWriter) recordSidecarCorruption(ctx context.Context, detail string) error {
	op := &writeOp{
		kind:          opRecordSidecarCorruption,
		corruptDetail: detail,
		immediate:     true,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) resetStreamGeneration(ctx context.Context, reason string) (string, string, error) {
	op := &writeOp{
		kind:      opResetStreamGeneration,
		reason:    reason,
		immediate: true,
	}
	res := w.submit(ctx, op, false)
	return res.oldGenID, res.newGenID, res.err
}

func (w *SQLiteGroupWriter) checkPressureRecovery(ctx context.Context) error {
	op := &writeOp{
		kind:      opCheckPressureRecovery,
		immediate: true,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) maintenanceCheckpoint(ctx context.Context) error {
	op := &writeOp{
		kind:      opMaintenanceCheckpoint,
		immediate: true,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) flush(ctx context.Context) error {
	op := &writeOp{
		kind:      opFlushBarrier,
		immediate: true,
	}
	return w.submit(ctx, op, false).err
}

func (w *SQLiteGroupWriter) finishOp(op *writeOp, res writeOpResult) {
	if op.kind == opStoreEvents && len(op.eventsList) > 0 {
		w.releaseSeqBarriers(op.eventsList)
	}
	op.state.Store(opStateFinished)
	op.done <- res
}

func (w *SQLiteGroupWriter) registerSeqBarriers(evs []*events.CanonicalEvent) {
	w.pendingSeqMu.Lock()
	defer w.pendingSeqMu.Unlock()
	if w.pendingSeqBarriers == nil {
		w.pendingSeqBarriers = make(map[seqBarrierKey]chan struct{})
	}
	for _, ev := range evs {
		if ev == nil || ev.DeviceID == "" || ev.StreamGenerationID == "" || ev.SeqNo <= 0 {
			continue
		}
		k := seqBarrierKey{deviceID: ev.DeviceID, streamGenID: ev.StreamGenerationID, seqNo: ev.SeqNo}
		if _, exists := w.pendingSeqBarriers[k]; !exists {
			w.pendingSeqBarriers[k] = make(chan struct{})
		}
	}
}

func (w *SQLiteGroupWriter) releaseSeqBarriers(evs []*events.CanonicalEvent) {
	w.pendingSeqMu.Lock()
	defer w.pendingSeqMu.Unlock()
	if w.pendingSeqBarriers == nil {
		return
	}
	for _, ev := range evs {
		if ev == nil || ev.DeviceID == "" || ev.StreamGenerationID == "" || ev.SeqNo <= 0 {
			continue
		}
		k := seqBarrierKey{deviceID: ev.DeviceID, streamGenID: ev.StreamGenerationID, seqNo: ev.SeqNo}
		if ch, ok := w.pendingSeqBarriers[k]; ok {
			close(ch)
			delete(w.pendingSeqBarriers, k)
		}
	}
}

func (w *SQLiteGroupWriter) waitForPendingSequences(ctx context.Context, recs []*interfaces.ScanStatusRecord) error {
	for _, rec := range recs {
		if rec == nil || rec.DeviceID == "" || rec.StreamGenerationID == "" || rec.SeqNo <= 0 {
			continue
		}
		k := seqBarrierKey{deviceID: rec.DeviceID, streamGenID: rec.StreamGenerationID, seqNo: rec.SeqNo}
		w.pendingSeqMu.Lock()
		ch := w.pendingSeqBarriers[k]
		w.pendingSeqMu.Unlock()
		if ch != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (w *SQLiteGroupWriter) writerLoop() {
	defer close(w.doneCh)

	for {
		first, ok := <-w.ch
		if !ok {
			return
		}
		if !w.claimOp(first) {
			continue
		}

		if w.drainExpired.Load() {
			w.failDrainIncomplete(first)
			continue
		}

		batch := make([]*writeOp, 0, w.cfg.MaxBatchSize)
		batch = append(batch, first)

		if !first.immediate && w.cfg.MaxBatchSize > 1 {
			w.coalesceBatch(first, &batch)
		}

		w.executeCoalescedBatch(batch)
	}
}

func (w *SQLiteGroupWriter) claimOp(op *writeOp) bool {
	if !op.state.CompareAndSwap(opStateQueued, opStatePickedUp) {
		return false
	}
	now := time.Now()
	op.pickedAt = now
	qWaitNS := now.Sub(op.enqueuedAt).Nanoseconds()
	if qWaitNS < 0 {
		qWaitNS = 0
	}
	w.diagMu.Lock()
	w.queueWaitTotalNS += qWaitNS
	w.queueWaitCount++
	if qWaitNS > w.maxQueueWaitNS {
		w.maxQueueWaitNS = qWaitNS
	}
	w.diagMu.Unlock()
	return true
}

func (w *SQLiteGroupWriter) failDrainIncomplete(op *writeOp) {
	wrapPre := op.kind == opStoreEvents || op.kind == opStoreScanStatuses
	if wrapPre {
		w.finishOp(op, writeOpResult{err: fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, ErrGroupWriterDrainIncomplete)})
		return
	}
	w.finishOp(op, writeOpResult{err: ErrGroupWriterDrainIncomplete})
}

func (w *SQLiteGroupWriter) coalesceBatch(first *writeOp, batch *[]*writeOp) {
	// Non-blocking drain first if callers already queued more ops.
	for len(*batch) < w.cfg.MaxBatchSize {
		select {
		case next, ok := <-w.ch:
			if !ok {
				return
			}
			if !w.claimOp(next) {
				continue
			}
			if w.drainExpired.Load() {
				w.failDrainIncomplete(next)
				return
			}
			*batch = append(*batch, next)
			if next.immediate {
				return
			}
		default:
			goto lingerWait
		}
	}
	return

lingerWait:
	// Decision D (15ms linger) bounded by Decision E (50ms max from oldest eligible op).
	linger := w.cfg.Linger
	elapsedOldest := time.Since(first.enqueuedAt)
	if remaining := w.cfg.MaxAccumulationWait - elapsedOldest; remaining < linger {
		linger = remaining
	}
	if linger <= 0 {
		return
	}

	timer := time.NewTimer(linger)
	defer timer.Stop()

	for len(*batch) < w.cfg.MaxBatchSize {
		if w.drainExpired.Load() {
			return
		}
		select {
		case next, ok := <-w.ch:
			if !ok {
				return
			}
			if !w.claimOp(next) {
				continue
			}
			if w.drainExpired.Load() {
				w.failDrainIncomplete(next)
				return
			}
			*batch = append(*batch, next)
			if next.immediate {
				return
			}
		case <-timer.C:
			return
		}
	}
}

func (w *SQLiteGroupWriter) executeCoalescedBatch(batch []*writeOp) {
	// Separate trailing or inline immediate standalone barrier / control operations cleanly
	// without delaying prior batched writes or running PRAGMA maintenance inside transactions.
	pending := make([]*writeOp, 0, len(batch))
	flushPending := func() {
		if len(pending) == 0 {
			return
		}
		w.executeGroupUnit(pending)
		pending = pending[:0]
	}

	for _, op := range batch {
		switch op.kind {
		case opFlushBarrier:
			flushPending()
			w.finishOp(op, writeOpResult{})
		case opCheckPressureRecovery:
			flushPending()
			w.execStandaloneCheckPressureRecovery(op)
		case opMaintenanceCheckpoint:
			flushPending()
			w.execStandaloneMaintenanceCheckpoint(op)
		case opRecoverScanStatuses:
			flushPending()
			w.execStandaloneRecoverScanStatuses(op)
		case opResetStreamGeneration:
			flushPending()
			w.execStandaloneResetStreamGeneration(op)
		default:
			pending = append(pending, op)
		}
	}
	flushPending()
}

func (w *SQLiteGroupWriter) execStandaloneCheckPressureRecovery(op *writeOp) {
	wctx := context.Background()
	if w.s.quotaBytes <= 0 {
		w.finishOp(op, writeOpResult{})
		return
	}
	sigs, err := w.s.enforceQuotaOn(wctx, w.conn, "INFO", 0)
	if err == nil {
		w.updateQuotaCacheFromSignals(sigs)
	}
	if w.s.healthTracker != nil && len(sigs) > 0 {
		w.s.healthTracker.dispatch(sigs)
	}
	w.finishOp(op, writeOpResult{err: err})
}

func (w *SQLiteGroupWriter) execStandaloneMaintenanceCheckpoint(op *writeOp) {
	_, err := w.conn.ExecContext(context.Background(), "PRAGMA wal_checkpoint(PASSIVE);")
	w.finishOp(op, writeOpResult{err: err})
}

func (w *SQLiteGroupWriter) execStandaloneRecoverScanStatuses(op *writeOp) {
	tx, err := w.conn.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		w.finishOp(op, writeOpResult{err: err})
		return
	}
	defer tx.Rollback()

	n, err := recoverScanStatusesForRetryOn(context.Background(), tx, op.tenantID, op.targetStates, op.statusIDs)
	if err != nil {
		w.finishOp(op, writeOpResult{err: err})
		return
	}
	if err := tx.Commit(); err != nil {
		w.finishOp(op, writeOpResult{err: err})
		return
	}
	w.finishOp(op, writeOpResult{rowsAffected: n})
}

func (w *SQLiteGroupWriter) execStandaloneResetStreamGeneration(op *writeOp) {
	wctx := context.Background()
	tx, err := w.conn.BeginTx(wctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		w.finishOp(op, writeOpResult{err: err})
		return
	}
	defer tx.Rollback()

	oldGenID, newGenID, err := w.s.resetStreamGenerationInTx(wctx, tx)
	if err != nil {
		w.finishOp(op, writeOpResult{err: err})
		return
	}
	if err := tx.Commit(); err != nil {
		w.finishOp(op, writeOpResult{err: fmt.Errorf("failed to commit stream generation reset: %w", err)})
		return
	}
	w.s.setStreamGenerationID(newGenID)
	log.Printf("Stream generation rotated explicitly (device_id=%s old_generation=%s new_generation=%s reason=%q)",
		w.s.deviceID, oldGenID, newGenID, op.reason)
	w.finishOp(op, writeOpResult{oldGenID: oldGenID, newGenID: newGenID})
}

type unitPrepState struct {
	op               *writeOp
	storeItemErrs    []error
	statusItemErrs   []error
	hasQuotaSkip     bool
	unitSkipErr      error
	statusSizesKnown map[int]int64
}

type eventIdentitySnapshot struct {
	devID string
	genID string
	seqNo int64
}

func snapshotBatchEvents(batch []*writeOp) [][]eventIdentitySnapshot {
	snaps := make([][]eventIdentitySnapshot, len(batch))
	for i, op := range batch {
		if (op.kind != opStoreEvents && op.kind != opStoreDetectionBatch) || len(op.eventsList) == 0 {
			continue
		}
		snaps[i] = make([]eventIdentitySnapshot, len(op.eventsList))
		for j, ev := range op.eventsList {
			if ev != nil {
				snaps[i][j] = eventIdentitySnapshot{
					devID: ev.DeviceID,
					genID: ev.StreamGenerationID,
					seqNo: ev.SeqNo,
				}
			}
		}
	}
	return snaps
}

func restoreBatchEvents(batch []*writeOp, snaps [][]eventIdentitySnapshot) {
	for i, op := range batch {
		if (op.kind != opStoreEvents && op.kind != opStoreDetectionBatch) || i >= len(snaps) {
			continue
		}
		for j, ev := range op.eventsList {
			if ev != nil && j < len(snaps[i]) {
				ev.DeviceID = snaps[i][j].devID
				ev.StreamGenerationID = snaps[i][j].genID
				ev.SeqNo = snaps[i][j].seqNo
			}
		}
	}
}

func (w *SQLiteGroupWriter) updateQuotaCacheFromSignals(sigs []health.Signal) {
	for _, sig := range sigs {
		switch sig.State {
		case health.StorageStateEmergency, health.StorageStatePruning:
			w.lastQuotaDegraded = true
		case health.StorageStateRecovered:
			w.lastQuotaDegraded = false
		}
	}
}

func (w *SQLiteGroupWriter) executeGroupUnit(batch []*writeOp) {
	wctx := context.Background()
	var pendingSignals []health.Signal
	defer func() {
		if w.s.healthTracker != nil && len(pendingSignals) > 0 {
			w.s.healthTracker.dispatch(pendingSignals)
		}
	}()

	nowExec := time.Now()
	for _, op := range batch {
		accNS := nowExec.Sub(op.enqueuedAt).Nanoseconds()
		if accNS < 0 {
			accNS = 0
		}
		w.diagMu.Lock()
		w.accumWaitTotalNS += accNS
		w.accumWaitCount++
		if accNS > w.maxAccumWaitNS {
			w.maxAccumWaitNS = accNS
		}
		w.diagMu.Unlock()
	}

	if w.s.testFaultInjectWriterBeforeCommit != nil {
		if fErr := w.s.testFaultInjectWriterBeforeCommit(); fErr != nil {
			err := fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, fErr)
			for _, op := range batch {
				w.finishOp(op, writeOpResult{err: err})
			}
			return
		}
	}

	// Ensure sequence-registering opStoreEvents execute before dependent
	// opStoreDetectionBatch / opStoreScanStatuses within the same coalesced tx.
	if len(batch) > 1 {
		ordered := make([]*writeOp, 0, len(batch))
		for _, op := range batch {
			if op.kind == opStoreEvents {
				ordered = append(ordered, op)
			}
		}
		for _, op := range batch {
			if op.kind != opStoreEvents {
				ordered = append(ordered, op)
			}
		}
		batch = ordered
	}

	prepStates := make([]unitPrepState, len(batch))
	for i, op := range batch {
		if op.kind == opStoreEvents || op.kind == opStoreDetectionBatch {
			prepStates[i].storeItemErrs = make([]error, len(op.eventsList))
		}
		if op.kind == opStoreScanStatuses || op.kind == opStoreDetectionBatch {
			prepStates[i].statusItemErrs = make([]error, len(op.scanRecords))
			prepStates[i].statusSizesKnown = make(map[int]int64)
		}
		prepStates[i].op = op
	}

	// Pre-transaction Quota & Mixed-Severity Split (Parity Gaps 3 & 4):
	// WAL compaction / vacuum CANNOT run inside an active transaction. Amortize footprint
	// checks under 85% of quota and skip eager JSON size marshaling well below 75% of >=4 MiB quotas.
	if w.s.quotaBytes > 0 {
		spaceItems := countBatchSpaceItems(batch)
		if spaceItems > 0 {
			physTotal, _, _, _, statErr := w.s.statSQLiteSizes()
			needQuotaCheck := statErr != nil ||
				w.lastQuotaDegraded ||
				w.opsSinceQuota+spaceItems >= w.cfg.QuotaCheckEveryOps
			if !needQuotaCheck {
				quota85 := int64(float64(w.s.quotaBytes) * 0.85)
				// Only marshal payloads for exact batch byte estimation if small quota (<4 MiB) or nearing 75% usage.
				if w.s.quotaBytes < 4*1024*1024 || physTotal >= int64(float64(w.s.quotaBytes)*0.75) {
					totalEst, _ := w.estimateBatchFootprint(batch)
					needQuotaCheck = physTotal+totalEst >= quota85
				}
			}
			if !needQuotaCheck {
				w.opsSinceQuota += spaceItems
			} else {
				w.opsSinceQuota = 0
				w.diagMu.Lock()
				w.quotaChecksExecuted++
				w.diagMu.Unlock()
				w.evaluateQuotaPreCommit(wctx, batch, prepStates, &pendingSignals)
			}
		}
	}

	// Record accumulation metrics right before opening DB tx.
	txStart := time.Now()
	if len(batch) > 1 {
		w.diagMu.Lock()
		w.groupCoalescedBatches++
		w.diagMu.Unlock()
	}

	origSnaps := snapshotBatchEvents(batch)
	results, execSigs, err := w.tryFastGroupCommit(wctx, batch, prepStates)
	if err != nil {
		restoreBatchEvents(batch, origSnaps)
		if !errors.Is(err, ErrStoreUncertain) && w.countExecutionUnits(batch) > 1 {
			// Parity Gap 5: Per-operation SAVEPOINT fallback with tenant-scoped prerequisite propagation.
			w.diagMu.Lock()
			w.savepointFallbacks++
			w.diagMu.Unlock()
			results, execSigs = w.executeWithSavepoints(wctx, batch, prepStates, origSnaps)
		} else {
			for i := range batch {
				if results == nil {
					results = make([]writeOpResult, len(batch))
				}
				results[i] = writeOpResult{err: err}
			}
		}
	}
	pendingSignals = append(pendingSignals, execSigs...)

	commitDurNS := time.Since(txStart).Nanoseconds()
	if commitDurNS < 0 {
		commitDurNS = 0
	}
	var committedUnits uint64
	for i, op := range batch {
		if results[i].err == nil {
			committedUnits += uint64(w.unitWeight(op, results[i]))
		}
	}
	w.diagMu.Lock()
	w.commitCount++
	w.opsCommittedTotal += committedUnits
	w.lastCommitLatencyNS = commitDurNS
	w.commitLatencyTotalNS += commitDurNS
	if commitDurNS > w.maxCommitLatencyNS {
		w.maxCommitLatencyNS = commitDurNS
	}
	w.diagMu.Unlock()
	var combo string
	for k := range w.pendingTxAttr.TxCombinationCounts {
		combo = k
		break
	}
	w.recordWALAndDBDelta(combo)

	for i, op := range batch {
		w.finishOp(op, results[i])
	}
}

func addWriteAttribution(dst *WriteOpAttribution, src WriteOpAttribution) {
	dst.EventInserts += src.EventInserts
	dst.FindingInserts += src.FindingInserts
	dst.EventDeletes += src.EventDeletes
	dst.EventRetryUpdates += src.EventRetryUpdates
	dst.DLQMoves += src.DLQMoves
	dst.ScanStatusInserts += src.ScanStatusInserts
	dst.ScanStatusUpserts += src.ScanStatusUpserts
	dst.ScanStatusAckUpdates += src.ScanStatusAckUpdates
	dst.ScanStatusRetryUpdates += src.ScanStatusRetryUpdates
	dst.ScanStatusConflictUpdates += src.ScanStatusConflictUpdates
	dst.ScanStatusPermFailUpdates += src.ScanStatusPermFailUpdates
	dst.EvidenceRefWrites += src.EvidenceRefWrites
	dst.EvidenceRefCompactions += src.EvidenceRefCompactions
	dst.SequenceLedgerWrites += src.SequenceLedgerWrites
	dst.WatermarkWrites += src.WatermarkWrites
	dst.LossAccountingWrites += src.LossAccountingWrites
	dst.StoreBatchTxCount += src.StoreBatchTxCount
	dst.StoreDetectionTxCount += src.StoreDetectionTxCount
	dst.RemoveEventsTxCount += src.RemoveEventsTxCount
	dst.CommitForwarderTxCount += src.CommitForwarderTxCount
	dst.ScanStatusTxCount += src.ScanStatusTxCount
	dst.OtherTxCount += src.OtherTxCount
	if len(src.TxCombinationCounts) > 0 {
		if dst.TxCombinationCounts == nil {
			dst.TxCombinationCounts = make(map[string]uint64, len(src.TxCombinationCounts))
		}
		for k, v := range src.TxCombinationCounts {
			dst.TxCombinationCounts[k] += v
		}
	}
	if len(src.TxWALBytesByCombo) > 0 {
		if dst.TxWALBytesByCombo == nil {
			dst.TxWALBytesByCombo = make(map[string]uint64, len(src.TxWALBytesByCombo))
		}
		for k, v := range src.TxWALBytesByCombo {
			dst.TxWALBytesByCombo[k] += v
		}
	}
	dst.WriteOpsSubmitted += src.WriteOpsSubmitted
	dst.WriteOpsCommitted += src.WriteOpsCommitted
	dst.RolledBackOps += src.RolledBackOps
	dst.SavepointIsolatedOps += src.SavepointIsolatedOps
	dst.UncertainCommits += src.UncertainCommits
}

func (w *SQLiteGroupWriter) recordCommittedBatchAttribution(batch []*writeOp, results []writeOpResult) {
	var acc WriteOpAttribution
	var hasStoreBatch, hasDetection, hasRemove, hasForwarder, hasScanStatus, hasOther bool
	for i, op := range batch {
		if i >= len(results) {
			continue
		}
		res := results[i]
		if res.err == nil {
			acc.WriteOpsCommitted++
		}
		switch op.kind {
		case opStoreEvents:
			if res.err == nil {
				hasStoreBatch = true
			}
			for j, ev := range op.eventsList {
				if (j < len(res.itemErrs) && res.itemErrs[j] != nil) || res.err != nil || ev == nil {
					continue
				}
				if ev.Category == "detection/finding" {
					acc.FindingInserts++
				} else {
					acc.EventInserts++
				}
			}
		case opStoreScanStatuses:
			if res.err == nil {
				hasScanStatus = true
			}
			for j := range op.scanRecords {
				if (j < len(res.itemErrs) && res.itemErrs[j] != nil) || res.err != nil {
					continue
				}
				acc.ScanStatusUpserts++
			}
		case opStoreDetectionBatch:
			if res.err == nil {
				hasDetection = true
			}
			for j, ev := range op.eventsList {
				if (j < len(res.itemErrs) && res.itemErrs[j] != nil) || res.err != nil || ev == nil {
					continue
				}
				if ev.Category == "detection/finding" {
					acc.FindingInserts++
				} else {
					acc.EventInserts++
				}
			}
			for j := range op.scanRecords {
				if (j < len(res.secondaryErrs) && res.secondaryErrs[j] != nil) || res.err != nil {
					continue
				}
				acc.ScanStatusUpserts++
			}
		case opRemoveEvents:
			if res.err == nil {
				hasRemove = true
				acc.EventDeletes += uint64(len(op.removeEventIDs))
			}
		case opForwarderBatch:
			if res.err == nil {
				hasForwarder = true
			}
			if res.err == nil && res.fwdResult.RemoveErr == nil {
				acc.EventDeletes += uint64(len(op.fwdBatch.RemoveEventIDs))
			}
			for k, ack := range op.fwdBatch.StatusAcks {
				if res.err == nil && (k >= len(res.fwdResult.StatusAckErrs) || res.fwdResult.StatusAckErrs[k] == nil) {
					acc.ScanStatusAckUpdates += uint64(len(ack.Targets))
				}
			}
			for k, fail := range op.fwdBatch.StatusFailures {
				if res.err == nil && (k >= len(res.fwdResult.StatusFailureErrs) || res.fwdResult.StatusFailureErrs[k] == nil) {
					acc.ScanStatusRetryUpdates += uint64(len(fail.Targets))
				}
			}
			for k := range op.fwdBatch.StatusConflicts {
				if res.err == nil && (k >= len(res.fwdResult.StatusConflictErrs) || res.fwdResult.StatusConflictErrs[k] == nil) {
					acc.ScanStatusConflictUpdates++
				}
			}
			for k := range op.fwdBatch.StatusPermanentFailures {
				if res.err == nil && (k >= len(res.fwdResult.StatusPermanentFailErrs) || res.fwdResult.StatusPermanentFailErrs[k] == nil) {
					acc.ScanStatusPermFailUpdates++
				}
			}
		case opAckScanStatusSingle:
			if res.err == nil {
				acc.ScanStatusAckUpdates++
			}
		case opAckScanStatuses:
			if res.err == nil {
				acc.ScanStatusAckUpdates += uint64(len(op.ackTargets))
			}
		case opMarkScanStatusFailed:
			if res.err == nil {
				acc.ScanStatusRetryUpdates += uint64(len(op.ackTargets))
			}
		case opMarkScanStatusConflict:
			if res.err == nil {
				acc.ScanStatusConflictUpdates++
			}
		case opMarkScanStatusPermanentFailure:
			if res.err == nil {
				acc.ScanStatusPermFailUpdates++
			}
		case opMoveToDLQ:
			if res.err == nil {
				acc.DLQMoves++
			}
		case opMarkEventFailed:
			if res.err == nil {
				acc.EventRetryUpdates++
			}
		case opRecordExternalLoss, opRecordSidecarLoss, opRecordSidecarCorruption:
			if res.err == nil {
				acc.LossAccountingWrites++
			}
		}
	}
	if hasStoreBatch {
		acc.StoreBatchTxCount = 1
	}
	if hasDetection {
		acc.StoreDetectionTxCount = 1
	}
	if hasRemove {
		acc.RemoveEventsTxCount = 1
	}
	if hasForwarder {
		acc.CommitForwarderTxCount = 1
	}
	if hasScanStatus {
		acc.ScanStatusTxCount = 1
	}
	if hasOther {
		acc.OtherTxCount = 1
	}
	combo := txCombinationLabel(hasStoreBatch, hasDetection, hasRemove, hasForwarder, hasScanStatus, hasOther)
	acc.TxCombinationCounts = map[string]uint64{combo: 1}
	w.diagMu.Lock()
	addWriteAttribution(&w.attr, acc)
	w.diagMu.Unlock()
}

func (w *SQLiteGroupWriter) recordWALAndDBDelta(combo string) {
	_, dbSz, walSz, _, err := w.s.statSQLiteSizes()
	if err != nil {
		return
	}
	if !w.hasStatBaseline {
		w.lastStatDBBytes = dbSz
		w.lastStatWALBytes = walSz
		w.hasStatBaseline = true
		return
	}
	var walGrow, dbGrow uint64
	var ckptInc uint64
	if walSz > w.lastStatWALBytes {
		walGrow = uint64(walSz - w.lastStatWALBytes)
	}
	if dbSz > w.lastStatDBBytes {
		dbGrow = uint64(dbSz - w.lastStatDBBytes)
	}
	if walSz < w.lastStatWALBytes || (dbSz > w.lastStatDBBytes && walSz <= w.lastStatWALBytes) {
		ckptInc = 1
	}
	w.lastStatDBBytes = dbSz
	w.lastStatWALBytes = walSz
	if walGrow > 0 || dbGrow > 0 || ckptInc > 0 {
		w.diagMu.Lock()
		w.attr.WALBytesGrownTotal += walGrow
		w.attr.DBBytesGrownTotal += dbGrow
		if walGrow > 0 && combo != "" {
			if w.attr.TxWALBytesByCombo == nil {
				w.attr.TxWALBytesByCombo = make(map[string]uint64)
			}
			w.attr.TxWALBytesByCombo[combo] += walGrow
		}
		w.attr.WALCheckpointsObserved += ckptInc
		w.diagMu.Unlock()
	}
}

func (w *SQLiteGroupWriter) unitWeight(op *writeOp, res writeOpResult) int {
	switch op.kind {
	case opStoreEvents:
		cnt := 0
		for _, ie := range res.itemErrs {
			if ie == nil {
				cnt++
			}
		}
		if res.err == nil && len(res.itemErrs) == 0 {
			return len(op.eventsList)
		}
		return cnt
	case opStoreScanStatuses:
		cnt := 0
		for _, ie := range res.itemErrs {
			if ie == nil {
				cnt++
			}
		}
		if res.err == nil && len(res.itemErrs) == 0 {
			return len(op.scanRecords)
		}
		return cnt
	case opStoreDetectionBatch:
		cnt := 0
		if len(res.itemErrs) > 0 {
			for _, ie := range res.itemErrs {
				if ie == nil {
					cnt++
				}
			}
		} else if res.err == nil {
			cnt += len(op.eventsList)
		}
		if len(res.secondaryErrs) > 0 {
			for _, ie := range res.secondaryErrs {
				if ie == nil {
					cnt++
				}
			}
		} else if res.err == nil {
			cnt += len(op.scanRecords)
		}
		return cnt
	case opForwarderBatch:
		if res.err != nil {
			return 0
		}
		cnt := 0
		if res.fwdResult.RemoveErr == nil {
			cnt += len(op.fwdBatch.RemoveEventIDs)
		}
		for _, ae := range res.fwdResult.StatusAckErrs {
			if ae == nil {
				cnt++
			}
		}
		for _, fe := range res.fwdResult.StatusFailureErrs {
			if fe == nil {
				cnt++
			}
		}
		for _, ce := range res.fwdResult.StatusConflictErrs {
			if ce == nil {
				cnt++
			}
		}
		for _, pe := range res.fwdResult.StatusPermanentFailErrs {
			if pe == nil {
				cnt++
			}
		}
		if cnt == 0 {
			return 1
		}
		return cnt
	case opRemoveEvents:
		if res.err == nil {
			return len(op.removeEventIDs)
		}
		return 0
	default:
		if res.err == nil {
			return 1
		}
		return 0
	}
}

func (w *SQLiteGroupWriter) countExecutionUnits(batch []*writeOp) int {
	total := 0
	for _, op := range batch {
		switch op.kind {
		case opStoreEvents:
			total += len(op.eventsList)
		case opStoreScanStatuses:
			total += len(op.scanRecords)
		case opStoreDetectionBatch:
			total += len(op.eventsList) + len(op.scanRecords)
		case opForwarderBatch:
			n := len(op.fwdBatch.StatusAcks) + len(op.fwdBatch.StatusFailures) + len(op.fwdBatch.StatusConflicts) + len(op.fwdBatch.StatusPermanentFailures)
			if len(op.fwdBatch.RemoveEventIDs) > 0 {
				n++
			}
			if n == 0 {
				n = 1
			}
			total += n
		case opRemoveEvents:
			if len(op.removeEventIDs) > 0 {
				total += len(op.removeEventIDs)
			} else {
				total++
			}
		default:
			total++
		}
	}
	return total
}

func countBatchSpaceItems(batch []*writeOp) int {
	items := 0
	for _, op := range batch {
		switch op.kind {
		case opStoreEvents:
			items += len(op.eventsList)
		case opStoreScanStatuses:
			items += len(op.scanRecords)
		case opStoreDetectionBatch:
			items += len(op.eventsList) + len(op.scanRecords)
		}
	}
	return items
}

var emptyJSONArrayBytes = []byte("[]")

func marshalScanStatusStringSlice(s []string) ([]byte, error) {
	if len(s) == 0 {
		return emptyJSONArrayBytes, nil
	}
	return json.Marshal(s)
}

func (w *SQLiteGroupWriter) estimateBatchFootprint(batch []*writeOp) (int64, int) {
	var total int64
	items := 0
	addEvents := func(list []*events.CanonicalEvent) {
		for _, ev := range list {
			items++
			if ev != nil {
				b, _ := json.Marshal(ev)
				total += int64(len(b)) + 1024
			}
		}
	}
	addStatuses := func(list []*interfaces.ScanStatusRecord) {
		for _, rec := range list {
			items++
			if rec != nil {
				pb, _ := marshalScanStatusStringSlice(rec.PartialReasons)
				eb, _ := marshalScanStatusStringSlice(rec.Errors)
				total += int64(len(pb)+len(eb)) + 512
			}
		}
	}
	for _, op := range batch {
		switch op.kind {
		case opStoreEvents:
			addEvents(op.eventsList)
		case opStoreScanStatuses:
			addStatuses(op.scanRecords)
		case opStoreDetectionBatch:
			addEvents(op.eventsList)
			addStatuses(op.scanRecords)
		}
	}
	return total, items
}

func (w *SQLiteGroupWriter) evaluateQuotaPreCommit(ctx context.Context, batch []*writeOp, prep []unitPrepState, pendingSignals *[]health.Signal) {
	var cumulativeEst int64
	for i, op := range batch {
		switch op.kind {
		case opStoreEvents:
			w.precheckEventsQuota(ctx, op.eventsList, prep[i].storeItemErrs, &cumulativeEst, pendingSignals)
		case opStoreScanStatuses:
			w.precheckScanStatusesQuota(ctx, op.scanRecords, prep[i].statusItemErrs, prep[i].statusSizesKnown, &cumulativeEst, pendingSignals)
		case opStoreDetectionBatch:
			w.precheckEventsQuota(ctx, op.eventsList, prep[i].storeItemErrs, &cumulativeEst, pendingSignals)
			w.precheckScanStatusesQuota(ctx, op.scanRecords, prep[i].statusItemErrs, prep[i].statusSizesKnown, &cumulativeEst, pendingSignals)
		}
	}
}

func (w *SQLiteGroupWriter) precheckEventsQuota(
	ctx context.Context,
	list []*events.CanonicalEvent,
	itemErrs []error,
	cumulativeEst *int64,
	pendingSignals *[]health.Signal,
) {
	for j, ev := range list {
		if ev == nil || ev.EventID == "" {
			continue
		}
		// F05: Idempotent retries must bypass quota pruning and emergency rejection.
		if w.isExistingEventOrDLQNonTx(ctx, ev.EventID) {
			continue
		}
		if ev.DeviceID != "" && ev.DeviceID != w.s.deviceID {
			continue
		}
		b, _ := json.Marshal(ev)
		itemEst := int64(len(b)) + 1024
		qSigs, qErr := w.s.enforceQuotaOn(ctx, w.conn, ev.Severity, itemEst+*cumulativeEst)
		*pendingSignals = append(*pendingSignals, qSigs...)
		w.updateQuotaCacheFromSignals(qSigs)
		if qErr != nil {
			if isCriticalSeverity(ev.Severity) {
				log.Printf("CRITICAL TELEMETRY LOSS: storage emergency, unable to persist event: %v", qErr)
			} else {
				rejTotal, attrDeg, devLost, recErr := w.s.safeRecordRejectedLossOn(ctx, w.conn, ev.TenantID, ev.Source, ev.Severity, ev.EventID, "storage_emergency")
				if attrDeg {
					*pendingSignals = append(*pendingSignals, makeAttributionDegradedSignal("rejected_before_commit", devLost))
				}
				*pendingSignals = append(*pendingSignals, health.Signal{
					Type:       health.SignalTypeStorageRejected,
					State:      health.StorageStateRejected,
					Message:    fmt.Sprintf("non-critical event %s (%s/%s) rejected before commit: %v", ev.EventID, ev.TenantID, ev.Source, qErr),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"rejected_before_commit_total": rejTotal,
						"accounting_recorded":          recErr == nil,
						"tenant_id":                    ev.TenantID,
						"source":                       ev.Source,
						"severity":                     ev.Severity,
						"event_id":                     ev.EventID,
					},
				})
			}
			itemErrs[j] = fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, qErr)
			continue
		}
		*cumulativeEst += itemEst
	}
}

func (w *SQLiteGroupWriter) precheckScanStatusesQuota(
	ctx context.Context,
	records []*interfaces.ScanStatusRecord,
	itemErrs []error,
	sizesKnown map[int]int64,
	cumulativeEst *int64,
	pendingSignals *[]health.Signal,
) {
	for j, rec := range records {
		if rec == nil || rec.SourceEventID == "" {
			continue
		}
		estSize, skipQuota, earlyErr := w.precheckScanStatusQuotaSize(ctx, rec)
		if earlyErr != nil {
			itemErrs[j] = earlyErr
			continue
		}
		if skipQuota {
			continue
		}
		sizesKnown[j] = estSize
		quotaSev := scanStatusQuotaSeverity(rec.Status)
		qSigs, qErr := w.s.enforceQuotaOn(ctx, w.conn, quotaSev, estSize+*cumulativeEst)
		*pendingSignals = append(*pendingSignals, qSigs...)
		w.updateQuotaCacheFromSignals(qSigs)
		if qErr != nil {
			if !isCriticalSeverity(quotaSev) {
				statusID := deterministicScanStatusID(rec.TenantID, rec.SourceEventID)
				rejTotal, attrDeg, devLost, recErr := w.s.safeRecordRejectedLossOn(ctx, w.conn, rec.TenantID, "detection_scan_status", quotaSev, statusID, "storage_emergency")
				if attrDeg {
					*pendingSignals = append(*pendingSignals, makeAttributionDegradedSignal("rejected_scan_status", devLost))
				}
				*pendingSignals = append(*pendingSignals, health.Signal{
					Type:       health.SignalTypeStorageRejected,
					State:      health.StorageStateRejected,
					Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, qErr),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"rejected_before_commit_total": rejTotal,
						"accounting_recorded":          recErr == nil,
						"tenant_id":                    rec.TenantID,
						"source":                       "detection_scan_status",
						"severity":                     quotaSev,
						"source_event_id":              rec.SourceEventID,
					},
				})
			}
			itemErrs[j] = fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, qErr)
			continue
		}
		*cumulativeEst += estSize
	}
}

func (w *SQLiteGroupWriter) isExistingEventOrDLQNonTx(ctx context.Context, eventID string) bool {
	var tmpDev string
	if err := w.conn.QueryRowContext(ctx, `SELECT device_id FROM events WHERE event_id = ?`, eventID).Scan(&tmpDev); err == nil {
		return true
	}
	if err := w.conn.QueryRowContext(ctx, `SELECT device_id FROM dead_letter_queue WHERE event_id = ?`, eventID).Scan(&tmpDev); err == nil {
		return true
	}
	return false
}

func (w *SQLiteGroupWriter) precheckScanStatusQuotaSize(ctx context.Context, rec *interfaces.ScanStatusRecord) (int64, bool, error) {
	partialJSONBytes, err := marshalScanStatusStringSlice(rec.PartialReasons)
	if err != nil {
		return 0, true, fmt.Errorf("%w: failed to marshal partial_reasons: %w", ErrStoreFailedBeforeCommit, err)
	}
	errorsJSONBytes, err := marshalScanStatusStringSlice(rec.Errors)
	if err != nil {
		return 0, true, fmt.Errorf("%w: failed to marshal errors: %w", ErrStoreFailedBeforeCommit, err)
	}

	estSize := int64(len(partialJSONBytes)+len(errorsJSONBytes)) + 512
	var prevStatus, prevPartial, prevErrs string
	var prevTotal, prevEval, prevSkip, prevTO, prevFindings int
	var prevDurMS int64
	existErr := w.conn.QueryRowContext(ctx, `
		SELECT scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`, rec.TenantID, rec.SourceEventID).Scan(
		&prevStatus, &prevTotal, &prevEval, &prevSkip, &prevTO, &prevFindings,
		&prevPartial, &prevErrs, &prevDurMS,
	)
	if existErr == nil {
		delta := int64(len(partialJSONBytes)+len(errorsJSONBytes)) - int64(len(prevPartial)+len(prevErrs))
		if delta < 64 {
			delta = 64
		}
		estSize = delta
		if prevStatus == rec.Status &&
			prevTotal == rec.TotalRules &&
			prevEval == rec.RulesEvaluated &&
			prevSkip == rec.RulesSkipped &&
			prevTO == rec.RulesTimedOut &&
			prevFindings == rec.FindingsCount &&
			prevPartial == string(partialJSONBytes) &&
			prevErrs == string(errorsJSONBytes) &&
			prevDurMS == rec.DurationMS {
			return estSize, true, nil
		}
	} else if !errors.Is(existErr, sql.ErrNoRows) {
		return 0, true, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, existErr)
	}
	return estSize, false, nil
}

type txBoundStmts struct {
	dupEvent         *sql.Stmt
	dupDLQ           *sql.Stmt
	insertEvent      *sql.Stmt
	upsertScanStatus *sql.Stmt
}

func (w *SQLiteGroupWriter) bindTxStmts(ctx context.Context, tx *sql.Tx) txBoundStmts {
	return txBoundStmts{
		dupEvent:         tx.StmtContext(ctx, w.stmts.dupEvent),
		dupDLQ:           tx.StmtContext(ctx, w.stmts.dupDLQ),
		insertEvent:      tx.StmtContext(ctx, w.stmts.insertEvent),
		upsertScanStatus: tx.StmtContext(ctx, w.stmts.upsertScanStatus),
	}
}

type compactRangeKey struct {
	dev    string
	gen    string
	tenant string
}

type seqTxCache struct {
	s                *SQLiteStorage
	loaded           bool
	nextSeqNo        int64
	activeGenID      string
	dirtySeq         bool
	ensuredWatermark map[string]bool
	dirtyWatermarks  map[string][2]string
	compactRanges    map[compactRangeKey][]int64
}

func newSeqTxCache(s *SQLiteStorage) *seqTxCache {
	return &seqTxCache{
		s:                s,
		ensuredWatermark: make(map[string]bool, 4),
		dirtyWatermarks:  make(map[string][2]string, 4),
		compactRanges:    make(map[compactRangeKey][]int64, 4),
	}
}

func (c *seqTxCache) addCompactRange(dev, gen, tenant string, seq int64) {
	if dev == "" || gen == "" || tenant == "" || seq < 1 {
		return
	}
	k := compactRangeKey{dev: dev, gen: gen, tenant: tenant}
	c.compactRanges[k] = append(c.compactRanges[k], seq)
}

func (c *seqTxCache) flushCompactRanges(ctx context.Context, tx sqlQueryRunner, attr *WriteOpAttribution) error {
	if len(c.compactRanges) == 0 {
		return nil
	}
	for k, seqs := range c.compactRanges {
		if len(seqs) == 0 {
			continue
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		// Coalesce contiguous sequences into [start, end] intervals.
		start := seqs[0]
		end := seqs[0]
		flushInterval := func(sSeq, eSeq int64) error {
			// Try to extend an immediately preceding PENDING_SCAN range for the same (dev, gen, tenant).
			res, err := tx.ExecContext(ctx, `
				UPDATE detection_sequence_ranges
				SET end_seq = ?, updated_at = CURRENT_TIMESTAMP
				WHERE device_id = ? AND stream_generation_id = ? AND tenant_id = ? AND disposition = ? AND end_seq = ?
			`, eSeq, k.dev, k.gen, k.tenant, SequenceDispositionPendingScan, sSeq-1)
			if err != nil {
				return fmt.Errorf("%w: extend compact sequence range: %w", ErrStoreFailedBeforeCommit, err)
			}
			n, _ := res.RowsAffected()
			if n == 0 {
				if _, err := tx.ExecContext(ctx, `
					INSERT OR IGNORE INTO detection_sequence_ranges (
						device_id, stream_generation_id, start_seq, end_seq, tenant_id, disposition, updated_at
					) VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
				`, k.dev, k.gen, sSeq, eSeq, k.tenant, SequenceDispositionPendingScan); err != nil {
					return fmt.Errorf("%w: insert compact sequence range: %w", ErrStoreFailedBeforeCommit, err)
				}
			}
			if attr != nil {
				attr.SequenceLedgerWrites++
			}
			return nil
		}
		for i := 1; i < len(seqs); i++ {
			if seqs[i] == end || seqs[i] == end+1 {
				end = seqs[i]
				continue
			}
			if err := flushInterval(start, end); err != nil {
				return err
			}
			start = seqs[i]
			end = seqs[i]
		}
		if err := flushInterval(start, end); err != nil {
			return err
		}
	}
	clear(c.compactRanges)
	return nil
}

func (c *seqTxCache) ensureAgentState(ctx context.Context, stmts *writerPreparedStmts) error {
	if c.loaded {
		return nil
	}
	err := stmts.selectAgentState.QueryRowContext(ctx).Scan(&c.nextSeqNo, &c.activeGenID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	if c.activeGenID == "" {
		return fmt.Errorf("%w: storage stream_generation_id is missing", ErrStoreFailedBeforeCommit)
	}
	c.loaded = true
	return nil
}

func (c *seqTxCache) flushSeq(ctx context.Context, stmts *writerPreparedStmts) error {
	if !c.dirtySeq {
		return nil
	}
	if _, err := stmts.updateAgentSeq.ExecContext(ctx, c.nextSeqNo); err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	c.dirtySeq = false
	return nil
}

func (c *seqTxCache) markDirtyWatermark(dev, gen string) {
	if dev == "" || gen == "" {
		return
	}
	c.dirtyWatermarks[dev+"\x00"+gen] = [2]string{dev, gen}
}

func (c *seqTxCache) flushWatermarks(ctx context.Context, tx sqlQueryRunner, attr *WriteOpAttribution) error {
	if len(c.dirtyWatermarks) == 0 {
		return nil
	}
	keys := make([]string, 0, len(c.dirtyWatermarks))
	for k := range c.dirtyWatermarks {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		pair := c.dirtyWatermarks[k]
		if _, _, err := c.s.advanceWatermarkTx(ctx, tx, pair[0], pair[1]); err != nil {
			return err
		}
		if attr != nil {
			attr.WatermarkWrites++
		}
	}
	return nil
}

func (w *SQLiteGroupWriter) tryFastGroupCommit(ctx context.Context, batch []*writeOp, prep []unitPrepState) ([]writeOpResult, []health.Signal, error) {
	w.pendingTxAttr = WriteOpAttribution{}
	if _, err := w.conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return nil, nil, fmt.Errorf("%w: begin group transaction: %w", ErrStoreFailedBeforeCommit, err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = w.conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()

	tx := w.conn
	stmts := &w.stmts
	seqCache := newSeqTxCache(w.s)
	results := make([]writeOpResult, len(batch))
	var signals []health.Signal
	var ranScanStatus bool
	var evaluatedPrefixInTx bool

	runEvents := func(list []*events.CanonicalEvent, prepErrs []error, findingToStatusIdx []int) ([]error, map[int]bool, error) {
		itemErrs := make([]error, len(list))
		var skippedScan map[int]bool
		for j, ev := range list {
			if j < len(prepErrs) && prepErrs[j] != nil {
				itemErrs[j] = prepErrs[j]
				if findingToStatusIdx != nil && j < len(findingToStatusIdx) && findingToStatusIdx[j] >= 0 {
					if skippedScan == nil {
						skippedScan = make(map[int]bool)
					}
					skippedScan[findingToStatusIdx[j]] = true
				}
				continue
			}
			sigs, iErr := w.execStoreEventFastInTx(ctx, tx, stmts, seqCache, ev)
			signals = append(signals, sigs...)
			if iErr != nil {
				return nil, nil, iErr
			}
		}
		return itemErrs, skippedScan, nil
	}

	runStatuses := func(records []*interfaces.ScanStatusRecord, prepErrs []error, skippedScan map[int]bool) ([]error, error) {
		if err := seqCache.flushSeq(ctx, stmts); err != nil {
			return nil, err
		}
		itemErrs := make([]error, len(records))
		for j, rec := range records {
			if skippedScan != nil && skippedScan[j] {
				itemErrs[j] = ErrStatusSkippedDueToFindingFailure
				continue
			}
			if j < len(prepErrs) && prepErrs[j] != nil {
				itemErrs[j] = prepErrs[j]
				continue
			}
			sigs, iErr := w.execStoreScanStatusFastInTx(ctx, tx, stmts, seqCache, rec)
			signals = append(signals, sigs...)
			if iErr != nil {
				return nil, iErr
			}
			ranScanStatus = true
		}
		return itemErrs, nil
	}

	for i, op := range batch {
		switch op.kind {
		case opStoreEvents:
			itemErrs, _, iErr := runEvents(op.eventsList, prep[i].storeItemErrs, nil)
			if iErr != nil {
				return nil, signals, iErr
			}
			results[i] = writeOpResult{itemErrs: itemErrs}

		case opStoreScanStatuses:
			itemErrs, iErr := runStatuses(op.scanRecords, prep[i].statusItemErrs, nil)
			if iErr != nil {
				return nil, signals, iErr
			}
			results[i] = writeOpResult{itemErrs: itemErrs}

		case opStoreDetectionBatch:
			fErrs, skippedScan, fErr := runEvents(op.eventsList, prep[i].storeItemErrs, op.findingToStatusIdx)
			if fErr != nil {
				return nil, signals, fErr
			}
			stErrs, sErr := runStatuses(op.scanRecords, prep[i].statusItemErrs, skippedScan)
			if sErr != nil {
				return nil, signals, sErr
			}
			results[i] = writeOpResult{itemErrs: fErrs, secondaryErrs: stErrs}

		case opRemoveEvents:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			evRefsSat, rErr := w.s.removeEventsFastInTx(ctx, tx, op.removeEventIDs)
			if rErr != nil {
				return nil, nil, rErr
			}
			for _, eid := range op.removeEventIDs {
				if eid != "" {
					w.pendingTxAttr.EventDeletes++
				}
			}
			if evRefsSat {
				signals = append(signals, makeEvidenceRefsSaturatedSignal("remove_event"))
			}

		case opCustomTx:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if op.customFn != nil {
				if cErr := op.customFn(ctx, tx); cErr != nil {
					return nil, nil, cErr
				}
			}

		case opForwarderBatch:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if len(op.fwdBatch.RemoveEventIDs) > 0 {
				evRefsSat, rErr := w.s.removeEventsFastInTx(ctx, tx, op.fwdBatch.RemoveEventIDs)
				if rErr != nil {
					return nil, nil, rErr
				}
				for _, eid := range op.fwdBatch.RemoveEventIDs {
					if eid != "" {
						w.pendingTxAttr.EventDeletes++
					}
				}
				if evRefsSat {
					signals = append(signals, makeEvidenceRefsSaturatedSignal("remove_event"))
				}
			}
			for _, ack := range op.fwdBatch.StatusAcks {
				if aErr := w.s.ackScanStatusBatchFastOn(ctx, tx, ack.TenantID, ack.DeviceID, ack.Targets, stmts.loadTransportDev, stmts.ackScanStatus); aErr != nil {
					return nil, nil, aErr
				}
				w.pendingTxAttr.ScanStatusAckUpdates += uint64(len(ack.Targets))
			}
			for _, fail := range op.fwdBatch.StatusFailures {
				if mErr := w.s.markScanStatusTransportFailedFastOn(ctx, tx, w.s.getClock().UTC(), fail.TenantID, fail.Targets, fail.RetryAfter, fail.SendErr, stmts.loadTransportNoDev, stmts.markTransportFailed); mErr != nil {
					return nil, nil, mErr
				}
				w.pendingTxAttr.ScanStatusRetryUpdates += uint64(len(fail.Targets))
			}
			for _, conf := range op.fwdBatch.StatusConflicts {
				if cErr := w.s.markScanStatusTransportConflictInTx(ctx, tx, conf.TenantID, conf.StatusID, conf.PayloadSHA256, conf.Reason); cErr != nil {
					return nil, nil, cErr
				}
				w.pendingTxAttr.ScanStatusConflictUpdates++
			}
			for _, perm := range op.fwdBatch.StatusPermanentFailures {
				if pErr := w.s.markScanStatusTransportPermanentFailureInTx(ctx, tx, perm.TenantID, perm.StatusID, perm.PayloadSHA256, perm.TerminalState, perm.Reason); pErr != nil {
					return nil, nil, pErr
				}
				w.pendingTxAttr.ScanStatusPermFailUpdates++
			}
			results[i] = writeOpResult{
				fwdResult: ForwarderBatchResult{
					StatusAckErrs:           make([]error, len(op.fwdBatch.StatusAcks)),
					StatusFailureErrs:       make([]error, len(op.fwdBatch.StatusFailures)),
					StatusConflictErrs:      make([]error, len(op.fwdBatch.StatusConflicts)),
					StatusPermanentFailErrs: make([]error, len(op.fwdBatch.StatusPermanentFailures)),
				},
			}

		case opAckScanStatusSingle:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if aErr := w.s.ackScanStatusSingleInTx(ctx, tx, op.statusID); aErr != nil {
				return nil, nil, aErr
			}
			w.pendingTxAttr.ScanStatusAckUpdates++

		case opAckScanStatuses:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if aErr := w.s.ackScanStatusBatchFastOn(ctx, tx, op.tenantID, op.deviceID, op.ackTargets, stmts.loadTransportDev, stmts.ackScanStatus); aErr != nil {
				return nil, nil, aErr
			}
			w.pendingTxAttr.ScanStatusAckUpdates += uint64(len(op.ackTargets))

		case opMarkScanStatusFailed:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if mErr := w.s.markScanStatusTransportFailedFastOn(ctx, tx, w.s.getClock().UTC(), op.tenantID, op.ackTargets, op.retryAfter, op.sendErr, stmts.loadTransportNoDev, stmts.markTransportFailed); mErr != nil {
				return nil, nil, mErr
			}
			w.pendingTxAttr.ScanStatusRetryUpdates += uint64(len(op.ackTargets))

		case opMarkScanStatusConflict:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if cErr := w.s.markScanStatusTransportConflictInTx(ctx, tx, op.tenantID, op.statusID, op.payloadSHA256, op.reason); cErr != nil {
				return nil, nil, cErr
			}
			w.pendingTxAttr.ScanStatusConflictUpdates++

		case opMarkScanStatusPermanentFailure:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if pErr := w.s.markScanStatusTransportPermanentFailureInTx(ctx, tx, op.tenantID, op.statusID, op.payloadSHA256, op.terminalState, op.reason); pErr != nil {
				return nil, nil, pErr
			}
			w.pendingTxAttr.ScanStatusPermFailUpdates++

		case opMoveToDLQ:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			evRefsSat, dErr := w.execMoveToDLQInTx(ctx, tx, op)
			if dErr != nil {
				return nil, nil, dErr
			}
			w.pendingTxAttr.DLQMoves++
			if evRefsSat {
				signals = append(signals, makeEvidenceRefsSaturatedSignal(op.dlqSignalSource))
			}

		case opMarkEventFailed:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if fErr := w.s.markEventFailedInTx(ctx, tx, w.s.getClock().UTC(), op.failEventID, op.retryAfter); fErr != nil {
				return nil, nil, fErr
			}
			w.pendingTxAttr.EventRetryUpdates++

		case opRecordExternalLoss:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			attrDeg, devLost, _, emptyCommit, lErr := w.s.recordExternalLossBatchInTx(ctx, tx, op.lossBatch, op.sidecarBatch)
			if lErr != nil {
				return nil, nil, lErr
			}
			if !emptyCommit {
				w.pendingTxAttr.LossAccountingWrites++
			}
			if !emptyCommit && attrDeg {
				signals = append(signals, makeAttributionDegradedSignal("external_loss_batch", devLost))
			}

		case opRecordSidecarLoss:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			attrDeg, devLost, alreadyApplied, emptyCommit, lErr := w.s.recordExternalLossBatchInTx(ctx, tx, op.lossBatch, op.sidecarBatch)
			if lErr != nil {
				return nil, nil, lErr
			}
			if !emptyCommit && w.s.testFaultInjectSidecarCommit != nil {
				if injErr := w.s.testFaultInjectSidecarCommit(); injErr != nil {
					return nil, nil, fmt.Errorf("injected sidecar commit fault: %w", injErr)
				}
			}
			if !emptyCommit {
				w.pendingTxAttr.LossAccountingWrites++
			}
			if !alreadyApplied && !emptyCommit && attrDeg {
				signals = append(signals, makeAttributionDegradedSignal("external_loss_sidecar", devLost))
			}
			results[i] = writeOpResult{alreadyApplied: alreadyApplied}

		case opRecordSidecarCorruption:
			if err := seqCache.flushSeq(ctx, stmts); err != nil {
				return nil, signals, err
			}
			if cErr := recordSidecarCorruptionOn(ctx, tx); cErr != nil {
				return nil, nil, cErr
			}
			w.pendingTxAttr.LossAccountingWrites++
			signals = append(signals, makeAttributionDegradedSignal("external_loss_sidecar_corrupt", false))
		}
	}

	if err := seqCache.flushSeq(ctx, stmts); err != nil {
		return nil, signals, err
	}
	if err := seqCache.flushCompactRanges(ctx, tx, &w.pendingTxAttr); err != nil {
		return nil, nil, err
	}
	if err := seqCache.flushWatermarks(ctx, tx, &w.pendingTxAttr); err != nil {
		return nil, signals, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	if ranScanStatus {
		if prefixSig, pErr := w.s.evaluatePrefixBlockageSignalOn(ctx, tx, "store_scan_status"); pErr == nil && prefixSig != nil {
			if prefixSig.State == health.StorageStatePrefixBlocked || (w.s.healthTracker != nil && w.s.healthTracker.isPrefixBlocked()) {
				signals = append(signals, *prefixSig)
				evaluatedPrefixInTx = true
			}
		}
	}

	if w.s.testFaultInjectWriterTxCommit != nil {
		if injErr := w.s.testFaultInjectWriterTxCommit(); injErr != nil {
			return nil, nil, fmt.Errorf("%w: injected writer tx commit fault: %w", ErrStoreUncertain, injErr)
		}
	}

	if _, cErr := w.conn.ExecContext(ctx, "COMMIT"); cErr != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrStoreUncertain, cErr)
	}
	committed = true
	var hasStoreBatch, hasDetection, hasRemove, hasForwarder, hasScanStatus, hasOther bool
	for i, op := range batch {
		if i < len(results) && results[i].err != nil {
			continue
		}
		w.pendingTxAttr.WriteOpsCommitted++
		switch op.kind {
		case opStoreEvents:
			hasStoreBatch = true
		case opStoreDetectionBatch:
			hasDetection = true
		case opRemoveEvents:
			hasRemove = true
		case opForwarderBatch:
			hasForwarder = true
		case opStoreScanStatuses:
			hasScanStatus = true
		default:
			hasOther = true
		}
	}
	if hasStoreBatch {
		w.pendingTxAttr.StoreBatchTxCount = 1
	}
	if hasDetection {
		w.pendingTxAttr.StoreDetectionTxCount = 1
	}
	if hasRemove {
		w.pendingTxAttr.RemoveEventsTxCount = 1
	}
	if hasForwarder {
		w.pendingTxAttr.CommitForwarderTxCount = 1
	}
	if hasScanStatus {
		w.pendingTxAttr.ScanStatusTxCount = 1
	}
	if hasOther {
		w.pendingTxAttr.OtherTxCount = 1
	}
	combo := txCombinationLabel(hasStoreBatch, hasDetection, hasRemove, hasForwarder, hasScanStatus, hasOther)
	w.pendingTxAttr.TxCombinationCounts = map[string]uint64{combo: 1}
	w.diagMu.Lock()
	addWriteAttribution(&w.attr, w.pendingTxAttr)
	w.diagMu.Unlock()
	if w.s.testFaultInjectWriterAfterCommit != nil {
		if afterErr := w.s.testFaultInjectWriterAfterCommit(); afterErr != nil {
			return nil, signals, fmt.Errorf("%w: %w", ErrStoreUncertain, afterErr)
		}
	}

	if !evaluatedPrefixInTx && w.s.healthTracker != nil && w.s.healthTracker.isPrefixBlocked() {
		if prefixSig, pErr := w.s.evaluatePrefixBlockageSignalOn(ctx, w.conn, "store_commit"); pErr == nil && prefixSig != nil {
			signals = append(signals, *prefixSig)
		}
	}
	return results, signals, nil
}

func (w *SQLiteGroupWriter) executeWithSavepoints(ctx context.Context, batch []*writeOp, prep []unitPrepState, origSnaps [][]eventIdentitySnapshot) ([]writeOpResult, []health.Signal) {
	results := make([]writeOpResult, len(batch))
	for i, op := range batch {
		switch op.kind {
		case opStoreEvents:
			results[i].itemErrs = make([]error, len(op.eventsList))
		case opStoreScanStatuses:
			results[i].itemErrs = make([]error, len(op.scanRecords))
		case opStoreDetectionBatch:
			results[i].itemErrs = make([]error, len(op.eventsList))
			results[i].secondaryErrs = make([]error, len(op.scanRecords))
		case opForwarderBatch:
			results[i].fwdResult = ForwarderBatchResult{
				StatusAckErrs:           make([]error, len(op.fwdBatch.StatusAcks)),
				StatusFailureErrs:       make([]error, len(op.fwdBatch.StatusFailures)),
				StatusConflictErrs:      make([]error, len(op.fwdBatch.StatusConflicts)),
				StatusPermanentFailErrs: make([]error, len(op.fwdBatch.StatusPermanentFailures)),
			}
		}
	}

	tx, err := w.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		failErr := fmt.Errorf("%w: begin savepoint group transaction: %w", ErrStoreFailedBeforeCommit, err)
		for i, op := range batch {
			results[i] = failOpResult(op, failErr, prep[i])
		}
		return results, nil
	}
	defer tx.Rollback()

	stmts := w.bindTxStmts(ctx, tx)

	failedEvents := make(map[tenantEventKey]error)
	failedEventAnyTenant := make(map[string][]tenantEventKey)
	failedStatuses := make(map[tenantStatusKey]error)
	failedStatusAnyTenant := make(map[string][]tenantStatusKey)

	recordFailedEvent := func(tenantID, eventID string, cause error) {
		k := tenantEventKey{tenantID: tenantID, eventID: eventID}
		if _, exists := failedEvents[k]; !exists {
			failedEvents[k] = cause
			failedEventAnyTenant[eventID] = append(failedEventAnyTenant[eventID], k)
		}
	}
	recordFailedStatus := func(tenantID, statusID string, cause error) {
		k := tenantStatusKey{tenantID: tenantID, statusID: statusID}
		if _, exists := failedStatuses[k]; !exists {
			failedStatuses[k] = cause
			failedStatusAnyTenant[statusID] = append(failedStatusAnyTenant[statusID], k)
		}
	}

	lookupFailedEvent := func(tenantID, eventID string) (error, bool) {
		if eventID == "" {
			return nil, false
		}
		if err, ok := failedEvents[tenantEventKey{tenantID: tenantID, eventID: eventID}]; ok {
			return err, true
		}
		if tenantID == "" {
			keys := failedEventAnyTenant[eventID]
			if len(keys) == 1 {
				return failedEvents[keys[0]], true
			}
		} else if err, ok := failedEvents[tenantEventKey{tenantID: "", eventID: eventID}]; ok {
			return err, true
		}
		return nil, false
	}

	lookupFailedStatus := func(tenantID, statusID string) (error, bool) {
		if statusID == "" {
			return nil, false
		}
		if err, ok := failedStatuses[tenantStatusKey{tenantID: tenantID, statusID: statusID}]; ok {
			return err, true
		}
		if tenantID == "" {
			keys := failedStatusAnyTenant[statusID]
			if len(keys) == 1 {
				return failedStatuses[keys[0]], true
			}
		}
		return nil, false
	}

	var spIdx int
	var pendingSignals []health.Signal

	runSavepointEvents := func(batchIdx int, eventsList []*events.CanonicalEvent, prepErrs []error, itemErrs []error, findingToStatusIdx []int) map[int]bool {
		var skippedScan map[int]bool
		markSkipped := func(j int) {
			if findingToStatusIdx != nil && j < len(findingToStatusIdx) && findingToStatusIdx[j] >= 0 {
				if skippedScan == nil {
					skippedScan = make(map[int]bool)
				}
				skippedScan[findingToStatusIdx[j]] = true
			}
		}
		for j, ev := range eventsList {
			if prepErrs[j] != nil {
				itemErrs[j] = prepErrs[j]
				if ev != nil && ev.EventID != "" {
					recordFailedEvent(ev.TenantID, ev.EventID, itemErrs[j])
				}
				markSkipped(j)
				continue
			}
			if ev == nil {
				itemErrs[j] = fmt.Errorf("%w: nil canonical event", ErrStoreFailedBeforeCommit)
				markSkipped(j)
				continue
			}
			// Parity Gap 5: Check whether any evidence source event of a standalone finding failed in this batch.
			if ev.Category == "detection/finding" && ev.Metadata != nil {
				var depErr error
				for _, srcID := range extractStringSlice(ev.Metadata["evidence_event_ids"]) {
					if prevErr, bad := lookupFailedEvent(ev.TenantID, srcID); bad {
						depErr = fmt.Errorf("%w: prerequisite evidence event %s failed in same batch: %v",
							ErrStoreFailedBeforeCommit, srcID, prevErr)
						break
					}
				}
				if depErr != nil {
					itemErrs[j] = depErr
					recordFailedEvent(ev.TenantID, ev.EventID, depErr)
					markSkipped(j)
					continue
				}
			}

			spIdx++
			spName := fmt.Sprintf("sp_op_%d", spIdx)
			if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
				iErr := fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, spErr)
				itemErrs[j] = iErr
				recordFailedEvent(ev.TenantID, ev.EventID, iErr)
				markSkipped(j)
				continue
			}
			sigs, iErr := w.execStoreEventInTx(ctx, tx, stmts, ev)
			if iErr != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
				_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
				if batchIdx < len(origSnaps) && j < len(origSnaps[batchIdx]) {
					ev.DeviceID = origSnaps[batchIdx][j].devID
					ev.StreamGenerationID = origSnaps[batchIdx][j].genID
					ev.SeqNo = origSnaps[batchIdx][j].seqNo
				}
				pendingSignals = append(pendingSignals, sigs...)
				itemErrs[j] = iErr
				recordFailedEvent(ev.TenantID, ev.EventID, iErr)
				markSkipped(j)
				continue
			}
			if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
				iErr := fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, relErr)
				itemErrs[j] = iErr
				recordFailedEvent(ev.TenantID, ev.EventID, iErr)
				markSkipped(j)
				continue
			}
			pendingSignals = append(pendingSignals, sigs...)
		}
		return skippedScan
	}

	runSavepointStatuses := func(records []*interfaces.ScanStatusRecord, prepErrs []error, itemErrs []error, skippedScan map[int]bool) {
		for j, rec := range records {
			if skippedScan != nil && skippedScan[j] {
				itemErrs[j] = ErrStatusSkippedDueToFindingFailure
				if rec != nil && rec.SourceEventID != "" {
					recordFailedStatus(rec.TenantID, deterministicScanStatusID(rec.TenantID, rec.SourceEventID), ErrStatusSkippedDueToFindingFailure)
				}
				continue
			}
			if prepErrs[j] != nil {
				itemErrs[j] = prepErrs[j]
				if rec != nil && rec.SourceEventID != "" {
					recordFailedStatus(rec.TenantID, deterministicScanStatusID(rec.TenantID, rec.SourceEventID), itemErrs[j])
				}
				continue
			}
			if rec == nil || rec.SourceEventID == "" {
				itemErrs[j] = fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
				continue
			}
			statusID := deterministicScanStatusID(rec.TenantID, rec.SourceEventID)
			if prevErr, bad := lookupFailedEvent(rec.TenantID, rec.SourceEventID); bad {
				depErr := fmt.Errorf("%w: prerequisite source event %s failed in same batch: %v",
					ErrStoreFailedBeforeCommit, rec.SourceEventID, prevErr)
				itemErrs[j] = depErr
				recordFailedStatus(rec.TenantID, statusID, depErr)
				continue
			}

			spIdx++
			spName := fmt.Sprintf("sp_op_%d", spIdx)
			if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
				iErr := fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, spErr)
				itemErrs[j] = iErr
				recordFailedStatus(rec.TenantID, statusID, iErr)
				continue
			}
			sigs, iErr := w.execStoreScanStatusInTx(ctx, tx, stmts, rec)
			if iErr != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
				_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
				pendingSignals = append(pendingSignals, sigs...)
				itemErrs[j] = iErr
				recordFailedStatus(rec.TenantID, statusID, iErr)
				continue
			}
			if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
				iErr := fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, relErr)
				itemErrs[j] = iErr
				recordFailedStatus(rec.TenantID, statusID, iErr)
				continue
			}
			pendingSignals = append(pendingSignals, sigs...)
		}
	}

	runSavepointRemoveIDs := func(ids []string) error {
		var depErr error
		for _, eid := range ids {
			if eid == "" {
				continue
			}
			evTenant := w.lookupEventTenantInTx(ctx, tx, eid)
			if prevErr, bad := lookupFailedEvent(evTenant, eid); bad {
				var existsInDB int
				_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, eid).Scan(&existsInDB)
				if existsInDB == 0 || evTenant != "" {
					depErr = fmt.Errorf("%w: prerequisite event %s failed in same batch: %v",
						ErrStoreFailedBeforeCommit, eid, prevErr)
					break
				}
			}
		}
		if depErr != nil {
			return depErr
		}
		spIdx++
		spName := fmt.Sprintf("sp_op_%d", spIdx)
		if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
			return spErr
		}
		evRefsSat, rErr := w.s.removeEventsFastInTx(ctx, tx, ids)
		if rErr != nil {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
			return rErr
		}
		if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
			return relErr
		}
		if evRefsSat {
			pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("remove_event"))
		}
		return nil
	}

	runSavepointAckBatch := func(tenantID, deviceID string, ackTargets []interfaces.ScanStatusAckTarget) error {
		for _, tgt := range ackTargets {
			sid := strings.TrimSpace(tgt.StatusID)
			if sid == "" {
				continue
			}
			if prevErr, bad := lookupFailedStatus(tenantID, sid); bad {
				return fmt.Errorf("%w: prerequisite scan status %s failed in same batch: %v",
					ErrStoreFailedBeforeCommit, sid, prevErr)
			}
			var srcEvID string
			_ = tx.QueryRowContext(ctx, `SELECT source_event_id FROM detection_scan_status WHERE status_id = ? AND tenant_id = ?`,
				sid, tenantID).Scan(&srcEvID)
			if prevErr, bad := lookupFailedEvent(tenantID, srcEvID); bad {
				return fmt.Errorf("%w: prerequisite source event %s failed in same batch: %v",
					ErrStoreFailedBeforeCommit, srcEvID, prevErr)
			}
		}
		spIdx++
		spName := fmt.Sprintf("sp_op_%d", spIdx)
		if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
			return spErr
		}
		if aErr := w.s.ackScanStatusBatchInTx(ctx, tx, tenantID, deviceID, ackTargets); aErr != nil {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
			return aErr
		}
		if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
			return relErr
		}
		return nil
	}

	for i, op := range batch {
		switch op.kind {
		case opStoreEvents:
			runSavepointEvents(i, op.eventsList, prep[i].storeItemErrs, results[i].itemErrs, nil)

		case opStoreScanStatuses:
			runSavepointStatuses(op.scanRecords, prep[i].statusItemErrs, results[i].itemErrs, nil)

		case opStoreDetectionBatch:
			skippedScan := runSavepointEvents(i, op.eventsList, prep[i].storeItemErrs, results[i].itemErrs, op.findingToStatusIdx)
			runSavepointStatuses(op.scanRecords, prep[i].statusItemErrs, results[i].secondaryErrs, skippedScan)

		case opRemoveEvents:
			results[i] = writeOpResult{err: runSavepointRemoveIDs(op.removeEventIDs)}

		case opForwarderBatch:
			if len(op.fwdBatch.RemoveEventIDs) > 0 {
				results[i].fwdResult.RemoveErr = runSavepointRemoveIDs(op.fwdBatch.RemoveEventIDs)
			}
			for k, ack := range op.fwdBatch.StatusAcks {
				results[i].fwdResult.StatusAckErrs[k] = runSavepointAckBatch(ack.TenantID, ack.DeviceID, ack.Targets)
			}
			for k, fail := range op.fwdBatch.StatusFailures {
				spIdx++
				spName := fmt.Sprintf("sp_op_%d", spIdx)
				if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
					results[i].fwdResult.StatusFailureErrs[k] = spErr
					continue
				}
				if mErr := w.s.markScanStatusTransportFailedInTx(ctx, tx, w.s.getClock().UTC(), fail.TenantID, fail.Targets, fail.RetryAfter, fail.SendErr); mErr != nil {
					_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
					_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
					results[i].fwdResult.StatusFailureErrs[k] = mErr
					continue
				}
				if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
					results[i].fwdResult.StatusFailureErrs[k] = relErr
				}
			}
			for k, conf := range op.fwdBatch.StatusConflicts {
				spIdx++
				spName := fmt.Sprintf("sp_op_%d", spIdx)
				if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
					results[i].fwdResult.StatusConflictErrs[k] = spErr
					continue
				}
				if cErr := w.s.markScanStatusTransportConflictInTx(ctx, tx, conf.TenantID, conf.StatusID, conf.PayloadSHA256, conf.Reason); cErr != nil {
					_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
					_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
					results[i].fwdResult.StatusConflictErrs[k] = cErr
					continue
				}
				if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
					results[i].fwdResult.StatusConflictErrs[k] = relErr
				}
			}
			for k, perm := range op.fwdBatch.StatusPermanentFailures {
				spIdx++
				spName := fmt.Sprintf("sp_op_%d", spIdx)
				if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
					results[i].fwdResult.StatusPermanentFailErrs[k] = spErr
					continue
				}
				if pErr := w.s.markScanStatusTransportPermanentFailureInTx(ctx, tx, perm.TenantID, perm.StatusID, perm.PayloadSHA256, perm.TerminalState, perm.Reason); pErr != nil {
					_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
					_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
					results[i].fwdResult.StatusPermanentFailErrs[k] = pErr
					continue
				}
				if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
					results[i].fwdResult.StatusPermanentFailErrs[k] = relErr
				}
			}

		case opAckScanStatusSingle:
			if prevErr, bad := lookupFailedStatus("", op.statusID); bad {
				results[i] = writeOpResult{err: fmt.Errorf("%w: prerequisite scan status %s failed in same batch: %v", ErrStoreFailedBeforeCommit, op.statusID, prevErr)}
				continue
			}
			if srcEv, srcTen := w.lookupScanStatusSourceInTx(ctx, tx, "", op.statusID); srcEv != "" {
				if prevErr, bad := lookupFailedEvent(srcTen, srcEv); bad {
					results[i] = writeOpResult{err: fmt.Errorf("%w: prerequisite source event %s failed in same batch: %v", ErrStoreFailedBeforeCommit, srcEv, prevErr)}
					continue
				}
			}
			spIdx++
			spName := fmt.Sprintf("sp_op_%d", spIdx)
			if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
				results[i] = writeOpResult{err: spErr}
				continue
			}
			if aErr := w.s.ackScanStatusSingleInTx(ctx, tx, op.statusID); aErr != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
				_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
				results[i] = writeOpResult{err: aErr}
				continue
			}
			if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
				results[i] = writeOpResult{err: relErr}
			}

		case opAckScanStatuses:
			results[i] = writeOpResult{err: runSavepointAckBatch(op.tenantID, op.deviceID, op.ackTargets)}

		case opMoveToDLQ:
			dlqTenant := parsePayloadForLoss(op.dlqPayload).TenantID
			if prevErr, bad := lookupFailedEvent(dlqTenant, op.dlqEventID); bad {
				results[i] = writeOpResult{err: fmt.Errorf("%w: prerequisite event %s failed in same batch: %v",
					ErrStoreFailedBeforeCommit, op.dlqEventID, prevErr)}
				continue
			}
			spIdx++
			spName := fmt.Sprintf("sp_op_%d", spIdx)
			if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
				results[i] = writeOpResult{err: spErr}
				continue
			}
			evRefsSat, dErr := w.execMoveToDLQInTx(ctx, tx, op)
			if dErr != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
				_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
				results[i] = writeOpResult{err: dErr}
				continue
			}
			if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
				results[i] = writeOpResult{err: relErr}
				continue
			}
			if evRefsSat {
				pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal(op.dlqSignalSource))
			}

		default:
			spIdx++
			spName := fmt.Sprintf("sp_op_%d", spIdx)
			if _, spErr := tx.ExecContext(ctx, "SAVEPOINT "+spName); spErr != nil {
				results[i] = writeOpResult{err: spErr}
				continue
			}
			res, sigs, sErr := w.execSingleOtherOpInTx(ctx, tx, op)
			if sErr != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
				_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
				results[i] = writeOpResult{err: sErr}
				continue
			}
			if _, relErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
				results[i] = writeOpResult{err: relErr}
				continue
			}
			results[i] = res
			pendingSignals = append(pendingSignals, sigs...)
		}
	}

	if w.s.testFaultInjectWriterTxCommit != nil {
		if injErr := w.s.testFaultInjectWriterTxCommit(); injErr != nil {
			unc := fmt.Errorf("%w: injected writer tx commit fault: %w", ErrStoreUncertain, injErr)
			restoreBatchEvents(batch, origSnaps)
			for i, op := range batch {
				results[i] = markUncertainCommitResult(op, results[i], unc)
			}
			return results, nil
		}
	}

	if cErr := tx.Commit(); cErr != nil {
		unc := fmt.Errorf("%w: %w", ErrStoreUncertain, cErr)
		restoreBatchEvents(batch, origSnaps)
		for i, op := range batch {
			results[i] = markUncertainCommitResult(op, results[i], unc)
		}
		return results, nil
	}
	w.recordCommittedBatchAttribution(batch, results)

	if w.s.testFaultInjectWriterAfterCommit != nil {
		if afterErr := w.s.testFaultInjectWriterAfterCommit(); afterErr != nil {
			unc := fmt.Errorf("%w: %w", ErrStoreUncertain, afterErr)
			for i, op := range batch {
				results[i] = markUncertainCommitResult(op, results[i], unc)
			}
			return results, pendingSignals
		}
	}

	if w.s.healthTracker != nil && w.s.healthTracker.isPrefixBlocked() {
		if prefixSig, pErr := w.s.evaluatePrefixBlockageSignalOn(ctx, w.conn, "store_commit"); pErr == nil && prefixSig != nil {
			pendingSignals = append(pendingSignals, *prefixSig)
		}
	}
	return results, pendingSignals
}

func failOpResult(op *writeOp, err error, prep unitPrepState) writeOpResult {
	switch op.kind {
	case opStoreEvents:
		errs := make([]error, len(op.eventsList))
		for j := range errs {
			if j < len(prep.storeItemErrs) && prep.storeItemErrs[j] != nil {
				errs[j] = prep.storeItemErrs[j]
			} else {
				errs[j] = err
			}
		}
		return writeOpResult{itemErrs: errs}
	case opStoreScanStatuses:
		errs := make([]error, len(op.scanRecords))
		for j := range errs {
			if j < len(prep.statusItemErrs) && prep.statusItemErrs[j] != nil {
				errs[j] = prep.statusItemErrs[j]
			} else {
				errs[j] = err
			}
		}
		return writeOpResult{itemErrs: errs}
	case opStoreDetectionBatch:
		fErrs := make([]error, len(op.eventsList))
		for j := range fErrs {
			if j < len(prep.storeItemErrs) && prep.storeItemErrs[j] != nil {
				fErrs[j] = prep.storeItemErrs[j]
			} else {
				fErrs[j] = err
			}
		}
		sErrs := make([]error, len(op.scanRecords))
		for j := range sErrs {
			if j < len(prep.statusItemErrs) && prep.statusItemErrs[j] != nil {
				sErrs[j] = prep.statusItemErrs[j]
			} else {
				sErrs[j] = err
			}
		}
		return writeOpResult{itemErrs: fErrs, secondaryErrs: sErrs}
	case opForwarderBatch:
		return writeOpResult{err: err}
	default:
		return writeOpResult{err: err}
	}
}

func markUncertainCommitResult(op *writeOp, cur writeOpResult, unc error) writeOpResult {
	switch op.kind {
	case opStoreEvents:
		for j := range cur.itemErrs {
			if cur.itemErrs[j] == nil {
				cur.itemErrs[j] = unc
			}
		}
		return cur
	case opStoreScanStatuses:
		for j := range cur.itemErrs {
			if cur.itemErrs[j] == nil {
				cur.itemErrs[j] = unc
			}
		}
		return cur
	case opStoreDetectionBatch:
		for j := range cur.itemErrs {
			if cur.itemErrs[j] == nil {
				cur.itemErrs[j] = unc
			}
		}
		for j := range cur.secondaryErrs {
			if cur.secondaryErrs[j] == nil {
				cur.secondaryErrs[j] = unc
			}
		}
		return cur
	case opForwarderBatch:
		if len(op.fwdBatch.RemoveEventIDs) > 0 && cur.fwdResult.RemoveErr == nil {
			cur.fwdResult.RemoveErr = unc
		}
		for j := range cur.fwdResult.StatusAckErrs {
			if cur.fwdResult.StatusAckErrs[j] == nil {
				cur.fwdResult.StatusAckErrs[j] = unc
			}
		}
		for j := range cur.fwdResult.StatusFailureErrs {
			if cur.fwdResult.StatusFailureErrs[j] == nil {
				cur.fwdResult.StatusFailureErrs[j] = unc
			}
		}
		for j := range cur.fwdResult.StatusConflictErrs {
			if cur.fwdResult.StatusConflictErrs[j] == nil {
				cur.fwdResult.StatusConflictErrs[j] = unc
			}
		}
		for j := range cur.fwdResult.StatusPermanentFailErrs {
			if cur.fwdResult.StatusPermanentFailErrs[j] == nil {
				cur.fwdResult.StatusPermanentFailErrs[j] = unc
			}
		}
		return cur
	default:
		if cur.err == nil {
			cur.err = unc
		}
		return cur
	}
}

func (w *SQLiteGroupWriter) lookupEventTenantInTx(ctx context.Context, tx *sql.Tx, eventID string) string {
	var payload string
	if err := tx.QueryRowContext(ctx, `SELECT payload FROM events WHERE event_id = ?`, eventID).Scan(&payload); err == nil {
		return parsePayloadForLoss(payload).TenantID
	}
	return ""
}

func (w *SQLiteGroupWriter) lookupScanStatusSourceInTx(ctx context.Context, tx *sql.Tx, tenantID, statusID string) (string, string) {
	var srcEv, tenID string
	if tenantID != "" {
		if err := tx.QueryRowContext(ctx, `SELECT source_event_id, tenant_id FROM detection_scan_status WHERE status_id = ? AND tenant_id = ?`,
			statusID, tenantID).Scan(&srcEv, &tenID); err == nil {
			return srcEv, tenID
		}
		return "", tenantID
	}
	if err := tx.QueryRowContext(ctx, `SELECT source_event_id, tenant_id FROM detection_scan_status WHERE status_id = ? LIMIT 1`,
		statusID).Scan(&srcEv, &tenID); err == nil {
		return srcEv, tenID
	}
	return "", ""
}

func (w *SQLiteGroupWriter) execSingleOtherOpInTx(ctx context.Context, tx *sql.Tx, op *writeOp) (writeOpResult, []health.Signal, error) {
	var signals []health.Signal
	switch op.kind {
	case opMarkScanStatusFailed:
		return writeOpResult{}, signals, w.s.markScanStatusTransportFailedInTx(ctx, tx, w.s.getClock().UTC(), op.tenantID, op.ackTargets, op.retryAfter, op.sendErr)
	case opMarkScanStatusConflict:
		return writeOpResult{}, signals, w.s.markScanStatusTransportConflictInTx(ctx, tx, op.tenantID, op.statusID, op.payloadSHA256, op.reason)
	case opMarkScanStatusPermanentFailure:
		return writeOpResult{}, signals, w.s.markScanStatusTransportPermanentFailureInTx(ctx, tx, op.tenantID, op.statusID, op.payloadSHA256, op.terminalState, op.reason)
	case opMarkEventFailed:
		return writeOpResult{}, signals, w.s.markEventFailedInTx(ctx, tx, w.s.getClock().UTC(), op.failEventID, op.retryAfter)
	case opRecordExternalLoss:
		attrDeg, devLost, _, emptyCommit, lErr := w.s.recordExternalLossBatchInTx(ctx, tx, op.lossBatch, op.sidecarBatch)
		if lErr != nil {
			return writeOpResult{}, nil, lErr
		}
		if !emptyCommit && attrDeg {
			signals = append(signals, makeAttributionDegradedSignal("external_loss_batch", devLost))
		}
		return writeOpResult{}, signals, nil
	case opRecordSidecarLoss:
		attrDeg, devLost, alreadyApplied, emptyCommit, lErr := w.s.recordExternalLossBatchInTx(ctx, tx, op.lossBatch, op.sidecarBatch)
		if lErr != nil {
			return writeOpResult{}, nil, lErr
		}
		if !emptyCommit && w.s.testFaultInjectSidecarCommit != nil {
			if injErr := w.s.testFaultInjectSidecarCommit(); injErr != nil {
				return writeOpResult{}, nil, fmt.Errorf("injected sidecar commit fault: %w", injErr)
			}
		}
		if !alreadyApplied && !emptyCommit && attrDeg {
			signals = append(signals, makeAttributionDegradedSignal("external_loss_sidecar", devLost))
		}
		return writeOpResult{alreadyApplied: alreadyApplied}, signals, nil
	case opRecordSidecarCorruption:
		if cErr := recordSidecarCorruptionOn(ctx, tx); cErr != nil {
			return writeOpResult{}, nil, cErr
		}
		signals = append(signals, makeAttributionDegradedSignal("external_loss_sidecar_corrupt", false))
		return writeOpResult{}, signals, nil
	default:
		return writeOpResult{}, nil, fmt.Errorf("unsupported writer op kind %d", op.kind)
	}
}

func (w *SQLiteGroupWriter) execMoveToDLQInTx(ctx context.Context, tx sqlQueryRunner, op *writeOp) (bool, error) {
	devID := op.dlqDeviceID
	genID := op.dlqStreamGenID
	seqNo := op.dlqSeqNo
	if devID == "" || genID == "" || seqNo == 0 {
		var colDev, colGen string
		var colSeq int64
		if err := tx.QueryRowContext(ctx, `SELECT device_id, COALESCE(stream_generation_id, ''), seq_no FROM events WHERE event_id = ?`, op.dlqEventID).Scan(&colDev, &colGen, &colSeq); err == nil {
			if devID == "" {
				devID = colDev
			}
			if genID == "" {
				genID = colGen
			}
			if seqNo == 0 {
				seqNo = colSeq
			}
		}
	}
	if devID == "" {
		devID = w.s.deviceID
	}
	if genID == "" {
		genID = w.s.currentStreamGenerationID()
	}
	return w.s.moveRawToDLQInTx(ctx, tx, op.dlqEventID, devID, genID, seqNo, op.dlqPayload, op.dlqFailureType, op.dlqFailureReason)
}

func (w *SQLiteGroupWriter) execStoreEventFastInTx(ctx context.Context, tx sqlQueryRunner, stmts *writerPreparedStmts, seqCache *seqTxCache, event *events.CanonicalEvent) ([]health.Signal, error) {
	if event == nil {
		return nil, fmt.Errorf("%w: nil canonical event", ErrStoreFailedBeforeCommit)
	}
	if event.EventID == "" {
		return nil, fmt.Errorf("%w: event_id must not be empty", ErrStoreFailedBeforeCommit)
	}

	var existingDev, existingGen, existingPayload string
	var existingSeqNo int64

	err := stmts.dupEvent.QueryRowContext(ctx, event.EventID).Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return nil, verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in events")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	err = stmts.dupDLQ.QueryRowContext(ctx, event.EventID).Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return nil, verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in DLQ")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if event.DeviceID != "" && event.DeviceID != w.s.deviceID {
		return nil, fmt.Errorf("%w: integrity error: event device_id %q does not match authoritative device_id %q",
			ErrStoreFailedBeforeCommit, event.DeviceID, w.s.deviceID)
	}

	if err := seqCache.ensureAgentState(ctx, stmts); err != nil {
		return nil, err
	}
	activeGenID := seqCache.activeGenID
	if event.StreamGenerationID != "" && event.StreamGenerationID != activeGenID {
		return nil, fmt.Errorf("%w: integrity error: event stream_generation_id %q does not match active stream generation %q",
			ErrStoreFailedBeforeCommit, event.StreamGenerationID, activeGenID)
	}

	event.DeviceID = w.s.deviceID
	event.StreamGenerationID = activeGenID
	event.SeqNo = seqCache.nextSeqNo

	payloadBytes, err := event.Serialize()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	payloadStr := string(payloadBytes)

	if _, err := stmts.insertEvent.ExecContext(ctx, event.EventID, w.s.deviceID, activeGenID, event.SeqNo, event.Severity, payloadStr); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	if event.Category == "detection/finding" {
		w.pendingTxAttr.FindingInserts++
	} else {
		w.pendingTxAttr.EventInserts++
	}

	var signals []health.Signal
	if event.Category == "detection/finding" && event.Metadata != nil {
		evIDs := extractStringSlice(event.Metadata["evidence_event_ids"])
		evRefsSaturated, idxErr := w.s.indexFindingEvidenceTx(ctx, tx, event.EventID, event.TenantID, event.Severity, evIDs)
		if idxErr != nil {
			return nil, fmt.Errorf("%w: failed to index finding evidence refs: %w", ErrStoreFailedBeforeCommit, idxErr)
		}
		w.pendingTxAttr.EvidenceRefWrites += uint64(len(evIDs))
		if evRefsSaturated {
			signals = append(signals, makeEvidenceRefsSaturatedSignal("finding_index"))
		}
	}

	seqCache.nextSeqNo++
	seqCache.dirtySeq = true

	streamKey := w.s.deviceID + "\x00" + activeGenID
	ensured := seqCache.ensuredWatermark[streamKey]
	if !ensured {
		if _, wErr := stmts.insertWatermark.ExecContext(ctx, w.s.deviceID, activeGenID); wErr != nil {
			return nil, fmt.Errorf("%w: initialize watermark row: %w", ErrStoreFailedBeforeCommit, wErr)
		}
		seqCache.ensuredWatermark[streamKey] = true
	}
	disposition := initialDispositionForEvent(event)
	if w.experimentalCompactSeqRanges.Load() && disposition == SequenceDispositionPendingScan {
		// Opt-in compact sequence-range mode: coalesce per-tx PENDING_SCAN sequences into detection_sequence_ranges.
		seqCache.addCompactRange(w.s.deviceID, activeGenID, event.TenantID, event.SeqNo)
	} else {
		if _, sErr := stmts.insertSeqState.ExecContext(ctx, w.s.deviceID, activeGenID, event.SeqNo, event.TenantID, event.EventID, disposition); sErr != nil {
			return nil, fmt.Errorf("%w: insert sequence disposition state: %w", ErrStoreFailedBeforeCommit, sErr)
		}
		w.pendingTxAttr.SequenceLedgerWrites++
	}
	if disposition == SequenceDispositionNonScannable {
		seqCache.markDirtyWatermark(w.s.deviceID, activeGenID)
	}

	if w.s.testFaultInjectCommit != nil {
		if err := w.s.testFaultInjectCommit(); err != nil {
			return nil, fmt.Errorf("%w: test injected fault: %w", ErrStoreUncertain, err)
		}
	}

	return signals, nil
}

func (w *SQLiteGroupWriter) execStoreEventInTx(ctx context.Context, tx *sql.Tx, stmts txBoundStmts, event *events.CanonicalEvent) ([]health.Signal, error) {
	if event == nil {
		return nil, fmt.Errorf("%w: nil canonical event", ErrStoreFailedBeforeCommit)
	}
	if event.EventID == "" {
		return nil, fmt.Errorf("%w: event_id must not be empty", ErrStoreFailedBeforeCommit)
	}

	var existingDev, existingGen, existingPayload string
	var existingSeqNo int64

	err := stmts.dupEvent.QueryRowContext(ctx, event.EventID).Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return nil, verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in events")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	err = stmts.dupDLQ.QueryRowContext(ctx, event.EventID).Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return nil, verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in DLQ")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if event.DeviceID != "" && event.DeviceID != w.s.deviceID {
		return nil, fmt.Errorf("%w: integrity error: event device_id %q does not match authoritative device_id %q",
			ErrStoreFailedBeforeCommit, event.DeviceID, w.s.deviceID)
	}

	var nextSeqNo int64
	var activeGenID string
	err = tx.QueryRowContext(ctx, "SELECT next_seq_no, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1").Scan(&nextSeqNo, &activeGenID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	if activeGenID == "" {
		return nil, fmt.Errorf("%w: storage stream_generation_id is missing", ErrStoreFailedBeforeCommit)
	}
	if event.StreamGenerationID != "" && event.StreamGenerationID != activeGenID {
		return nil, fmt.Errorf("%w: integrity error: event stream_generation_id %q does not match active stream generation %q",
			ErrStoreFailedBeforeCommit, event.StreamGenerationID, activeGenID)
	}

	event.DeviceID = w.s.deviceID
	event.StreamGenerationID = activeGenID
	event.SeqNo = nextSeqNo

	payloadBytes, err := event.Serialize()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	payloadStr := string(payloadBytes)

	if _, err := stmts.insertEvent.ExecContext(ctx, event.EventID, w.s.deviceID, activeGenID, event.SeqNo, event.Severity, payloadStr); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	var signals []health.Signal
	if event.Category == "detection/finding" && event.Metadata != nil {
		evIDs := extractStringSlice(event.Metadata["evidence_event_ids"])
		evRefsSaturated, idxErr := w.s.indexFindingEvidenceTx(ctx, tx, event.EventID, event.TenantID, event.Severity, evIDs)
		if idxErr != nil {
			return nil, fmt.Errorf("%w: failed to index finding evidence refs: %w", ErrStoreFailedBeforeCommit, idxErr)
		}
		if evRefsSaturated {
			signals = append(signals, makeEvidenceRefsSaturatedSignal("finding_index"))
		}
	}

	if _, err := tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = next_seq_no + 1 WHERE id = 1"); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if err := w.s.recordStoredSequenceStateTx(ctx, tx, w.s.deviceID, activeGenID, event); err != nil {
		return nil, err
	}

	if w.s.testFaultInjectCommit != nil {
		if err := w.s.testFaultInjectCommit(); err != nil {
			return nil, fmt.Errorf("%w: test injected fault: %w", ErrStoreUncertain, err)
		}
	}

	return signals, nil
}

func (w *SQLiteGroupWriter) execStoreScanStatusFastInTx(ctx context.Context, tx sqlQueryRunner, stmts *writerPreparedStmts, seqCache *seqTxCache, rec *interfaces.ScanStatusRecord) ([]health.Signal, error) {
	if rec == nil || rec.SourceEventID == "" {
		return nil, fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
	}

	target, valErr := w.s.resolveScanStatusTargetWithStmts(ctx, tx, rec, stmts.resolveSeqTarget, stmts.resolveEventTarget, stmts.resolveDLQTarget)
	if valErr != nil {
		return nil, valErr
	}

	partialReasons := nonNilSlice(rec.PartialReasons)
	partialJSONBytes, err := marshalScanStatusStringSlice(rec.PartialReasons)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to marshal partial_reasons: %w", ErrStoreFailedBeforeCommit, err)
	}
	errs := nonNilSlice(rec.Errors)
	errorsJSONBytes, err := marshalScanStatusStringSlice(rec.Errors)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to marshal errors: %w", ErrStoreFailedBeforeCommit, err)
	}

	statusID := deterministicScanStatusID(rec.TenantID, rec.SourceEventID)
	resolvedDev, resolvedGen, resolvedSeq := rec.DeviceID, rec.StreamGenerationID, rec.SeqNo
	if target.hasStream {
		resolvedDev = target.deviceID
		resolvedGen = target.streamGenID
		resolvedSeq = target.seqNo
	}

	var signals []health.Signal
	boundsCandidate := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           rec.TenantID,
		DeviceID:           resolvedDev,
		StreamGenerationID: resolvedGen,
		SourceEventID:      rec.SourceEventID,
		SourceSeqNo:        resolvedSeq,
		ScanStatus:         rec.Status,
		TotalRules:         rec.TotalRules,
		RulesEvaluated:     rec.RulesEvaluated,
		RulesSkipped:       rec.RulesSkipped,
		RulesTimedOut:      rec.RulesTimedOut,
		FindingsCount:      rec.FindingsCount,
		PartialReasons:     partialReasons,
		Errors:             errs,
		DurationMS:         rec.DurationMS,
	}
	if boundsErr := boundsCandidate.CheckBounds(); boundsErr != nil {
		signals = append(signals, health.Signal{
			Type:       health.SignalTypeStorageRejected,
			State:      health.StorageStateRejected,
			Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, boundsErr),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"rejection_cause":       "scan_status_oversized",
				"tenant_id":             rec.TenantID,
				"source_event_id":       rec.SourceEventID,
				"errors_count":          len(errs),
				"partial_reasons_count": len(partialReasons),
				"errors_json_bytes":     len(errorsJSONBytes),
				"partial_json_bytes":    len(partialJSONBytes),
			},
		})
		return signals, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, boundsErr)
	}

	var prevStatus, prevPartial, prevErrs, prevDev, prevGen string
	var prevTotal, prevEval, prevSkip, prevTO, prevFindings int
	var prevSeq, prevDurMS int64
	existErr := stmts.selectScanStatus.QueryRowContext(ctx, rec.TenantID, rec.SourceEventID).Scan(
		&prevStatus, &prevTotal, &prevEval, &prevSkip, &prevTO, &prevFindings,
		&prevPartial, &prevErrs, &prevDurMS, &prevDev, &prevGen, &prevSeq,
	)
	if existErr == nil {
		if prevStatus == rec.Status &&
			prevTotal == rec.TotalRules &&
			prevEval == rec.RulesEvaluated &&
			prevSkip == rec.RulesSkipped &&
			prevTO == rec.RulesTimedOut &&
			prevFindings == rec.FindingsCount &&
			prevPartial == string(partialJSONBytes) &&
			prevErrs == string(errorsJSONBytes) &&
			prevDurMS == rec.DurationMS &&
			prevDev == resolvedDev &&
			prevGen == resolvedGen &&
			prevSeq == resolvedSeq {
			ledgerDone := true
			if target.hasStream {
				var curDisp string
				dispErr := stmts.selectSeqDisp.QueryRowContext(ctx, target.deviceID, target.streamGenID, target.seqNo).Scan(&curDisp)
				if dispErr == nil && curDisp != SequenceDispositionScanned {
					ledgerDone = false
				}
			}
			if ledgerDone {
				return nil, nil
			}
		}
	} else if !errors.Is(existErr, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, existErr)
	}

	writeStmt := stmts.upsertScanStatus
	isInsert := false
	if errors.Is(existErr, sql.ErrNoRows) {
		writeStmt = stmts.insertScanStatus
		isInsert = true
	}
	_, err = writeStmt.ExecContext(ctx,
		statusID,
		rec.SourceEventID,
		rec.TenantID,
		resolvedDev,
		resolvedGen,
		resolvedSeq,
		rec.Status,
		rec.TotalRules,
		rec.RulesEvaluated,
		rec.RulesSkipped,
		rec.RulesTimedOut,
		rec.FindingsCount,
		string(partialJSONBytes),
		string(errorsJSONBytes),
		rec.DurationMS,
	)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to store detection scan status: %w", ErrStoreFailedBeforeCommit, err)
	}
	if isInsert {
		w.pendingTxAttr.ScanStatusInserts++
	} else {
		w.pendingTxAttr.ScanStatusUpserts++
	}

	if target.hasStream {
		if _, err := stmts.markSeqScanned.ExecContext(ctx, rec.Status, target.deviceID, target.streamGenID, target.seqNo, rec.SourceEventID, rec.TenantID, rec.TenantID); err != nil {
			return nil, fmt.Errorf("%w: update sequence disposition to SCANNED: %w", ErrStoreFailedBeforeCommit, err)
		}
		w.pendingTxAttr.SequenceLedgerWrites++
		seqCache.markDirtyWatermark(target.deviceID, target.streamGenID)
	}

	if w.s.testFaultInjectScanStatusCommit != nil {
		if err := w.s.testFaultInjectScanStatusCommit(); err != nil {
			return nil, fmt.Errorf("%w: injected scan status commit fault: %w", ErrStoreUncertain, err)
		}
	}

	return signals, nil
}

func (w *SQLiteGroupWriter) execStoreScanStatusInTx(ctx context.Context, tx *sql.Tx, stmts txBoundStmts, rec *interfaces.ScanStatusRecord) ([]health.Signal, error) {
	if rec == nil || rec.SourceEventID == "" {
		return nil, fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
	}

	target, valErr := w.s.resolveScanStatusTargetOn(ctx, tx, rec)
	if valErr != nil {
		return nil, valErr
	}

	partialReasons := nonNilSlice(rec.PartialReasons)
	partialJSONBytes, err := json.Marshal(partialReasons)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to marshal partial_reasons: %w", ErrStoreFailedBeforeCommit, err)
	}
	errs := nonNilSlice(rec.Errors)
	errorsJSONBytes, err := json.Marshal(errs)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to marshal errors: %w", ErrStoreFailedBeforeCommit, err)
	}

	statusID := deterministicScanStatusID(rec.TenantID, rec.SourceEventID)
	resolvedDev, resolvedGen, resolvedSeq := rec.DeviceID, rec.StreamGenerationID, rec.SeqNo
	if target.hasStream {
		resolvedDev = target.deviceID
		resolvedGen = target.streamGenID
		resolvedSeq = target.seqNo
	}

	var signals []health.Signal
	boundsCandidate := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           rec.TenantID,
		DeviceID:           resolvedDev,
		StreamGenerationID: resolvedGen,
		SourceEventID:      rec.SourceEventID,
		SourceSeqNo:        resolvedSeq,
		ScanStatus:         rec.Status,
		TotalRules:         rec.TotalRules,
		RulesEvaluated:     rec.RulesEvaluated,
		RulesSkipped:       rec.RulesSkipped,
		RulesTimedOut:      rec.RulesTimedOut,
		FindingsCount:      rec.FindingsCount,
		PartialReasons:     partialReasons,
		Errors:             errs,
		DurationMS:         rec.DurationMS,
	}
	if boundsErr := boundsCandidate.CheckBounds(); boundsErr != nil {
		signals = append(signals, health.Signal{
			Type:       health.SignalTypeStorageRejected,
			State:      health.StorageStateRejected,
			Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, boundsErr),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"rejection_cause":       "scan_status_oversized",
				"tenant_id":             rec.TenantID,
				"source_event_id":       rec.SourceEventID,
				"errors_count":          len(errs),
				"partial_reasons_count": len(partialReasons),
				"errors_json_bytes":     len(errorsJSONBytes),
				"partial_json_bytes":    len(partialJSONBytes),
			},
		})
		return signals, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, boundsErr)
	}

	// Idempotent no-op check inside tx (ensuring stream sequence disposition matches too).
	var prevStatus, prevPartial, prevErrs, prevDev, prevGen string
	var prevTotal, prevEval, prevSkip, prevTO, prevFindings int
	var prevSeq, prevDurMS int64
	existErr := tx.QueryRowContext(ctx, `
		SELECT scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0)
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`, rec.TenantID, rec.SourceEventID).Scan(
		&prevStatus, &prevTotal, &prevEval, &prevSkip, &prevTO, &prevFindings,
		&prevPartial, &prevErrs, &prevDurMS, &prevDev, &prevGen, &prevSeq,
	)
	if existErr == nil {
		if prevStatus == rec.Status &&
			prevTotal == rec.TotalRules &&
			prevEval == rec.RulesEvaluated &&
			prevSkip == rec.RulesSkipped &&
			prevTO == rec.RulesTimedOut &&
			prevFindings == rec.FindingsCount &&
			prevPartial == string(partialJSONBytes) &&
			prevErrs == string(errorsJSONBytes) &&
			prevDurMS == rec.DurationMS &&
			prevDev == resolvedDev &&
			prevGen == resolvedGen &&
			prevSeq == resolvedSeq {
			ledgerDone := true
			if target.hasStream {
				var curDisp string
				dispErr := tx.QueryRowContext(ctx, `
					SELECT disposition
					FROM detection_sequence_states
					WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
				`, target.deviceID, target.streamGenID, target.seqNo).Scan(&curDisp)
				if dispErr == nil && curDisp != SequenceDispositionScanned {
					ledgerDone = false
				}
			}
			if ledgerDone {
				return nil, nil
			}
		}
	} else if !errors.Is(existErr, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, existErr)
	}

	_, err = stmts.upsertScanStatus.ExecContext(ctx,
		statusID,
		rec.SourceEventID,
		rec.TenantID,
		resolvedDev,
		resolvedGen,
		resolvedSeq,
		rec.Status,
		rec.TotalRules,
		rec.RulesEvaluated,
		rec.RulesSkipped,
		rec.RulesTimedOut,
		rec.FindingsCount,
		string(partialJSONBytes),
		string(errorsJSONBytes),
		rec.DurationMS,
	)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to store detection scan status: %w", ErrStoreFailedBeforeCommit, err)
	}

	if err := w.s.markSequenceScannedTx(ctx, tx, target, rec.SourceEventID, rec.TenantID, rec.Status); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if w.s.testFaultInjectScanStatusCommit != nil {
		if err := w.s.testFaultInjectScanStatusCommit(); err != nil {
			return nil, fmt.Errorf("%w: injected scan status commit fault: %w", ErrStoreUncertain, err)
		}
	}

	if prefixSig, pErr := w.s.evaluatePrefixBlockageSignalOn(ctx, tx, "store_scan_status"); pErr == nil && prefixSig != nil {
		if prefixSig.State == health.StorageStatePrefixBlocked || (w.s.healthTracker != nil && w.s.healthTracker.isPrefixBlocked()) {
			signals = append(signals, *prefixSig)
		}
	}
	return signals, nil
}

func txCombinationLabel(hasStore, hasDet, hasRem, hasFwd, hasSS, hasOther bool) string {
	var parts []string
	if hasStore {
		parts = append(parts, "STORE")
	}
	if hasDet {
		parts = append(parts, "DETECTION")
	}
	if hasSS {
		parts = append(parts, "SCAN_STATUS")
	}
	if hasFwd {
		parts = append(parts, "FORWARDER")
	}
	if hasRem {
		parts = append(parts, "REMOVE")
	}
	if hasOther || len(parts) == 0 {
		parts = append(parts, "OTHER")
	}
	return strings.Join(parts, " + ")
}
