package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

const (
	// WriterModeDisabledLegacySync identifies the default legacy unbatched synchronous storage path.
	WriterModeDisabledLegacySync = "disabled_legacy_sync"
	// WriterModeSQLiteGroupWriter identifies the opt-in Strategy C SQLiteGroupWriter runtime path.
	WriterModeSQLiteGroupWriter = "sqlite_group_writer_enabled"

	// DefaultGroupWriterQueueCap is the owner-approved (Decision B) writer mailbox capacity.
	DefaultGroupWriterQueueCap = 256
	// DefaultGroupWriterMaxBatchSize is the owner-approved (Decision C) maximum ops per group commit.
	DefaultGroupWriterMaxBatchSize = 64
	// DefaultGroupWriterLinger is the owner-approved (Decision D) writer coalescing linger window.
	DefaultGroupWriterLinger = 15 * time.Millisecond
	// DefaultGroupWriterAccumulationWait is the owner-approved (Decision E) maximum batch accumulation
	// window measured from the oldest eligible operation. It is NOT an end-to-end event latency SLA.
	DefaultGroupWriterAccumulationWait = 50 * time.Millisecond
	// DefaultGroupWriterQuotaCheckEveryOps amortizes multi-PRAGMA footprint checks safely under 85% quota.
	DefaultGroupWriterQuotaCheckEveryOps = 32
	// DefaultGroupWriterShutdownDrainTimeout is the owner-approved (Decision H) bounded shutdown drain
	// attempt deadline. Expiry stops new admissions and reports incomplete drain without closing s.db early.
	DefaultGroupWriterShutdownDrainTimeout = 10 * time.Second
	// DefaultIngestBatchSize bounds caller micro-batch dequeue size in ingestion.Engine within 50ms.
	DefaultIngestBatchSize = 32
	// DefaultGroupWriterPageSize sets SQLite page_size=1024 on newly created databases (page_count == 0)
	// when SQLiteGroupWriter is explicitly enabled, reducing random-UUID B-tree index WAL write amplification.
	DefaultGroupWriterPageSize = 1024
)

var (
	// ErrGroupWriterClosing indicates the bounded group writer is shutting down and stopped accepting new work.
	ErrGroupWriterClosing = errors.New("sqlite group writer closing")
	// ErrGroupWriterDrainIncomplete indicates the bounded shutdown drain attempt deadline expired before all
	// queued work drained; the writer still exited cleanly before s.db.Close() to preserve DB safety.
	ErrGroupWriterDrainIncomplete = errors.New("sqlite group writer shutdown drain incomplete")
)

// GroupWriterConfig configures the production SQLiteGroupWriter feature toggle and approved bounds.
// Enabled defaults strictly to false until explicitly enabled by operator configuration.
type GroupWriterConfig struct {
	Enabled              bool
	QueueCap             int
	MaxBatchSize         int
	Linger               time.Duration
	MaxAccumulationWait  time.Duration
	QuotaCheckEveryOps   int
	ShutdownDrainTimeout time.Duration
	// PageSize optionally configures SQLite PRAGMA page_size on new empty databases (page_count == 0)
	// when GroupWriter is enabled (supported: 0 = SQLite default, 1024, 2048, 4096). Existing DBs are untouched.
	PageSize int
	// WALAutoCheckpoint optionally configures PRAGMA wal_autocheckpoint on the DB/writer connection.
	// When 0 on an enabled writer, normalizes proportionally to ~4 MiB / page_size (e.g. 4000 @ 1024, 2000 @ 2048, 1000 @ 4096).
	WALAutoCheckpoint int
}

// DefaultGroupWriterConfig returns the authorized production defaults with batching disabled by default.
func DefaultGroupWriterConfig() GroupWriterConfig {
	return GroupWriterConfig{
		Enabled:              false,
		QueueCap:             DefaultGroupWriterQueueCap,
		MaxBatchSize:         DefaultGroupWriterMaxBatchSize,
		Linger:               DefaultGroupWriterLinger,
		MaxAccumulationWait:  DefaultGroupWriterAccumulationWait,
		QuotaCheckEveryOps:   DefaultGroupWriterQuotaCheckEveryOps,
		ShutdownDrainTimeout: DefaultGroupWriterShutdownDrainTimeout,
	}
}

func (c GroupWriterConfig) normalized() GroupWriterConfig {
	def := DefaultGroupWriterConfig()
	out := c
	if out.QueueCap <= 0 {
		out.QueueCap = def.QueueCap
	}
	if out.MaxBatchSize <= 0 {
		out.MaxBatchSize = def.MaxBatchSize
	}
	if out.Linger <= 0 {
		out.Linger = def.Linger
	}
	if out.MaxAccumulationWait <= 0 {
		out.MaxAccumulationWait = def.MaxAccumulationWait
	}
	if out.QuotaCheckEveryOps <= 0 {
		out.QuotaCheckEveryOps = def.QuotaCheckEveryOps
	}
	if out.ShutdownDrainTimeout <= 0 {
		out.ShutdownDrainTimeout = def.ShutdownDrainTimeout
	}
	if out.Enabled && out.PageSize == 0 {
		out.PageSize = DefaultGroupWriterPageSize
	}
	return out
}

// Validate rejects unsafe out-of-range overrides while allowing the disabled default config.
func (c GroupWriterConfig) Validate() error {
	if c.QueueCap < 0 || c.MaxBatchSize < 0 || c.Linger < 0 || c.MaxAccumulationWait < 0 || c.QuotaCheckEveryOps < 0 || c.ShutdownDrainTimeout < 0 || c.WALAutoCheckpoint < 0 {
		return fmt.Errorf("invalid negative parameter in GroupWriterConfig: %+v", c)
	}
	switch c.PageSize {
	case 0, 1024, 2048, 4096:
	default:
		return fmt.Errorf("invalid PageSize %d in GroupWriterConfig (supported: 0, 1024, 2048, 4096)", c.PageSize)
	}
	return nil
}

// WriteOpAttribution breaks down committed SQLite mutations by operation/table and WAL/DB growth.
type WriteOpAttribution struct {
	EventInserts              uint64 `json:"event_inserts"`
	FindingInserts            uint64 `json:"finding_inserts"`
	EventDeletes              uint64 `json:"event_deletes"`
	EventRetryUpdates         uint64 `json:"event_retry_updates"`
	DLQMoves                  uint64 `json:"dlq_moves"`
	ScanStatusInserts         uint64 `json:"scan_status_inserts"`
	ScanStatusUpserts         uint64 `json:"scan_status_upserts"`
	ScanStatusAckUpdates      uint64 `json:"scan_status_ack_updates"`
	ScanStatusRetryUpdates    uint64 `json:"scan_status_retry_updates"`
	ScanStatusConflictUpdates uint64 `json:"scan_status_conflict_updates"`
	ScanStatusPermFailUpdates uint64 `json:"scan_status_perm_fail_updates"`
	EvidenceRefWrites         uint64 `json:"evidence_ref_writes"`
	EvidenceRefCompactions    uint64 `json:"evidence_ref_compactions"`
	SequenceLedgerWrites      uint64 `json:"sequence_ledger_writes"`
	WatermarkWrites           uint64 `json:"watermark_writes"`
	LossAccountingWrites      uint64 `json:"loss_accounting_writes"`
	WALCheckpointsObserved    uint64 `json:"wal_checkpoints_observed"`
	WALBytesGrownTotal        uint64 `json:"wal_bytes_grown_total"`
	WALFramesWrittenEst       uint64 `json:"wal_frames_written_est"`
	DBBytesGrownTotal         uint64 `json:"db_bytes_grown_total"`
	WALPageSize               int64  `json:"wal_page_size"`
	WALAutoCheckpointFrames   int    `json:"wal_auto_checkpoint_frames"`
	// Committed SQLite transactions containing each operation category (at most +1 per physical tx).
	// A shared transaction increments each applicable category once, never double-counting physical commits.
	StoreBatchTxCount      uint64 `json:"store_batch_tx_count"`
	StoreDetectionTxCount  uint64 `json:"store_detection_tx_count"`
	RemoveEventsTxCount    uint64 `json:"remove_events_tx_count"`
	CommitForwarderTxCount uint64 `json:"commit_forwarder_tx_count"`
	ScanStatusTxCount      uint64 `json:"scan_status_tx_count"`
	OtherTxCount           uint64 `json:"other_tx_count"`
	// Exact per-physical-transaction category-combination histogram: sum(values) == CommitCount.
	TxCombinationCounts map[string]uint64 `json:"tx_combination_counts,omitempty"`
	// Per-category-combination WAL bytes grown (serialized writer tx attribution; sum == WALBytesGrownTotal).
	TxWALBytesByCombo map[string]uint64 `json:"tx_wal_bytes_by_combo,omitempty"`
	// Operation-level lifecycle counters.
	WriteOpsSubmitted    uint64 `json:"write_ops_submitted"`
	WriteOpsCommitted    uint64 `json:"write_ops_committed"`
	RolledBackOps        uint64 `json:"rolled_back_ops"`
	SavepointIsolatedOps uint64 `json:"savepoint_isolated_ops"`
	UncertainCommits     uint64 `json:"uncertain_commits"`
}

// TableFootprint reports exact B-tree page count and byte footprint for one SQLite table or index via dbstat.
type TableFootprint struct {
	Name  string `json:"name"`
	Pages int64  `json:"pages"`
	Bytes int64  `json:"bytes"`
}

// GroupWriterDiagnostics exposes live writer mode, queue depth, accumulation vs commit latency,
// quota check amortization, and bounded shutdown completeness without mutating storage.
type GroupWriterDiagnostics struct {
	Mode                          string             `json:"mode"`
	Enabled                       bool               `json:"enabled"`
	Active                        bool               `json:"active"`
	QueueCap                      int                `json:"queue_cap"`
	QueueDepth                    int                `json:"queue_depth"`
	MaxObservedQueueDepth         int                `json:"max_observed_queue_depth"`
	MaxBatchSize                  int                `json:"max_batch_size"`
	LingerMS                      int64              `json:"linger_ms"`
	MaxAccumulationWaitMS         int64              `json:"max_accumulation_wait_ms"`
	CommitCount                   uint64             `json:"commit_count"`
	GroupCoalescedBatches         uint64             `json:"group_coalesced_batches"`
	SavepointFallbacks            uint64             `json:"savepoint_fallbacks"`
	QuotaChecksExecuted           uint64             `json:"quota_checks_executed"`
	OperationsCommittedTotal      uint64             `json:"operations_committed_total"`
	OpsPerTxAvg                   float64            `json:"ops_per_tx_avg"`
	AvgAccumulationWaitMS         float64            `json:"avg_accumulation_wait_ms"`
	MaxAccumulationWaitObservedMS float64            `json:"max_accumulation_wait_observed_ms"`
	AvgQueueWaitMS                float64            `json:"avg_queue_wait_ms"`
	MaxQueueWaitMS                float64            `json:"max_queue_wait_ms"`
	LastCommitLatencyMS           float64            `json:"last_commit_latency_ms"`
	AvgCommitLatencyMS            float64            `json:"avg_commit_latency_ms"`
	MaxCommitLatencyMS            float64            `json:"max_commit_latency_ms"`
	ShutdownAttempted             bool               `json:"shutdown_attempted"`
	ShutdownIncomplete            bool               `json:"shutdown_incomplete"`
	ShutdownError                 string             `json:"shutdown_error,omitempty"`
	Attribution                   WriteOpAttribution `json:"attribution"`
}

// CoordinatedBatchStore is an optional storage capability implemented by SQLiteStorage when
// SQLiteGroupWriter is enabled, returning per-item durability outcomes strictly after tx.Commit().
type CoordinatedBatchStore interface {
	StoreBatch(ctx context.Context, eventsList []*events.CanonicalEvent) ([]error, error)
}

// BatchEventRemover is an optional storage capability allowing Forwarder to coalesce HTTP 202
// removals cleanly via SQLiteGroupWriter without altering HTTP/ACK decoupling.
type BatchEventRemover interface {
	RemoveEventsBatch(ctx context.Context, eventIDs []string) error
}

// BatchScanStatusStore is an optional storage capability for grouped scan status commits.
type BatchScanStatusStore interface {
	StoreScanStatusBatch(ctx context.Context, records []*interfaces.ScanStatusRecord) ([]error, error)
}

// ErrStatusSkippedDueToFindingFailure indicates a scan status in a coordinated detection batch was
// intentionally skipped inside StoreDetectionBatch because its sibling finding failed persistence and
// the caller must recompute and persist the FAILED scan status separately.
var ErrStatusSkippedDueToFindingFailure = errors.New("scan status skipped due to sibling finding persistence failure")

// CoordinatedDetectionBatchStore is an optional storage capability allowing detection.Engine.EvaluateBatch
// to persist positive findings and terminal scan status records atomically in a single SQLite group commit.
type CoordinatedDetectionBatchStore interface {
	StoreDetectionBatch(ctx context.Context, findings []*events.CanonicalEvent, findingToStatusIdx []int, records []*interfaces.ScanStatusRecord) ([]error, []error, error)
}

// ForwarderStatusAck groups committed scan status acknowledgements for one batch.
type ForwarderStatusAck struct {
	TenantID string
	DeviceID string
	Targets  []interfaces.ScanStatusAckTarget
}

// ForwarderStatusFailure groups transient scan status transport failure updates for one batch.
type ForwarderStatusFailure struct {
	TenantID   string
	Targets    []interfaces.ScanStatusAckTarget
	RetryAfter int
	SendErr    error
}

// ForwarderStatusConflict represents a scan status transport conflict update.
type ForwarderStatusConflict struct {
	TenantID      string
	StatusID      string
	PayloadSHA256 string
	Reason        string
}

// ForwarderStatusPermanentFailure represents a terminal non-retryable scan status failure update.
type ForwarderStatusPermanentFailure struct {
	TenantID      string
	StatusID      string
	PayloadSHA256 string
	TerminalState string
	Reason        string
}

// ForwarderMutationBatch bundles accepted event removals and scan status transport mutations
// accumulated in one Forwarder run cycle so they execute inside a single SQLite transaction.
type ForwarderMutationBatch struct {
	RemoveEventIDs          []string
	StatusAcks              []ForwarderStatusAck
	StatusFailures          []ForwarderStatusFailure
	StatusConflicts         []ForwarderStatusConflict
	StatusPermanentFailures []ForwarderStatusPermanentFailure
}

// ForwarderBatchResult reports per-operation outcomes matching ForwarderMutationBatch fields.
type ForwarderBatchResult struct {
	RemoveErr               error
	StatusAckErrs           []error
	StatusFailureErrs       []error
	StatusConflictErrs      []error
	StatusPermanentFailErrs []error
}

// CoordinatedForwarderBatchStore is an optional storage capability allowing Forwarder to commit
// event deletions alongside scan status ACKs/retry updates in one SQLite group transaction.
type CoordinatedForwarderBatchStore interface {
	CommitForwarderBatch(ctx context.Context, batch ForwarderMutationBatch) (ForwarderBatchResult, error)
}

// GroupWriterController exposes writer activation state, flush barriers, diagnostics, and bounded close.
type GroupWriterController interface {
	WriterEnabled() bool
	WriterMode() string
	WriterDiagnostics() GroupWriterDiagnostics
	FlushGroupWriter(ctx context.Context) error
	PreStorageCloseFlush(ctx context.Context, bridge *ExternalLossBridge) error
	CloseWithContext(ctx context.Context) error
}
