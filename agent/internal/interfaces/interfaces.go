package interfaces

import (
	"context"
	"errors"

	"redcyberfox/pkg/events"
)

// ErrScanStatusNotFound indicates no terminal scan status exists for the requested tenant/event
// and no historical status compaction or unresolved sequence retirement obscures its absence.
var ErrScanStatusNotFound = errors.New("scan status not found")

// Slice 4 scan-status outcome sentinels distinguishing missing/interrupted, pruned,
// non-scannable, compacted, legacy-unresolved, and indeterminate post-compaction outcomes
// without ever fabricating COMPLETE_NO_FINDINGS.
var (
	ErrScanStatusCompacted              = errors.New("scan status compacted")
	ErrScanStatusMissingOrInterrupted   = errors.New("scan status missing or interrupted")
	ErrScanStatusPendingScan            = errors.New("scan status pending or interrupted before completion")
	ErrScanStatusPrunedUnscanned        = errors.New("scan status unavailable: source event pruned before scan")
	ErrScanStatusNonScannable           = errors.New("scan status not applicable: event category is non-scannable")
	ErrScanStatusLegacyUnresolved       = errors.New("scan status unavailable: legacy unresolved sequence or gap")
	ErrScanStatusUnavailableOrCompacted = errors.New("scan status unavailable or compacted")
)

// Stopper represents any component that can be gracefully stopped and returns an error.
type Stopper interface {
	Stop() error
}

type Collector interface {
	Start(ctx context.Context, out chan<- *events.CanonicalEvent) error
	Stop() error
}

type Storage interface {
	Init(ctx context.Context) error
	Store(ctx context.Context, event *events.CanonicalEvent) error
	GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error)
	RemoveEvent(ctx context.Context, eventID string) error
	MarkFailed(ctx context.Context, eventID string, retryAfter int, err error) error
	MoveToDLQ(ctx context.Context, event *events.CanonicalEvent, failureType, failureReason string) error
	GetDeviceID() string
	Close() error
}

// StreamIdentityProvider exposes durable endpoint stream generation identity.
type StreamIdentityProvider interface {
	GetDeviceID() string
	GetStreamGenerationID() string
}

// ScanStatusRecord captures a terminal detection scan status payload across package boundaries
// so storage backends can serialize and quota-govern status writes alongside event writes.
type ScanStatusRecord struct {
	StatusID           string
	Status             string
	SourceEventID      string
	TenantID           string
	DeviceID           string
	StreamGenerationID string
	SeqNo              int64
	TotalRules         int
	RulesEvaluated     int
	RulesSkipped       int
	RulesTimedOut      int
	FindingsCount      int
	PartialReasons     []string
	DurationMS         int64
	Errors             []string
	StatusAcked        bool
	StatusAckedAt      string
}

// ScanStatusStore is an optional storage capability that routes detection scan status
// persistence through the storage engine's lock and quota boundary instead of raw SQL.
type ScanStatusStore interface {
	StoreScanStatus(ctx context.Context, rec *ScanStatusRecord) error
	GetScanStatusRecord(ctx context.Context, tenantID, sourceEventID string) (*ScanStatusRecord, error)
}

const (
	ScanStatusOutcomeFound                  = "FOUND"
	ScanStatusOutcomeCompacted              = "COMPACTED"
	ScanStatusOutcomePendingScan            = "PENDING_SCAN"
	ScanStatusOutcomePrunedUnscanned        = "PRUNED_UNSCANNED"
	ScanStatusOutcomeNonScannable           = "NON_SCANNABLE"
	ScanStatusOutcomeLegacyUnresolved       = "LEGACY_UNRESOLVED"
	ScanStatusOutcomeUnavailableOrCompacted = "UNAVAILABLE_OR_COMPACTED"
	ScanStatusOutcomeNotFound               = "NOT_FOUND"
)

// ScanStatusLookup describes the exact durable outcome of querying a source event's scan status.
type ScanStatusLookup struct {
	Outcome            string            `json:"outcome"`
	Record             *ScanStatusRecord `json:"record,omitempty"`
	StatusID           string            `json:"status_id,omitempty"`
	SourceEventID      string            `json:"source_event_id"`
	TenantID           string            `json:"tenant_id"`
	DeviceID           string            `json:"device_id,omitempty"`
	StreamGenerationID string            `json:"stream_generation_id,omitempty"`
	SeqNo              int64             `json:"seq_no,omitempty"`
	StatusAcked        bool              `json:"status_acked,omitempty"`
	CompactedStatus    string            `json:"compacted_status,omitempty"`
	RollupBucketRef    string            `json:"rollup_bucket_ref,omitempty"`
}

// ScanStatusAckStore enforces separate transport acknowledgment on scan-status records
// by their independent status_id, isolated from source-event RemoveEvent(source_event_id).
type ScanStatusAckStore interface {
	AckScanStatus(ctx context.Context, statusID string) error
	IsScanStatusCompactable(ctx context.Context, tenantID, sourceEventID string) (bool, error)
}

// ScanStatusLookupProvider resolves distinguishable scan-status outcomes across live rows,
// sequence dispositions, non-scannable categories, and retired/compacted history.
type ScanStatusLookupProvider interface {
	LookupScanStatus(ctx context.Context, tenantID, sourceEventID string) (*ScanStatusLookup, error)
}

const (
	ScanStatusTransportStatePending            = "PENDING"
	ScanStatusTransportStateRetryWait          = "RETRY_WAIT"
	ScanStatusTransportStateRetryExhausted     = "RETRY_EXHAUSTED"
	ScanStatusTransportStateConflict           = "CONFLICT"
	ScanStatusTransportStatePermanentOversized = "PERMANENT_OVERSIZED"
	ScanStatusTransportStatePermanentRejected  = "PERMANENT_REJECTED"
	ScanStatusTransportStateAcked              = "ACKED"
)

// ScanStatusTransportLifecycleItem captures diagnostic metadata for a non-ACKed status row.
type ScanStatusTransportLifecycleItem struct {
	StatusID       string `json:"status_id"`
	TenantID       string `json:"tenant_id"`
	DeviceID       string `json:"device_id"`
	SourceEventID  string `json:"source_event_id"`
	TransportState string `json:"transport_state"`
	AttemptCount   int    `json:"transport_attempt_count"`
	NextAttemptAt  string `json:"next_transport_attempt_at,omitempty"`
	LastError      string `json:"last_transport_error,omitempty"`
	ConflictReason string `json:"transport_conflict_reason,omitempty"`
}

// ScanStatusTransportLifecycleSummary exposes bounded observability over transport retries,
// permanent oversized/rejected failures, conflicts, and committed acknowledgements.
type ScanStatusTransportLifecycleSummary struct {
	PendingRows            int64                              `json:"pending_rows"`
	RetryWaitRows          int64                              `json:"retry_wait_rows"`
	RetryExhaustedRows     int64                              `json:"retry_exhausted_rows"`
	ConflictRows           int64                              `json:"conflict_rows"`
	PermanentOversizedRows int64                              `json:"permanent_oversized_rows"`
	PermanentRejectedRows  int64                              `json:"permanent_rejected_rows"`
	AckedRows              int64                              `json:"acked_rows"`
	MaxAutoRetryAttempts   int                                `json:"max_auto_retry_attempts"`
	Samples                []ScanStatusTransportLifecycleItem `json:"samples,omitempty"`
}

// ScanStatusAckTarget binds a status_id to the exact immutable canonical payload digest
// transmitted to central storage so concurrent local mutations never receive stale ACKs,
// stale retry backoffs, or stale conflict/failure marks.
type ScanStatusAckTarget struct {
	StatusID      string
	PayloadSHA256 string
}

// ScanStatusTransportStore supports dedicated scan-status forwarding, bounded retry backoff,
// explicit permanent failure/conflict states, and post-commit ACK strictly separate from RemoveEvent.
type ScanStatusTransportStore interface {
	GetPendingScanStatuses(ctx context.Context, limit int) ([]*events.DurableScanStatus, error)
	AckScanStatusBatch(ctx context.Context, tenantID, deviceID string, acked []ScanStatusAckTarget) error
	MarkScanStatusTransportFailed(ctx context.Context, tenantID string, targets []ScanStatusAckTarget, retryAfter int, err error) error
	MarkScanStatusTransportConflict(ctx context.Context, tenantID, statusID, payloadSHA256, reason string) error
	MarkScanStatusTransportPermanentFailure(ctx context.Context, tenantID, statusID, payloadSHA256, terminalState, reason string) error
}

// ScanStatusLifecycleManager provides operator-auditable inspection and explicit remediation retry
// over terminally failed/conflicted scan statuses without silently deleting durable evidence.
type ScanStatusLifecycleManager interface {
	InspectScanStatusTransportLifecycle(ctx context.Context, sampleLimit int) (*ScanStatusTransportLifecycleSummary, error)
	RecoverScanStatusesForRetry(ctx context.Context, tenantID string, targetStates, statusIDs []string) (int64, error)
}

// ExternalLossRecord describes a telemetry drop or governor suppression occurring upstream of SQLiteStorage
// (such as bounded queue overflow or resource-governor collector throttling).
type ExternalLossRecord struct {
	DeviceID   string `json:"device_id,omitempty"`
	TenantID   string `json:"tenant_id"`
	Source     string `json:"source"`
	Severity   string `json:"severity"`
	LossKind   string `json:"loss_kind,omitempty"`
	EventID    string `json:"event_id,omitempty"`
	LossReason string `json:"loss_reason"`
	Count      int64  `json:"count"`
}

// ExternalLossSink accepts non-blocking drop notifications outside SQLite/queue locks.
type ExternalLossSink interface {
	ReportExternalDrop(rec ExternalLossRecord)
}

// ExternalLossRecorder persists batched external drop counts durably into storage.
type ExternalLossRecorder interface {
	RecordExternalLossBatch(ctx context.Context, batch []ExternalLossRecord) error
}

type Forwarder interface {
	Start(ctx context.Context) error
	Stop() error
}

type Governor interface {
	Start(ctx context.Context) error
	Stop() error
}
