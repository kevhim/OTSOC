package interfaces

import (
	"context"
	"errors"

	"redcyberfox/pkg/events"
)

// ErrScanStatusNotFound indicates no terminal scan status exists for the requested tenant/event.
var ErrScanStatusNotFound = errors.New("scan status not found")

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
}

// ScanStatusStore is an optional storage capability that routes detection scan status
// persistence through the storage engine's lock and quota boundary instead of raw SQL.
type ScanStatusStore interface {
	StoreScanStatus(ctx context.Context, rec *ScanStatusRecord) error
	GetScanStatusRecord(ctx context.Context, tenantID, sourceEventID string) (*ScanStatusRecord, error)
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
