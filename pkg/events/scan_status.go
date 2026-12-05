package events

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	// Explicit per-status payload bounds derived from MaxRulesLoaded (64) and maxIngestBodyBytes (1 MiB):
	// allows up to 2 errors/rule (eval + persistence) with 8 KiB diagnostics while keeping any single
	// canonical status <= 128 KiB (1/8 of the 1 MiB ingest frame and < 0.26% of 50 MiB SQLite quota).
	MaxScanStatusPartialReasonsCount      = 16
	MaxScanStatusPartialReasonBytes       = 256
	MaxScanStatusPartialReasonsTotalBytes = 4096
	MaxScanStatusErrorsCount              = 128
	MaxScanStatusErrorItemBytes           = 8192
	MaxScanStatusErrorsTotalBytes         = 65536
	MaxScanStatusSerializedBytes          = 131072
)

// ErrScanStatusOversized indicates a scan status record exceeded element count, text length,
// or serialized JSON byte bounds without silently truncating diagnostic evidence.
var ErrScanStatusOversized = errors.New("SCAN_STATUS_OVERSIZED")

const (
	ScanStatusCompleteNoFindings    = "COMPLETE_NO_FINDINGS"
	ScanStatusCompleteWithFindings  = "COMPLETE_WITH_FINDINGS"
	ScanStatusPartialBudgetExceeded = "PARTIAL_SCAN_BUDGET_EXCEEDED"
	ScanStatusPartialRuleTimeout    = "PARTIAL_SCAN_RULE_TIMEOUT"
	ScanStatusFailed                = "FAILED"
)

var scanStatusOIDNamespace = uuid.MustParse("6ba7b812-9dad-11d1-80b4-00c04fd430c8")

// DeterministicScanStatusID computes the stable UUIDv5 transport identity for a
// tenant's scan status of a given source event.
func DeterministicScanStatusID(tenantID, sourceEventID string) string {
	dedupString := fmt.Sprintf("%s:scan_status:%s", tenantID, sourceEventID)
	return uuid.NewSHA1(scanStatusOIDNamespace, []byte(dedupString)).String()
}

// IsValidScanStatus reports whether status is one of the canonical terminal detection scan outcomes.
func IsValidScanStatus(status string) bool {
	switch status {
	case ScanStatusCompleteNoFindings,
		ScanStatusCompleteWithFindings,
		ScanStatusPartialBudgetExceeded,
		ScanStatusPartialRuleTimeout,
		ScanStatusFailed:
		return true
	default:
		return false
	}
}

// DurableScanStatus represents a transportable detection scan status record keyed
// stably by StatusID and bound to its source stream coordinates.
type DurableScanStatus struct {
	StatusID           string   `json:"status_id"`
	TenantID           string   `json:"tenant_id"`
	DeviceID           string   `json:"device_id"`
	StreamGenerationID string   `json:"stream_generation_id"`
	SourceEventID      string   `json:"source_event_id"`
	SourceSeqNo        int64    `json:"source_seq_no"`
	ScanStatus         string   `json:"scan_status"`
	TotalRules         int      `json:"total_rules"`
	RulesEvaluated     int      `json:"rules_evaluated"`
	RulesSkipped       int      `json:"rules_skipped"`
	RulesTimedOut      int      `json:"rules_timed_out"`
	FindingsCount      int      `json:"findings_count"`
	PartialReasons     []string `json:"partial_reasons"`
	Errors             []string `json:"errors"`
	DurationMS         int64    `json:"duration_ms"`
}

// Normalize canonicalizes UUID casing and non-nil slices cleanly before hashing or persistence.
func (s *DurableScanStatus) Normalize() {
	if s.StatusID != "" {
		if parsed, err := uuid.Parse(s.StatusID); err == nil {
			s.StatusID = strings.ToLower(parsed.String())
		}
	}
	if s.SourceEventID != "" {
		if parsed, err := uuid.Parse(s.SourceEventID); err == nil {
			s.SourceEventID = strings.ToLower(parsed.String())
		}
	}
	if s.StreamGenerationID != "" {
		if parsed, err := uuid.Parse(s.StreamGenerationID); err == nil {
			s.StreamGenerationID = strings.ToLower(parsed.String())
		}
	}
	if s.PartialReasons == nil {
		s.PartialReasons = []string{}
	}
	if s.Errors == nil {
		s.Errors = []string{}
	}
}

func checkStringSliceBounds(field string, items []string, maxCount, maxItemBytes, maxTotalBytes int, rejectBlank bool) error {
	if len(items) > maxCount {
		return fmt.Errorf("%w: %s count %d exceeds max %d", ErrScanStatusOversized, field, len(items), maxCount)
	}
	totalBytes := 0
	for i, item := range items {
		if !utf8.ValidString(item) {
			return fmt.Errorf("%s[%d] contains invalid UTF-8", field, i)
		}
		if rejectBlank && strings.TrimSpace(item) == "" {
			return fmt.Errorf("%s[%d] cannot be blank", field, i)
		}
		if len(item) > maxItemBytes {
			return fmt.Errorf("%w: %s[%d] length %d bytes exceeds max %d bytes", ErrScanStatusOversized, field, i, len(item), maxItemBytes)
		}
		totalBytes += len(item)
		if totalBytes > maxTotalBytes {
			return fmt.Errorf("%w: total %s text %d bytes exceeds max %d bytes", ErrScanStatusOversized, field, totalBytes, maxTotalBytes)
		}
	}
	return nil
}

// CheckBounds validates PartialReasons, Errors, and canonical serialized JSON size bounds
// without requiring transport stream attribution, rejecting oversized records without truncation.
func (s *DurableScanStatus) CheckBounds() error {
	if s == nil {
		return fmt.Errorf("nil scan status")
	}
	if err := checkStringSliceBounds("partial_reasons", s.PartialReasons, MaxScanStatusPartialReasonsCount, MaxScanStatusPartialReasonBytes, MaxScanStatusPartialReasonsTotalBytes, true); err != nil {
		return err
	}
	if err := checkStringSliceBounds("errors", s.Errors, MaxScanStatusErrorsCount, MaxScanStatusErrorItemBytes, MaxScanStatusErrorsTotalBytes, false); err != nil {
		return err
	}
	canonical := *s
	canonical.Normalize()
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return fmt.Errorf("marshal canonical scan status for bounds check: %w", err)
	}
	if len(encoded) > MaxScanStatusSerializedBytes {
		return fmt.Errorf("%w: canonical serialized size %d bytes exceeds max %d bytes", ErrScanStatusOversized, len(encoded), MaxScanStatusSerializedBytes)
	}
	return nil
}

// Validate enforces canonical stream-bound identity, UUID formats, status enums, counter bounds,
// and explicit payload/serialized-size limits.
func (s *DurableScanStatus) Validate() error {
	if s == nil {
		return fmt.Errorf("nil scan status")
	}
	if s.TenantID == "" || !tenantSiteRegex.MatchString(s.TenantID) || len(s.TenantID) > 128 {
		return fmt.Errorf("invalid tenant_id")
	}
	if strings.TrimSpace(s.DeviceID) == "" || utf8.RuneCountInString(s.DeviceID) > 128 {
		return fmt.Errorf("invalid device_id")
	}
	parsedGen, err := uuid.Parse(s.StreamGenerationID)
	if err != nil || parsedGen == uuid.Nil {
		return fmt.Errorf("invalid stream_generation_id")
	}
	parsedSource, err := uuid.Parse(s.SourceEventID)
	if err != nil || parsedSource == uuid.Nil {
		return fmt.Errorf("invalid source_event_id")
	}
	parsedStatusID, err := uuid.Parse(s.StatusID)
	if err != nil || parsedStatusID == uuid.Nil {
		return fmt.Errorf("invalid status_id")
	}
	expectedID := DeterministicScanStatusID(s.TenantID, strings.ToLower(parsedSource.String()))
	expectedIDRaw := DeterministicScanStatusID(s.TenantID, s.SourceEventID)
	if !strings.EqualFold(parsedStatusID.String(), expectedID) && !strings.EqualFold(parsedStatusID.String(), expectedIDRaw) {
		return fmt.Errorf("status_id does not match deterministic (tenant_id, source_event_id) identity")
	}
	if s.SourceSeqNo < 1 {
		return fmt.Errorf("source_seq_no must be >= 1")
	}
	if !IsValidScanStatus(s.ScanStatus) {
		return fmt.Errorf("invalid scan_status %q", s.ScanStatus)
	}
	if s.TotalRules < 0 || s.RulesEvaluated < 0 || s.RulesSkipped < 0 || s.RulesTimedOut < 0 || s.FindingsCount < 0 || s.DurationMS < 0 {
		return fmt.Errorf("scan status counters and duration cannot be negative")
	}
	if err := s.CheckBounds(); err != nil {
		return err
	}
	s.Normalize()
	return nil
}

// PayloadSHA256 computes a deterministic lowercase SHA-256 hex digest over all canonical fields
// of the scan status so duplicate vs conflicting deliveries are identified unambiguously.
func (s *DurableScanStatus) PayloadSHA256() (string, error) {
	if s == nil {
		return "", fmt.Errorf("nil scan status")
	}
	canonical := *s
	canonical.Normalize()
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("marshal canonical scan status for digest: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// ScanStatusBatchRequest delivers a bounded device-scoped batch of scan statuses.
type ScanStatusBatchRequest struct {
	DeviceID string              `json:"device_id"`
	Statuses []DurableScanStatus `json:"statuses"`
}

// ScanStatusRejectedItem identifies a status_id that failed conflict or validation checks cleanly.
type ScanStatusRejectedItem struct {
	StatusID string `json:"status_id"`
	Reason   string `json:"reason"`
}

// ScanStatusBatchResponse returns explicit post-commit status IDs strictly after database durability.
type ScanStatusBatchResponse struct {
	DBCommitted        bool                     `json:"db_committed"`
	Queued             bool                     `json:"queued,omitempty"`
	TenantID           string                   `json:"tenant_id"`
	DeviceID           string                   `json:"device_id"`
	CommittedStatusIDs []string                 `json:"committed_status_ids"`
	QueuedStatusIDs    []string                 `json:"queued_status_ids,omitempty"`
	ConflictedStatuses []ScanStatusRejectedItem `json:"conflicted_status_ids,omitempty"`
	RejectedStatuses   []ScanStatusRejectedItem `json:"rejected_status_ids,omitempty"`
}

// ScanStatusReceiptQuery requests durable central PostgreSQL commit confirmation for one status_id
// and its exact immutable canonical payload digest.
type ScanStatusReceiptQuery struct {
	StatusID      string `json:"status_id"`
	PayloadSHA256 string `json:"payload_sha256"`
}

// ScanStatusReceiptRequest verifies which status_ids for a tenant/device have durably committed to PostgreSQL.
type ScanStatusReceiptRequest struct {
	DeviceID string                   `json:"device_id"`
	Statuses []ScanStatusReceiptQuery `json:"statuses"`
}
