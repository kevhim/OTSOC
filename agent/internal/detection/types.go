package detection

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

// ErrRuleScanTimeout is a typed detection sentinel indicating that an individual rule
// evaluation aborted due to an explicit scan timeout or deadline.
var ErrRuleScanTimeout = errors.New("rule scan timeout")

// ScanStatus represents the terminal outcome of a detection evaluation.
type ScanStatus string

const (
	StatusCompleteNoFindings    ScanStatus = "COMPLETE_NO_FINDINGS"
	StatusCompleteWithFindings  ScanStatus = "COMPLETE_WITH_FINDINGS"
	StatusPartialBudgetExceeded ScanStatus = "PARTIAL_SCAN_BUDGET_EXCEEDED"
	StatusPartialRuleTimeout    ScanStatus = "PARTIAL_SCAN_RULE_TIMEOUT"
	StatusFailed                ScanStatus = "FAILED"
)

// Partial reason constants for accounting.
const (
	PartialReasonBudgetExceeded = "PARTIAL_SCAN_BUDGET_EXCEEDED"
	PartialReasonRuleTimeout    = "PARTIAL_SCAN_RULE_TIMEOUT"
)

// ScanResult provides complete, deterministic accounting of detection evaluation.
// Authoritative status is persisted in the SQLite detection_scan_status table.
// In-memory mutation of CanonicalEvent.Metadata provides transient visibility to the local
// process, but does not alter the immutable SQLite events table.
type ScanResult struct {
	Status             ScanStatus    `json:"status"`
	SourceEventID      string        `json:"source_event_id"`
	TenantID           string        `json:"tenant_id"`
	DeviceID           string        `json:"device_id,omitempty"`
	StreamGenerationID string        `json:"stream_generation_id,omitempty"`
	SeqNo              int64         `json:"seq_no,omitempty"`
	TotalRules         int           `json:"total_rules"`
	RulesEvaluated     int           `json:"rules_evaluated"` // Total rule evaluations attempted (includes completed, timed-out, and failed-rule evaluations). TotalRules == RulesEvaluated + RulesSkipped.
	RulesSkipped       int           `json:"rules_skipped"`   // Rules not attempted due to the cumulative rule-admission cutoff or panic-aborted loop termination.
	RulesTimedOut      int           `json:"rules_timed_out"` // Subset of attempted evaluations that failed with an explicit typed timeout (ErrRuleScanTimeout or context.DeadlineExceeded).
	FindingsCount      int           `json:"findings_count"`
	PartialReasons     []string      `json:"partial_reasons"`
	ScanDuration       time.Duration `json:"scan_duration"` // End-to-end wall duration of Engine.Evaluate (includes finding creation, validation, and storage writes, unlike the rule-only admission cutoff).
	Errors             []string      `json:"errors"`
}

// IsComplete returns true if all applicable rules executed to completion.
func (r *ScanResult) IsComplete() bool {
	return r.Status == StatusCompleteNoFindings || r.Status == StatusCompleteWithFindings
}

// IsPartial returns true if evaluation stopped or degraded due to timeouts or budget limits.
func (r *ScanResult) IsPartial() bool {
	return r.Status == StatusPartialBudgetExceeded || r.Status == StatusPartialRuleTimeout
}

// IsFailed returns true if evaluation or persistence failed unrecoverably.
func (r *ScanResult) IsFailed() bool {
	return r.Status == StatusFailed
}

// DeterministicScanStatusID generates a repeatable UUIDv5 for a given tenant and source event.
// Uses the RFC 4122 ISO OID namespace (6ba7b812-9dad-11d1-80b4-00c04fd430c8) for deterministic hashing.
func DeterministicScanStatusID(tenantID, sourceEventID string) string {
	namespace := uuid.MustParse("6ba7b812-9dad-11d1-80b4-00c04fd430c8")
	dedupString := fmt.Sprintf("%s:scan_status:%s", tenantID, sourceEventID)
	return uuid.NewSHA1(namespace, []byte(dedupString)).String()
}

// CreateScanStatusEvent generates a valid CanonicalEvent representing the terminal scan outcome.
func CreateScanStatusEvent(ev *events.CanonicalEvent, res *ScanResult) (*events.CanonicalEvent, error) {
	if ev == nil || res == nil {
		return nil, fmt.Errorf("nil event or scan result")
	}

	statusID := DeterministicScanStatusID(ev.TenantID, ev.EventID)

	var severity string
	switch {
	case res.IsFailed():
		severity = "CRITICAL"
	case res.IsPartial():
		severity = "WARNING"
	default:
		severity = "INFO"
	}

	partialReasons := res.PartialReasons
	if partialReasons == nil {
		partialReasons = []string{}
	}
	errors := res.Errors
	if errors == nil {
		errors = []string{}
	}

	statusEvent := &events.CanonicalEvent{
		EventID:    statusID,
		TenantID:   ev.TenantID,
		SiteID:     ev.SiteID,
		AssetID:    ev.AssetID,
		SensorID:   ev.SensorID,
		OccurredAt: ev.OccurredAt,
		Source:     "local_detection",
		Category:   events.CategoryDetectionScanStatus,
		Severity:   severity,
		Metadata: map[string]interface{}{
			"source_event_id":    ev.EventID,
			"evidence_event_ids": []string{ev.EventID},
			"scan_status":        string(res.Status),
			"total_rules":        res.TotalRules,
			"rules_evaluated":    res.RulesEvaluated,
			"rules_skipped":      res.RulesSkipped,
			"rules_timed_out":    res.RulesTimedOut,
			"findings_count":     res.FindingsCount,
			"partial_reasons":    partialReasons,
			"scan_duration_ms":   res.ScanDuration.Milliseconds(),
			"errors":             errors,
		},
		SchemaVersion: events.CurrentSchemaVersion,
	}

	boundsCandidate := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SourceEventID:      ev.EventID,
		SourceSeqNo:        ev.SeqNo,
		ScanStatus:         string(res.Status),
		TotalRules:         res.TotalRules,
		RulesEvaluated:     res.RulesEvaluated,
		RulesSkipped:       res.RulesSkipped,
		RulesTimedOut:      res.RulesTimedOut,
		FindingsCount:      res.FindingsCount,
		PartialReasons:     partialReasons,
		Errors:             errors,
		DurationMS:         res.ScanDuration.Milliseconds(),
	}
	if err := boundsCandidate.CheckBounds(); err != nil {
		return nil, fmt.Errorf("scan status payload bounds failed: %w", err)
	}

	if err := statusEvent.Validate(); err != nil {
		return nil, fmt.Errorf("scan status event schema validation failed: %w", err)
	}

	return statusEvent, nil
}
