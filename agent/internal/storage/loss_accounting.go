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
	"time"
	"unicode"
	"unicode/utf8"

	"redcyberfox/agent/internal/health"
)

const (
	maxLossRangeRows         = 256
	maxAttributionRollupRows = 256
	maxEvidenceLossRefRows   = 256
	maxRelatedFindingIDs     = 16
	maxRecentRejectedDedup   = 256

	LossKindQuotaPruned          = "QUOTA_PRUNED"
	LossKindQuotaPrunedEvidence  = "QUOTA_PRUNED_EVIDENCE"
	LossKindQuotaPrunedFinding   = "QUOTA_PRUNED_FINDING"
	LossKindRejectedBeforeCommit = "REJECTED_BEFORE_COMMIT"
	LossKindExternalQueueDrop    = "EXTERNAL_QUEUE_DROP"
	LossKindCollectorThrottled   = "COLLECTOR_THROTTLED"
	LossKindSaturatedOverflow    = "SATURATED_OVERFLOW"

	LossDeviceBucketActive = "ACTIVE_DEVICE"
	LossDeviceBucketGlobal = "__GLOBAL_DEVICE_OVERFLOW__"

	LossSeverityDebug    = "DEBUG"
	LossSeverityInfo     = "INFO"
	LossSeverityWarning  = "WARNING"
	LossSeverityCritical = "CRITICAL"
	LossSeverityFatal    = "FATAL"
	LossSeverityMixed    = "MIXED"
	LossSeverityUnknown  = "UNKNOWN"

	maxLossDeviceIDRunes = 128
	maxLossTenantIDRunes = 128
	maxLossSourceRunes   = 255
	maxLossReasonRunes   = 512
	maxLossEventIDRunes  = 128

	queueBucketOverflowSource = "<QUEUE_BUCKET_OVERFLOW>"

	EvidenceStateActive           = "ACTIVE"
	EvidenceStatePrunedUnexported = "PRUNED_UNEXPORTED"
	EvidenceStateFindingPruned    = "FINDING_PRUNED"
	EvidenceStateFindingInDLQ     = "FINDING_IN_DLQ"
	EvidenceStateAckedAfterLoss   = "ACKED_AFTER_EVIDENCE_LOSS"
	EvidenceStateForwardedAcked   = "FORWARDED_ACKED"
	EvidenceStateSourceMissing    = "SOURCE_NOT_IN_EVENTS"
	EvidenceStateSourceInDLQ      = "SOURCE_IN_DLQ"
	EvidenceStateTenantMismatch   = "SOURCE_TENANT_MISMATCH"
)

const canonicalLossKindCheckSQL = `loss_kind IN ('QUOTA_PRUNED','QUOTA_PRUNED_EVIDENCE','QUOTA_PRUNED_FINDING','REJECTED_BEFORE_COMMIT','EXTERNAL_QUEUE_DROP','COLLECTOR_THROTTLED','SATURATED_OVERFLOW')`
const canonicalLossSeverityCheckSQL = `severity IN ('DEBUG','INFO','WARNING','CRITICAL','FATAL','MIXED','UNKNOWN')`

func lossRangesTableDDL(tableName string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    range_id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT NOT NULL CHECK (device_id != ''),
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    loss_kind TEXT NOT NULL CHECK (`+canonicalLossKindCheckSQL+`),
    severity TEXT NOT NULL CHECK (`+canonicalLossSeverityCheckSQL+`),
    seq_start INTEGER NOT NULL CHECK (seq_start >= 0),
    seq_end INTEGER NOT NULL CHECK (seq_end >= seq_start),
    event_count INTEGER NOT NULL CHECK (event_count >= 0),
    last_event_id TEXT NOT NULL,
    loss_reason TEXT NOT NULL,
    related_finding_ids TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(related_finding_ids) AND json_type(related_finding_ids) = 'array'),
    finding_ids_truncated INTEGER NOT NULL DEFAULT 0 CHECK (finding_ids_truncated IN (0, 1)),
    saturated_overflow INTEGER NOT NULL DEFAULT 0 CHECK (saturated_overflow IN (0, 1)),
    first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`, tableName)
}

func lossAttributionRollupsTableDDL(tableName string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    loss_kind TEXT NOT NULL CHECK (`+canonicalLossKindCheckSQL+`),
    severity TEXT NOT NULL CHECK (`+canonicalLossSeverityCheckSQL+`),
    seq_start INTEGER NOT NULL CHECK (seq_start >= 0),
    seq_end INTEGER NOT NULL CHECK (seq_end >= seq_start),
    event_count INTEGER NOT NULL CHECK (event_count >= 0),
    last_event_id TEXT NOT NULL,
    loss_reason TEXT NOT NULL,
    related_finding_ids TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(related_finding_ids) AND json_type(related_finding_ids) = 'array'),
    finding_ids_truncated INTEGER NOT NULL DEFAULT 0 CHECK (finding_ids_truncated IN (0, 1)),
    first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
);`, tableName)
}

func lossUnattributedOverflowTableDDL(tableName string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    device_bucket TEXT NOT NULL CHECK (device_bucket IN ('ACTIVE_DEVICE', '__GLOBAL_DEVICE_OVERFLOW__')),
    loss_kind TEXT NOT NULL CHECK (`+canonicalLossKindCheckSQL+`),
    severity TEXT NOT NULL CHECK (`+canonicalLossSeverityCheckSQL+`),
    device_id TEXT NOT NULL CHECK (
        (device_bucket = 'ACTIVE_DEVICE' AND device_id != '' AND device_id != '__GLOBAL_DEVICE_OVERFLOW__') OR
        (device_bucket = '__GLOBAL_DEVICE_OVERFLOW__' AND device_id = '__GLOBAL_DEVICE_OVERFLOW__')
    ),
    event_count INTEGER NOT NULL CHECK (event_count >= 0),
    distinct_streams_folded INTEGER NOT NULL CHECK (distinct_streams_folded >= 1),
    related_finding_ids TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(related_finding_ids) AND json_type(related_finding_ids) = 'array'),
    finding_ids_truncated INTEGER NOT NULL DEFAULT 0 CHECK (finding_ids_truncated IN (0, 1)),
    attribution_degraded INTEGER NOT NULL DEFAULT 1 CHECK (attribution_degraded IN (0, 1)),
    device_attribution_lost INTEGER NOT NULL DEFAULT 0 CHECK (
        (device_bucket = 'ACTIVE_DEVICE' AND device_attribution_lost IN (0, 1)) OR
        (device_bucket = '__GLOBAL_DEVICE_OVERFLOW__' AND device_attribution_lost = 1)
    ),
    first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_bucket, loss_kind, severity)
);`, tableName)
}

const externalLossSidecarStateDDL = `CREATE TABLE IF NOT EXISTS external_loss_sidecar_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    sidecar_generation_id TEXT NOT NULL DEFAULT '',
    prev_sidecar_generation_id TEXT NOT NULL DEFAULT '',
    last_applied_batch_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_applied_batch_seq >= 0),
    last_applied_batch_id TEXT NOT NULL DEFAULT '',
    last_applied_payload_sha256 TEXT NOT NULL DEFAULT '',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);`

func buildLossLedgerSchemaSQL() string {
	return lossRangesTableDDL("telemetry_loss_ranges") + "\n" +
		lossAttributionRollupsTableDDL("telemetry_loss_attribution_rollups") + "\n" +
		lossUnattributedOverflowTableDDL("telemetry_loss_unattributed_overflow") + "\n" +
		externalLossSidecarStateDDL + "\n"
}

// canonicalLossKind normalizes loss kinds into the 7 approved canonical values;
// empty, unknown, or malformed values deterministically collapse to SATURATED_OVERFLOW.
func canonicalLossKind(raw string) string {
	norm := strings.ToUpper(strings.TrimSpace(raw))
	switch norm {
	case LossKindQuotaPruned,
		LossKindQuotaPrunedEvidence,
		LossKindQuotaPrunedFinding,
		LossKindRejectedBeforeCommit,
		LossKindExternalQueueDrop,
		LossKindCollectorThrottled,
		LossKindSaturatedOverflow:
		return norm
	default:
		return LossKindSaturatedOverflow
	}
}

// canonicalLossSeverity normalizes severities into the 7 approved canonical values;
// empty, unknown, or malformed values deterministically collapse to UNKNOWN.
func canonicalLossSeverity(raw string) string {
	norm := strings.ToUpper(strings.TrimSpace(raw))
	switch norm {
	case LossSeverityDebug,
		LossSeverityInfo,
		LossSeverityWarning,
		LossSeverityCritical,
		LossSeverityFatal,
		LossSeverityMixed,
		LossSeverityUnknown:
		return norm
	default:
		return LossSeverityUnknown
	}
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func clampRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	b.Grow(maxRunes)
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func isValidAttributionValue(raw string, maxRunes int) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed != raw && raw != "" {
		if trimmed == "" {
			return false
		}
	}
	if hasControlChars(trimmed) {
		return false
	}
	return utf8.RuneCountInString(trimmed) <= maxRunes
}

func isValidDeviceIdentity(activeDeviceID, rawDeviceID string) bool {
	if activeDeviceID == "" || rawDeviceID == "" {
		return false
	}
	if rawDeviceID == LossDeviceBucketGlobal || strings.EqualFold(rawDeviceID, "unknown") {
		return false
	}
	if !isValidAttributionValue(rawDeviceID, maxLossDeviceIDRunes) {
		return false
	}
	return rawDeviceID == activeDeviceID
}

// LossRangeRecord represents a bounded, durable SQLite telemetry-loss range for a specific stream.
type LossRangeRecord struct {
	RangeID             int64    `json:"range_id"`
	DeviceID            string   `json:"device_id"`
	TenantID            string   `json:"tenant_id"`
	Source              string   `json:"source"`
	LossKind            string   `json:"loss_kind"`
	Severity            string   `json:"severity"`
	SeqStart            int64    `json:"seq_start"`
	SeqEnd              int64    `json:"seq_end"`
	EventCount          int64    `json:"event_count"`
	LastEventID         string   `json:"last_event_id"`
	LossReason          string   `json:"loss_reason"`
	RelatedFindingIDs   []string `json:"related_finding_ids,omitempty"`
	FindingIDsTruncated bool     `json:"finding_ids_truncated"`
	SaturatedOverflow   bool     `json:"saturated_overflow"`
	FirstOccurredAt     string   `json:"first_occurred_at"`
	LastOccurredAt      string   `json:"last_occurred_at"`
}

// LossAttributionRecord preserves per-(tenant, source, kind, severity) loss counts and sequence bounds
// when telemetry_loss_ranges exceeds maxLossRangeRows.
type LossAttributionRecord struct {
	DeviceID            string   `json:"device_id"`
	TenantID            string   `json:"tenant_id"`
	Source              string   `json:"source"`
	LossKind            string   `json:"loss_kind"`
	Severity            string   `json:"severity"`
	SeqStart            int64    `json:"seq_start"`
	SeqEnd              int64    `json:"seq_end"`
	EventCount          int64    `json:"event_count"`
	LastEventID         string   `json:"last_event_id"`
	LossReason          string   `json:"loss_reason"`
	RelatedFindingIDs   []string `json:"related_finding_ids,omitempty"`
	FindingIDsTruncated bool     `json:"finding_ids_truncated"`
	FirstOccurredAt     string   `json:"first_occurred_at"`
	LastOccurredAt      string   `json:"last_occurred_at"`
}

// LossOverflowRecord holds explicitly unattributed overflow totals inside the 98-row bounded
// table (2 device buckets x 7 canonical loss kinds x 7 canonical severities), preserving exact counts
// while explicitly reporting whether device and/or tenant/source attribution was degraded.
type LossOverflowRecord struct {
	DeviceBucket                string   `json:"device_bucket"`
	DeviceID                    string   `json:"device_id"`
	LossKind                    string   `json:"loss_kind"`
	Severity                    string   `json:"severity"`
	EventCount                  int64    `json:"event_count"`
	DistinctStreamsFolded       int64    `json:"distinct_streams_folded"`
	RelatedFindingIDs           []string `json:"related_finding_ids,omitempty"`
	FindingIDsTruncated         bool     `json:"finding_ids_truncated"`
	AttributionDegraded         bool     `json:"attribution_degraded"`
	DeviceAttributionLost       bool     `json:"device_attribution_lost"`
	SourceTenantAttributionLost bool     `json:"source_tenant_attribution_lost"`
	ExactCountsPreserved        bool     `json:"exact_counts_preserved"`
	SeqRangeLost                bool     `json:"seq_range_lost"`
	FirstOccurredAt             string   `json:"first_occurred_at"`
	LastOccurredAt              string   `json:"last_occurred_at"`
}

// RejectedEventRecord represents exact identity metadata preserved inside the bounded dedup window.
type RejectedEventRecord struct {
	DedupSeq   int64  `json:"dedup_seq"`
	EventID    string `json:"event_id"`
	DeviceID   string `json:"device_id"`
	TenantID   string `json:"tenant_id"`
	Source     string `json:"source"`
	Severity   string `json:"severity"`
	LossReason string `json:"loss_reason"`
	RecordedAt string `json:"recorded_at"`
}

// LossSummary exposes durable loss counters, exact bounded identities, and attributed/overflow ledgers.
type LossSummary struct {
	DroppedTotal                   int64                   `json:"dropped_total"`
	DroppedDebug                   int64                   `json:"dropped_debug"`
	DroppedInfo                    int64                   `json:"dropped_info"`
	DroppedWarning                 int64                   `json:"dropped_warning"`
	RejectedBeforeCommitTotal      int64                   `json:"rejected_before_commit_total"`
	RejectedDedupCapacity          int                     `json:"rejected_dedup_capacity"`
	RejectedDedupEvictedTotal      int64                   `json:"rejected_dedup_evicted_total"`
	ExternalQueueDroppedTotal      int64                   `json:"external_queue_dropped_total"`
	CollectorThrottledTotal        int64                   `json:"collector_throttled_total"`
	SaturatedOverflowTotal         int64                   `json:"saturated_overflow_total"`
	EmergencySaturationWritesTotal int64                   `json:"emergency_saturation_writes_total"`
	EvidenceLossTotal              int64                   `json:"evidence_loss_total"`
	CompactedEvidenceRefsTotal     int64                   `json:"compacted_evidence_refs_total"`
	CorruptSidecarsTotal           int64                   `json:"corrupt_sidecars_total"`
	LossLedgerSaturated            bool                    `json:"loss_ledger_saturated"`
	AttributionDegraded            bool                    `json:"attribution_degraded"`
	DeviceAttributionLost          bool                    `json:"device_attribution_lost"`
	FindingIDsTruncated            bool                    `json:"finding_ids_truncated"`
	EvidenceRefsSaturated          bool                    `json:"evidence_refs_saturated"`
	Ranges                         []LossRangeRecord       `json:"ranges"`
	AttributionRollups             []LossAttributionRecord `json:"attribution_rollups,omitempty"`
	UnattributedOverflow           []LossOverflowRecord    `json:"unattributed_overflow,omitempty"`
	RecentRejectedEvents           []RejectedEventRecord   `json:"recent_rejected_events,omitempty"`
}

// FindingEvidenceRef represents a tracked dependency between a finding and a required source telemetry event.
type FindingEvidenceRef struct {
	FindingEventID  string `json:"finding_event_id"`
	SourceEventID   string `json:"source_event_id"`
	TenantID        string `json:"tenant_id"`
	FindingSeverity string `json:"finding_severity"`
	EvidenceState   string `json:"evidence_state"`
	LossReason      string `json:"loss_reason,omitempty"`
	UpdatedAt       string `json:"updated_at"`
}

type lossRecordInput struct {
	DeviceID                 string
	TenantID                 string
	Source                   string
	LossKind                 string
	Severity                 string
	SeqNo                    int64
	EventID                  string
	LossReason               string
	RelatedFindingIDs        []string
	RelatedFindingsTruncated bool
}

type lossGroup struct {
	DeviceID            string
	TenantID            string
	Source              string
	LossKind            string
	Severity            string
	SeqStart            int64
	SeqEnd              int64
	EventCount          int64
	LastEventID         string
	LossReason          string
	RelatedFindingIDs   []string
	FindingIDsTruncated bool
}

type parsedLossPayload struct {
	TenantID        string                 `json:"tenant_id"`
	Source          string                 `json:"source"`
	Category        string                 `json:"category"`
	RuleID          string                 `json:"rule_id"`
	Metadata        map[string]interface{} `json:"metadata"`
	EvidenceEventID []string
}

func parsePayloadForLoss(payload string) parsedLossPayload {
	var parsed parsedLossPayload
	if payload == "" {
		return parsed
	}
	if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
		return parsed
	}
	if parsed.Metadata != nil {
		parsed.EvidenceEventID = extractStringSlice(parsed.Metadata["evidence_event_ids"])
	}
	return parsed
}

func extractStringSlice(raw interface{}) []string {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if item != "" {
				out = append(out, item)
			}
		}
		return out
	case []interface{}:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func mergeBoundedIDsWithFlag(existing, added []string, limit int, priorTruncated bool) ([]string, bool) {
	truncated := priorTruncated
	seen := make(map[string]bool, len(existing)+len(added))
	out := make([]string, 0, len(existing)+len(added))
	for _, id := range existing {
		if id != "" && !seen[id] {
			if limit > 0 && len(out) >= limit {
				truncated = true
				continue
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, id := range added {
		if id != "" && !seen[id] {
			if limit > 0 && len(out) >= limit {
				truncated = true
				continue
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, truncated
}

func mergeBoundedIDs(existing, added []string, limit int) []string {
	out, _ := mergeBoundedIDsWithFlag(existing, added, limit, false)
	return out
}

func combineSeqBounds(aStart, aEnd, bStart, bEnd int64) (int64, int64) {
	minSeq := aStart
	if minSeq == 0 || (bStart > 0 && bStart < minSeq) {
		minSeq = bStart
	}
	maxSeq := aEnd
	if bEnd > maxSeq {
		maxSeq = bEnd
	}
	return minSeq, maxSeq
}

func normalizeLossGroupInput(in lossRecordInput) lossRecordInput {
	in.LossKind = canonicalLossKind(in.LossKind)
	in.Severity = canonicalLossSeverity(in.Severity)
	return in
}

func coalesceLossInputs(inputs []lossRecordInput) []lossGroup {
	if len(inputs) == 0 {
		return nil
	}
	groups := make([]lossGroup, 0, 4)
	for _, rawIn := range inputs {
		in := normalizeLossGroupInput(rawIn)
		merged := false
		if n := len(groups); n > 0 {
			last := &groups[n-1]
			sameKey := last.DeviceID == in.DeviceID &&
				last.TenantID == in.TenantID &&
				last.Source == in.Source &&
				last.LossKind == in.LossKind &&
				last.Severity == in.Severity &&
				last.LossReason == in.LossReason
			contiguous := (in.SeqNo == 0 && last.SeqStart == 0 && last.SeqEnd == 0) ||
				(in.SeqNo > 0 && last.SeqEnd > 0 && in.SeqNo == last.SeqEnd+1)
			if sameKey && contiguous {
				if in.SeqNo > 0 {
					last.SeqEnd = in.SeqNo
				}
				last.EventCount++
				if in.EventID != "" {
					last.LastEventID = in.EventID
				}
				last.RelatedFindingIDs, last.FindingIDsTruncated = mergeBoundedIDsWithFlag(
					last.RelatedFindingIDs, in.RelatedFindingIDs, maxRelatedFindingIDs, last.FindingIDsTruncated || in.RelatedFindingsTruncated,
				)
				merged = true
			}
		}
		if !merged {
			fids, trunc := mergeBoundedIDsWithFlag(nil, in.RelatedFindingIDs, maxRelatedFindingIDs, in.RelatedFindingsTruncated)
			groups = append(groups, lossGroup{
				DeviceID:            in.DeviceID,
				TenantID:            in.TenantID,
				Source:              in.Source,
				LossKind:            in.LossKind,
				Severity:            in.Severity,
				SeqStart:            in.SeqNo,
				SeqEnd:              in.SeqNo,
				EventCount:          1,
				LastEventID:         in.EventID,
				LossReason:          in.LossReason,
				RelatedFindingIDs:   fids,
				FindingIDsTruncated: trunc,
			})
		}
	}
	return groups
}

func parseRelatedFindingsSafe(raw string) ([]string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" {
		return nil, false
	}
	var parsed []string
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		// Preserve truncation honesty rather than silently discarding corrupt array evidence.
		return nil, true
	}
	return parsed, false
}

func readActiveDeviceIDTx(ctx context.Context, tx sqlQueryRunner) (string, error) {
	var activeDeviceID string
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(device_id, '') FROM agent_state WHERE id = 1`).Scan(&activeDeviceID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return activeDeviceID, err
}

func upsertOverflowBucketTx(
	ctx context.Context,
	tx sqlQueryRunner,
	activeDeviceID string,
	rawDeviceID string,
	lossKind string,
	severity string,
	eventCount int64,
	distinctDelta int64,
	addedFindings []string,
	addedTrunc bool,
	firstOccurredAt string,
) (string, bool, error) {
	if eventCount < 0 {
		eventCount = 0
	}
	if distinctDelta < 1 {
		distinctDelta = 1
	}
	canonKind := canonicalLossKind(lossKind)
	canonSev := canonicalLossSeverity(severity)

	bucket := LossDeviceBucketGlobal
	storedDev := LossDeviceBucketGlobal
	devLost := true
	devLostInt := 1

	if isValidDeviceIdentity(activeDeviceID, rawDeviceID) {
		if err := foldPreviousActiveOverflowToGlobalTx(ctx, tx, activeDeviceID); err != nil {
			return "", false, err
		}
		bucket = LossDeviceBucketActive
		storedDev = activeDeviceID
		devLost = false
		devLostInt = 0
	}

	var ovFindJSON string
	var ovTrunc, ovDevLost int
	err := tx.QueryRowContext(ctx, `
		SELECT related_finding_ids, finding_ids_truncated, device_attribution_lost
		FROM telemetry_loss_unattributed_overflow
		WHERE device_bucket = ? AND loss_kind = ? AND severity = ?
	`, bucket, canonKind, canonSev).Scan(&ovFindJSON, &ovTrunc, &ovDevLost)

	if errors.Is(err, sql.ErrNoRows) {
		normF, trunc := mergeBoundedIDsWithFlag(nil, addedFindings, maxRelatedFindingIDs, addedTrunc)
		normJSON, _ := json.Marshal(nonNilSlice(normF))
		truncInt := 0
		if trunc {
			truncInt = 1
		}
		if firstOccurredAt == "" {
			firstOccurredAt = time.Now().UTC().Format("2006-01-02 15:04:05")
		}
		if _, insErr := tx.ExecContext(ctx, `
			INSERT INTO telemetry_loss_unattributed_overflow (
				device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded,
				related_finding_ids, finding_ids_truncated, attribution_degraded, device_attribution_lost,
				first_occurred_at, last_occurred_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, CURRENT_TIMESTAMP)
		`, bucket, canonKind, canonSev, storedDev, eventCount, distinctDelta, string(normJSON), truncInt, devLostInt, firstOccurredAt); insErr != nil {
			return bucket, devLost, insErr
		}
	} else if err != nil {
		return bucket, devLost, err
	} else {
		existingF, parseTrunc := parseRelatedFindingsSafe(ovFindJSON)
		mergedF, trunc := mergeBoundedIDsWithFlag(existingF, addedFindings, maxRelatedFindingIDs, ovTrunc != 0 || parseTrunc || addedTrunc)
		mergedJSON, _ := json.Marshal(nonNilSlice(mergedF))
		truncInt := 0
		if trunc {
			truncInt = 1
		}
		if ovDevLost != 0 {
			devLostInt = 1
		}
		if _, updErr := tx.ExecContext(ctx, `
			UPDATE telemetry_loss_unattributed_overflow
			SET event_count = event_count + ?,
			    distinct_streams_folded = distinct_streams_folded + ?,
			    related_finding_ids = ?,
			    finding_ids_truncated = ?,
			    attribution_degraded = 1,
			    device_attribution_lost = ?,
			    last_occurred_at = CURRENT_TIMESTAMP
			WHERE device_bucket = ? AND loss_kind = ? AND severity = ?
		`, eventCount, distinctDelta, string(mergedJSON), truncInt, devLostInt, bucket, canonKind, canonSev); updErr != nil {
			return bucket, devLost, updErr
		}
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE agent_state
		SET attribution_degraded = 1,
		    device_attribution_lost = CASE WHEN ? = 1 THEN 1 ELSE device_attribution_lost END
		WHERE id = 1
	`, devLostInt); err != nil {
		return bucket, devLost, err
	}
	return bucket, devLost, nil
}

// foldPreviousActiveOverflowToGlobalTx moves any ACTIVE_DEVICE overflow rows whose persisted device_id
// does not match activeDeviceID into __GLOBAL_DEVICE_OVERFLOW__ transactionally without discarding counts.
func foldPreviousActiveOverflowToGlobalTx(ctx context.Context, tx sqlQueryRunner, activeDeviceID string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT device_id, loss_kind, severity, event_count, distinct_streams_folded,
		       related_finding_ids, finding_ids_truncated, first_occurred_at
		FROM telemetry_loss_unattributed_overflow
		WHERE device_bucket = 'ACTIVE_DEVICE' AND device_id != ?
		ORDER BY loss_kind ASC, severity ASC
	`, activeDeviceID)
	if err != nil {
		return err
	}
	type staleRow struct {
		devID     string
		kind      string
		severity  string
		cnt       int64
		streams   int64
		findJSON  string
		findTrunc int
		firstAt   string
	}
	var stale []staleRow
	for rows.Next() {
		var r staleRow
		if scanErr := rows.Scan(&r.devID, &r.kind, &r.severity, &r.cnt, &r.streams, &r.findJSON, &r.findTrunc, &r.firstAt); scanErr != nil {
			rows.Close()
			return scanErr
		}
		stale = append(stale, r)
	}
	if rErr := rows.Err(); rErr != nil {
		rows.Close()
		return rErr
	}
	rows.Close()

	for _, r := range stale {
		addedF, parseTrunc := parseRelatedFindingsSafe(r.findJSON)
		if _, _, err := upsertOverflowBucketTx(
			ctx, tx, activeDeviceID, LossDeviceBucketGlobal,
			r.kind, r.severity, r.cnt, r.streams, addedF, r.findTrunc != 0 || parseTrunc, r.firstAt,
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM telemetry_loss_unattributed_overflow
			WHERE device_bucket = 'ACTIVE_DEVICE' AND device_id = ? AND loss_kind = ? AND severity = ?
		`, r.devID, r.kind, r.severity); err != nil {
			return err
		}
	}
	return nil
}

func recordLossGroupsTx(ctx context.Context, tx sqlQueryRunner, groups []lossGroup) (saturatedNow bool, attributionDegraded bool, deviceLost bool, err error) {
	if len(groups) == 0 {
		return false, false, false, nil
	}

	activeDeviceID, err := readActiveDeviceIDTx(ctx, tx)
	if err != nil {
		return false, false, false, err
	}

	for _, g := range groups {
		canonKind := canonicalLossKind(g.LossKind)
		canonSev := canonicalLossSeverity(g.Severity)
		evCount := g.EventCount
		if evCount < 0 {
			evCount = 0
		}

		deviceValid := isValidDeviceIdentity(activeDeviceID, g.DeviceID)
		attrValid := g.Source != queueBucketOverflowSource &&
			isValidAttributionValue(g.TenantID, maxLossTenantIDRunes) &&
			isValidAttributionValue(g.Source, maxLossSourceRunes)

		if !deviceValid || !attrValid {
			rawDevForBucket := activeDeviceID
			if !deviceValid {
				rawDevForBucket = LossDeviceBucketGlobal
			}
			_, dLost, foldErr := upsertOverflowBucketTx(
				ctx, tx, activeDeviceID, rawDevForBucket,
				canonKind, canonSev, evCount, 1,
				g.RelatedFindingIDs, g.FindingIDsTruncated, "",
			)
			if foldErr != nil {
				return saturatedNow, attributionDegraded, deviceLost, foldErr
			}
			if dLost {
				deviceLost = true
			}
			attributionDegraded = true
			saturatedNow = true
			continue
		}

		cleanTenant := clampRunes(g.TenantID, maxLossTenantIDRunes)
		cleanSource := clampRunes(g.Source, maxLossSourceRunes)
		cleanReason := clampRunes(g.LossReason, maxLossReasonRunes)
		cleanLastEvID := clampRunes(g.LastEventID, maxLossEventIDRunes)
		seqStart := g.SeqStart
		if seqStart < 0 {
			seqStart = 0
		}
		seqEnd := g.SeqEnd
		if seqEnd < seqStart {
			seqEnd = seqStart
		}

		var rangeID, prevSeqStart, prevSeqEnd, prevCount int64
		var prevFindingJSON string
		var prevSat, prevTrunc int
		qErr := tx.QueryRowContext(ctx, `
			SELECT range_id, seq_start, seq_end, event_count, related_finding_ids, saturated_overflow, finding_ids_truncated
			FROM telemetry_loss_ranges
			WHERE device_id = ? AND tenant_id = ? AND source = ? AND loss_kind = ? AND severity = ? AND loss_reason = ?
			ORDER BY range_id DESC
			LIMIT 1
		`, activeDeviceID, cleanTenant, cleanSource, canonKind, canonSev, cleanReason).Scan(
			&rangeID, &prevSeqStart, &prevSeqEnd, &prevCount, &prevFindingJSON, &prevSat, &prevTrunc,
		)

		canCoalesce := false
		if qErr == nil {
			if seqStart == 0 && prevSeqStart == 0 && prevSeqEnd == 0 {
				canCoalesce = true
			} else if prevSat == 0 && seqStart > 0 && prevSeqEnd > 0 && seqStart == prevSeqEnd+1 {
				canCoalesce = true
			}
		} else if !errors.Is(qErr, sql.ErrNoRows) {
			return saturatedNow, attributionDegraded, deviceLost, qErr
		}

		if canCoalesce {
			existingFindings, parseTrunc := parseRelatedFindingsSafe(prevFindingJSON)
			mergedFindings, truncNow := mergeBoundedIDsWithFlag(existingFindings, g.RelatedFindingIDs, maxRelatedFindingIDs, prevTrunc != 0 || parseTrunc || g.FindingIDsTruncated)
			mergedJSONBytes, _ := json.Marshal(nonNilSlice(mergedFindings))
			newEnd := prevSeqEnd
			if seqEnd > newEnd {
				newEnd = seqEnd
			}
			truncInt := 0
			if truncNow {
				truncInt = 1
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE telemetry_loss_ranges
				SET seq_end = ?, event_count = event_count + ?, last_event_id = ?, related_finding_ids = ?, finding_ids_truncated = ?, last_occurred_at = CURRENT_TIMESTAMP
				WHERE range_id = ?
			`, newEnd, evCount, cleanLastEvID, string(mergedJSONBytes), truncInt, rangeID); err != nil {
				return saturatedNow, attributionDegraded, deviceLost, err
			}
		} else {
			findingsBytes, _ := json.Marshal(nonNilSlice(g.RelatedFindingIDs))
			truncInt := 0
			if g.FindingIDsTruncated {
				truncInt = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO telemetry_loss_ranges (
					device_id, tenant_id, source, loss_kind, severity,
					seq_start, seq_end, event_count, last_event_id, loss_reason,
					related_finding_ids, finding_ids_truncated, saturated_overflow, first_occurred_at, last_occurred_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
			`, activeDeviceID, cleanTenant, cleanSource, canonKind, canonSev,
				seqStart, seqEnd, evCount, cleanLastEvID, cleanReason, string(findingsBytes), truncInt); err != nil {
				return saturatedNow, attributionDegraded, deviceLost, err
			}
		}
	}

	var totalRows int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_ranges`).Scan(&totalRows); err != nil {
		return saturatedNow, attributionDegraded, deviceLost, err
	}
	for totalRows > maxLossRangeRows {
		degradedNow, dLost, err := compactLossLedgerOnePairTx(ctx, tx, activeDeviceID)
		if err != nil {
			return saturatedNow, attributionDegraded, deviceLost, err
		}
		if degradedNow {
			attributionDegraded = true
		}
		if dLost {
			deviceLost = true
		}
		saturatedNow = true
		totalRows--
	}

	if saturatedNow {
		if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET loss_ledger_saturated = 1 WHERE id = 1`); err != nil {
			return saturatedNow, attributionDegraded, deviceLost, err
		}
	}

	return saturatedNow, attributionDegraded, deviceLost, nil
}

// compactLossLedgerOnePairTx keeps telemetry_loss_ranges bounded <= maxLossRangeRows while strictly
// preserving tenant/source attribution:
//  1. First folds two oldest rows sharing identical (device_id, tenant_id, source, loss_kind, severity).
//  2. If no identical pair exists, promotes the single oldest range row into the bounded per-stream
//     telemetry_loss_attribution_rollups table (max 256 unique streams), never merging unrelated tenants.
//  3. If telemetry_loss_attribution_rollups itself exceeds 256 unique streams, folds the oldest stream into
//     the 98-row telemetry_loss_unattributed_overflow table (ACTIVE_DEVICE or __GLOBAL_DEVICE_OVERFLOW__)
//     and marks agent_state.attribution_degraded = 1 explicitly.
func compactLossLedgerOnePairTx(ctx context.Context, tx sqlQueryRunner, activeDeviceID string) (bool, bool, error) {
	type foldRow struct {
		rangeID   int64
		deviceID  string
		tenantID  string
		source    string
		lossKind  string
		severity  string
		seqStart  int64
		seqEnd    int64
		cnt       int64
		lastEvID  string
		reason    string
		findJSON  string
		findTrunc int
		firstTime string
	}

	readRow := func(id int64) (foldRow, error) {
		var r foldRow
		err := tx.QueryRowContext(ctx, `
			SELECT range_id, device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, related_finding_ids, finding_ids_truncated, first_occurred_at
			FROM telemetry_loss_ranges WHERE range_id = ?
		`, id).Scan(&r.rangeID, &r.deviceID, &r.tenantID, &r.source, &r.lossKind, &r.severity, &r.seqStart, &r.seqEnd, &r.cnt, &r.lastEvID, &r.reason, &r.findJSON, &r.findTrunc, &r.firstTime)
		return r, err
	}

	var id1, id2 int64
	pairErr := tx.QueryRowContext(ctx, `
		SELECT r1.range_id, r2.range_id
		FROM telemetry_loss_ranges r1
		JOIN telemetry_loss_ranges r2
		  ON r1.device_id = r2.device_id
		 AND r1.tenant_id = r2.tenant_id
		 AND r1.source = r2.source
		 AND r1.loss_kind = r2.loss_kind
		 AND r1.severity = r2.severity
		 AND r1.range_id < r2.range_id
		ORDER BY r1.range_id ASC, r2.range_id ASC
		LIMIT 1
	`).Scan(&id1, &id2)

	if pairErr == nil {
		a, err := readRow(id1)
		if err != nil {
			return false, false, err
		}
		b, err := readRow(id2)
		if err != nil {
			return false, false, err
		}
		minSeq, maxSeq := combineSeqBounds(a.seqStart, a.seqEnd, b.seqStart, b.seqEnd)
		var fA, fB []string
		_ = json.Unmarshal([]byte(a.findJSON), &fA)
		_ = json.Unmarshal([]byte(b.findJSON), &fB)
		mergedF, trunc := mergeBoundedIDsWithFlag(fA, fB, maxRelatedFindingIDs, a.findTrunc != 0 || b.findTrunc != 0)
		mergedJSON, _ := json.Marshal(nonNilSlice(mergedF))
		truncInt := 0
		if trunc {
			truncInt = 1
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE telemetry_loss_ranges
			SET seq_start = ?, seq_end = ?, event_count = ?, last_event_id = ?,
			    related_finding_ids = ?, finding_ids_truncated = ?, saturated_overflow = 1,
			    last_occurred_at = CURRENT_TIMESTAMP
			WHERE range_id = ?
		`, minSeq, maxSeq, a.cnt+b.cnt, b.lastEvID, string(mergedJSON), truncInt, a.rangeID); err != nil {
			return false, false, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM telemetry_loss_ranges WHERE range_id = ?`, b.rangeID); err != nil {
			return false, false, err
		}
		return false, false, nil
	} else if !errors.Is(pairErr, sql.ErrNoRows) {
		return false, false, pairErr
	}

	// No same-(tenant, source, kind, severity) pair exists in telemetry_loss_ranges:
	// evict the oldest row into per-stream telemetry_loss_attribution_rollups without merging across tenants.
	var oldestID int64
	if err := tx.QueryRowContext(ctx, `SELECT range_id FROM telemetry_loss_ranges ORDER BY range_id ASC LIMIT 1`).Scan(&oldestID); err != nil {
		return false, false, fmt.Errorf("cannot promote oldest loss range row: %w", err)
	}
	oldest, err := readRow(oldestID)
	if err != nil {
		return false, false, err
	}

	if err := upsertAttributionRollupTx(ctx, tx, oldest.deviceID, oldest.tenantID, oldest.source, oldest.lossKind, oldest.severity,
		oldest.seqStart, oldest.seqEnd, oldest.cnt, oldest.lastEvID, oldest.reason, oldest.findJSON, oldest.findTrunc != 0, oldest.firstTime); err != nil {
		return false, false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM telemetry_loss_ranges WHERE range_id = ?`, oldest.rangeID); err != nil {
		return false, false, err
	}

	// Bound attribution rollups <= maxAttributionRollupRows.
	var rollupCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_attribution_rollups`).Scan(&rollupCount); err != nil {
		return false, false, err
	}
	degraded := false
	devLost := false
	for rollupCount > maxAttributionRollupRows {
		dLost, err := foldOldestAttributionToOverflowTx(ctx, tx, activeDeviceID)
		if err != nil {
			return degraded, devLost, err
		}
		if dLost {
			devLost = true
		}
		degraded = true
		rollupCount--
	}
	return degraded, devLost, nil
}

func upsertAttributionRollupTx(
	ctx context.Context,
	tx sqlQueryRunner,
	deviceID, tenantID, source, lossKind, severity string,
	seqStart, seqEnd, cnt int64,
	lastEvID, reason, findJSON string,
	findTrunc bool,
	firstOccurredAt string,
) error {
	lossKind = canonicalLossKind(lossKind)
	severity = canonicalLossSeverity(severity)
	tenantID = clampRunes(tenantID, maxLossTenantIDRunes)
	source = clampRunes(source, maxLossSourceRunes)
	reason = clampRunes(reason, maxLossReasonRunes)
	lastEvID = clampRunes(lastEvID, maxLossEventIDRunes)

	var curStart, curEnd, curCnt int64
	var curFindJSON, curFirst string
	var curTrunc int
	err := tx.QueryRowContext(ctx, `
		SELECT seq_start, seq_end, event_count, related_finding_ids, finding_ids_truncated, first_occurred_at
		FROM telemetry_loss_attribution_rollups
		WHERE device_id = ? AND tenant_id = ? AND source = ? AND loss_kind = ? AND severity = ?
	`, deviceID, tenantID, source, lossKind, severity).Scan(&curStart, &curEnd, &curCnt, &curFindJSON, &curTrunc, &curFirst)

	addedF, parseTrunc := parseRelatedFindingsSafe(findJSON)

	if errors.Is(err, sql.ErrNoRows) {
		normF, trunc := mergeBoundedIDsWithFlag(nil, addedF, maxRelatedFindingIDs, findTrunc || parseTrunc)
		normJSON, _ := json.Marshal(nonNilSlice(normF))
		truncInt := 0
		if trunc {
			truncInt = 1
		}
		if firstOccurredAt == "" {
			firstOccurredAt = time.Now().UTC().Format("2006-01-02 15:04:05")
		}
		_, insErr := tx.ExecContext(ctx, `
			INSERT INTO telemetry_loss_attribution_rollups (
				device_id, tenant_id, source, loss_kind, severity,
				seq_start, seq_end, event_count, last_event_id, loss_reason,
				related_finding_ids, finding_ids_truncated, first_occurred_at, last_occurred_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, deviceID, tenantID, source, lossKind, severity,
			seqStart, seqEnd, cnt, lastEvID, reason, string(normJSON), truncInt, firstOccurredAt)
		return insErr
	}
	if err != nil {
		return err
	}

	existingF, existParseTrunc := parseRelatedFindingsSafe(curFindJSON)
	mergedF, trunc := mergeBoundedIDsWithFlag(existingF, addedF, maxRelatedFindingIDs, curTrunc != 0 || existParseTrunc || findTrunc || parseTrunc)
	mergedJSON, _ := json.Marshal(nonNilSlice(mergedF))
	truncInt := 0
	if trunc {
		truncInt = 1
	}
	minSeq, maxSeq := combineSeqBounds(curStart, curEnd, seqStart, seqEnd)

	_, updErr := tx.ExecContext(ctx, `
		UPDATE telemetry_loss_attribution_rollups
		SET seq_start = ?, seq_end = ?, event_count = event_count + ?, last_event_id = ?,
		    loss_reason = ?, related_finding_ids = ?, finding_ids_truncated = ?, last_occurred_at = CURRENT_TIMESTAMP
		WHERE device_id = ? AND tenant_id = ? AND source = ? AND loss_kind = ? AND severity = ?
	`, minSeq, maxSeq, cnt, lastEvID, reason, string(mergedJSON), truncInt,
		deviceID, tenantID, source, lossKind, severity)
	return updErr
}

func foldOldestAttributionToOverflowTx(ctx context.Context, tx sqlQueryRunner, activeDeviceID string) (bool, error) {
	var deviceID, tenantID, source, lossKind, severity, findJSON, firstAt string
	var cnt int64
	var findTrunc int
	if err := tx.QueryRowContext(ctx, `
		SELECT device_id, tenant_id, source, loss_kind, severity, event_count, related_finding_ids, finding_ids_truncated, first_occurred_at
		FROM telemetry_loss_attribution_rollups
		ORDER BY last_occurred_at ASC, device_id ASC, tenant_id ASC, source ASC, loss_kind ASC, severity ASC
		LIMIT 1
	`).Scan(&deviceID, &tenantID, &source, &lossKind, &severity, &cnt, &findJSON, &findTrunc, &firstAt); err != nil {
		return false, err
	}

	addedF, parseTrunc := parseRelatedFindingsSafe(findJSON)
	_, devLost, err := upsertOverflowBucketTx(
		ctx, tx, activeDeviceID, deviceID,
		lossKind, severity, cnt, 1, addedF, findTrunc != 0 || parseTrunc, firstAt,
	)
	if err != nil {
		return false, err
	}

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM telemetry_loss_attribution_rollups
		WHERE device_id = ? AND tenant_id = ? AND source = ? AND loss_kind = ? AND severity = ?
	`, deviceID, tenantID, source, lossKind, severity); err != nil {
		return false, err
	}
	return devLost, nil
}

func compactEvidenceRefsTx(ctx context.Context, tx sqlQueryRunner) (bool, error) {
	var totalTerminal int
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM finding_evidence_refs
		WHERE evidence_state IN ('ACKED_AFTER_EVIDENCE_LOSS', 'FINDING_IN_DLQ', 'SOURCE_IN_DLQ', 'FINDING_PRUNED', 'PRUNED_UNEXPORTED')
	`).Scan(&totalTerminal)
	if err != nil {
		return false, err
	}
	if totalTerminal <= maxEvidenceLossRefRows {
		return false, nil
	}

	excess := totalTerminal - maxEvidenceLossRefRows
	res, delErr := tx.ExecContext(ctx, `
		DELETE FROM finding_evidence_refs
		WHERE rowid IN (
			SELECT rowid FROM finding_evidence_refs
			WHERE evidence_state IN ('ACKED_AFTER_EVIDENCE_LOSS', 'FINDING_IN_DLQ', 'SOURCE_IN_DLQ', 'FINDING_PRUNED', 'PRUNED_UNEXPORTED')
			ORDER BY
				CASE evidence_state
					WHEN 'ACKED_AFTER_EVIDENCE_LOSS' THEN 1
					WHEN 'SOURCE_IN_DLQ' THEN 2
					WHEN 'FINDING_IN_DLQ' THEN 3
					WHEN 'FINDING_PRUNED' THEN 4
					WHEN 'PRUNED_UNEXPORTED' THEN 5
					ELSE 6
				END ASC,
				updated_at ASC,
				finding_event_id ASC,
				source_event_id ASC
			LIMIT ?
		)
	`, excess)
	if delErr != nil {
		return false, delErr
	}
	deleted, _ := res.RowsAffected()
	if deleted > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE agent_state
			SET compacted_evidence_refs_total = compacted_evidence_refs_total + ?,
			    evidence_refs_saturated = 1
			WHERE id = 1
		`, deleted); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func nonNilSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func (s *SQLiteStorage) recordRejectedBeforeCommitLocked(ctx context.Context, tenantID, source, severity, eventID, reason string) (bool, bool, error) {
	return s.recordRejectedBeforeCommitOn(ctx, s.db, tenantID, source, severity, eventID, reason)
}

func (s *SQLiteStorage) recordRejectedBeforeCommitOn(ctx context.Context, runner sqlRunner, tenantID, source, severity, eventID, reason string) (bool, bool, error) {
	if runner == nil {
		return false, false, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	canonSev := canonicalLossSeverity(severity)
	cleanEventID := clampRunes(eventID, maxLossEventIDRunes)
	cleanReason := clampRunes(reason, maxLossReasonRunes)
	storedTenant := clampRunes(tenantID, maxLossTenantIDRunes)
	storedSource := clampRunes(source, maxLossSourceRunes)

	tx, err := runner.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback()

	if cleanEventID != "" {
		var already int
		checkErr := tx.QueryRowContext(ctx, `SELECT 1 FROM telemetry_rejected_events WHERE event_id = ?`, cleanEventID).Scan(&already)
		if checkErr == nil {
			// Idempotent retry of a previously committed rejection within the durable dedup window.
			return false, false, nil
		}
		if !errors.Is(checkErr, sql.ErrNoRows) {
			return false, false, checkErr
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO telemetry_rejected_events (event_id, device_id, tenant_id, source, severity, loss_reason, recorded_at)
			VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, cleanEventID, s.deviceID, storedTenant, storedSource, canonSev, cleanReason); err != nil {
			return false, false, err
		}

		var dedupCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_rejected_events`).Scan(&dedupCount); err != nil {
			return false, false, err
		}
		if dedupCount > maxRecentRejectedDedup {
			evictN := dedupCount - maxRecentRejectedDedup
			res, delErr := tx.ExecContext(ctx, `
				DELETE FROM telemetry_rejected_events
				WHERE dedup_seq IN (
					SELECT dedup_seq FROM telemetry_rejected_events ORDER BY dedup_seq ASC LIMIT ?
				)
			`, evictN)
			if delErr != nil {
				return false, false, delErr
			}
			actualEvicted, _ := res.RowsAffected()
			if actualEvicted > 0 {
				if _, err := tx.ExecContext(ctx, `
					UPDATE agent_state SET rejected_dedup_evicted_total = rejected_dedup_evicted_total + ? WHERE id = 1
				`, actualEvicted); err != nil {
					return false, false, err
				}
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET rejected_before_commit_total = rejected_before_commit_total + 1 WHERE id = 1`); err != nil {
		return false, false, err
	}

	// Preserve raw tenantID/source so invalid/oversized attribution triggers honest overflow degradation.
	grp := lossGroup{
		DeviceID:          s.deviceID,
		TenantID:          tenantID,
		Source:            source,
		LossKind:          LossKindRejectedBeforeCommit,
		Severity:          canonSev,
		SeqStart:          0,
		SeqEnd:            0,
		EventCount:        1,
		LastEventID:       cleanEventID,
		LossReason:        cleanReason,
		RelatedFindingIDs: []string{},
	}
	_, attrDegraded, devLost, err := recordLossGroupsTx(ctx, tx, []lossGroup{grp})
	if err != nil {
		return false, false, err
	}

	if s.testFaultInjectRejectedCommit != nil {
		if err := s.testFaultInjectRejectedCommit(); err != nil {
			return false, false, fmt.Errorf("%w: injected pre-commit rejection fault: %w", ErrStoreUncertain, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, false, fmt.Errorf("%w: rejected-write commit failed: %w", ErrStoreUncertain, err)
	}

	if s.testPostCommitRejectedErr != nil {
		if err := s.testPostCommitRejectedErr(); err != nil {
			return attrDegraded, devLost, fmt.Errorf("%w: post-commit uncertain fault: %w", ErrStoreUncertain, err)
		}
	}
	return attrDegraded, devLost, nil
}

func (s *SQLiteStorage) indexFindingEvidenceTx(ctx context.Context, tx sqlQueryRunner, findingID, tenantID, findingSeverity string, evidenceIDs []string) (bool, error) {
	if len(evidenceIDs) == 0 {
		return false, nil
	}
	for _, srcID := range evidenceIDs {
		if srcID == "" {
			continue
		}
		state := EvidenceStateActive
		lossReason := ""
		var srcPayload string
		evErr := tx.QueryRowContext(ctx, `SELECT payload FROM events WHERE event_id = ?`, srcID).Scan(&srcPayload)
		if evErr == nil {
			srcParsed := parsePayloadForLoss(srcPayload)
			if tenantID != "" && srcParsed.TenantID != "" && srcParsed.TenantID != tenantID {
				state = EvidenceStateTenantMismatch
				lossReason = "cross_tenant_reference_rejected"
			}
		} else if errors.Is(evErr, sql.ErrNoRows) {
			var dlqPayload string
			if dErr := tx.QueryRowContext(ctx, `SELECT payload FROM dead_letter_queue WHERE event_id = ?`, srcID).Scan(&dlqPayload); dErr == nil {
				dlqParsed := parsePayloadForLoss(dlqPayload)
				if tenantID != "" && dlqParsed.TenantID != "" && dlqParsed.TenantID != tenantID {
					state = EvidenceStateTenantMismatch
					lossReason = "cross_tenant_reference_rejected"
				} else {
					state = EvidenceStateSourceInDLQ
					lossReason = "source_in_dlq"
				}
			} else {
				var lossCount int
				_ = tx.QueryRowContext(ctx, `
					SELECT COUNT(*) FROM telemetry_loss_ranges
					WHERE last_event_id = ? AND loss_kind LIKE 'QUOTA_PRUNED%' AND (tenant_id = ? OR ? = '')
				`, srcID, tenantID, tenantID).Scan(&lossCount)
				if lossCount > 0 {
					state = EvidenceStatePrunedUnexported
					lossReason = "QUOTA_PRUNED_FINDING_EVIDENCE"
				} else {
					state = EvidenceStateSourceMissing
				}
			}
		} else {
			return false, evErr
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO finding_evidence_refs (
				finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, findingID, srcID, tenantID, findingSeverity, state, lossReason); err != nil {
			return false, err
		}
	}
	return compactEvidenceRefsTx(ctx, tx)
}

func (s *SQLiteStorage) backfillFindingEvidenceRefsLocked(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `
		SELECT event_id, severity, payload FROM events
		WHERE payload LIKE '%"category":"detection/finding"%'
	`)
	if err != nil {
		return err
	}
	type item struct {
		eventID  string
		severity string
		parsed   parsedLossPayload
	}
	var items []item
	for rows.Next() {
		var id, sev, payload string
		if err := rows.Scan(&id, &sev, &payload); err != nil {
			rows.Close()
			return err
		}
		p := parsePayloadForLoss(payload)
		if p.Category == "detection/finding" && len(p.EvidenceEventID) > 0 {
			items = append(items, item{eventID: id, severity: sev, parsed: p})
		}
	}
	rows.Close()
	if len(items) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, it := range items {
		if _, err := s.indexFindingEvidenceTx(ctx, tx, it.eventID, it.parsed.TenantID, it.severity, it.parsed.EvidenceEventID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// InspectLossSummary returns the durable counters, bounded rejected identities, and attributed/overflow loss ledgers.
func (s *SQLiteStorage) InspectLossSummary(ctx context.Context) (*LossSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	summary := &LossSummary{
		RejectedDedupCapacity: maxRecentRejectedDedup,
	}
	var satInt, attrDegInt, devLostInt, refSatInt int
	if err := s.db.QueryRowContext(ctx, `
		SELECT dropped_total, dropped_debug, dropped_info, dropped_warning,
		       rejected_before_commit_total, rejected_dedup_evicted_total,
		       external_queue_dropped_total, collector_throttled_total,
		       COALESCE(saturated_overflow_total, 0),
		       critical_emergency_writes_total,
		       evidence_loss_total, compacted_evidence_refs_total,
		       COALESCE(sidecar_corrupt_total, 0),
		       loss_ledger_saturated, attribution_degraded,
		       COALESCE(device_attribution_lost, 0),
		       evidence_refs_saturated
		FROM agent_state WHERE id = 1
	`).Scan(&summary.DroppedTotal, &summary.DroppedDebug, &summary.DroppedInfo, &summary.DroppedWarning,
		&summary.RejectedBeforeCommitTotal, &summary.RejectedDedupEvictedTotal,
		&summary.ExternalQueueDroppedTotal, &summary.CollectorThrottledTotal,
		&summary.SaturatedOverflowTotal,
		&summary.EmergencySaturationWritesTotal,
		&summary.EvidenceLossTotal, &summary.CompactedEvidenceRefsTotal,
		&summary.CorruptSidecarsTotal,
		&satInt, &attrDegInt, &devLostInt, &refSatInt); err != nil {
		return nil, err
	}
	summary.LossLedgerSaturated = (satInt != 0)
	summary.AttributionDegraded = (attrDegInt != 0)
	summary.DeviceAttributionLost = (devLostInt != 0)
	summary.EvidenceRefsSaturated = (refSatInt != 0)

	rows, err := s.db.QueryContext(ctx, `
		SELECT range_id, device_id, tenant_id, source, loss_kind, severity,
		       seq_start, seq_end, event_count, last_event_id, loss_reason,
		       related_finding_ids, finding_ids_truncated, saturated_overflow, first_occurred_at, last_occurred_at
		FROM telemetry_loss_ranges
		ORDER BY range_id ASC
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var r LossRangeRecord
		var findJSON string
		var rSat, rTrunc int
		if err := rows.Scan(&r.RangeID, &r.DeviceID, &r.TenantID, &r.Source, &r.LossKind, &r.Severity,
			&r.SeqStart, &r.SeqEnd, &r.EventCount, &r.LastEventID, &r.LossReason,
			&findJSON, &rTrunc, &rSat, &r.FirstOccurredAt, &r.LastOccurredAt); err != nil {
			rows.Close()
			return nil, err
		}
		r.SaturatedOverflow = (rSat != 0)
		r.FindingIDsTruncated = (rTrunc != 0)
		if r.FindingIDsTruncated {
			summary.FindingIDsTruncated = true
		}
		if findJSON != "" {
			_ = json.Unmarshal([]byte(findJSON), &r.RelatedFindingIDs)
		}
		summary.Ranges = append(summary.Ranges, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rRows, err := s.db.QueryContext(ctx, `
		SELECT device_id, tenant_id, source, loss_kind, severity,
		       seq_start, seq_end, event_count, last_event_id, loss_reason,
		       related_finding_ids, finding_ids_truncated, first_occurred_at, last_occurred_at
		FROM telemetry_loss_attribution_rollups
		ORDER BY last_occurred_at ASC, tenant_id ASC, source ASC
	`)
	if err != nil {
		return nil, err
	}
	for rRows.Next() {
		var r LossAttributionRecord
		var findJSON string
		var rTrunc int
		if err := rRows.Scan(&r.DeviceID, &r.TenantID, &r.Source, &r.LossKind, &r.Severity,
			&r.SeqStart, &r.SeqEnd, &r.EventCount, &r.LastEventID, &r.LossReason,
			&findJSON, &rTrunc, &r.FirstOccurredAt, &r.LastOccurredAt); err != nil {
			rRows.Close()
			return nil, err
		}
		r.FindingIDsTruncated = (rTrunc != 0)
		if r.FindingIDsTruncated {
			summary.FindingIDsTruncated = true
		}
		if findJSON != "" {
			_ = json.Unmarshal([]byte(findJSON), &r.RelatedFindingIDs)
		}
		summary.AttributionRollups = append(summary.AttributionRollups, r)
	}
	if err := rRows.Err(); err != nil {
		rRows.Close()
		return nil, err
	}
	rRows.Close()

	oRows, err := s.db.QueryContext(ctx, `
		SELECT device_bucket, device_id, loss_kind, severity, event_count, distinct_streams_folded,
		       related_finding_ids, finding_ids_truncated, attribution_degraded, device_attribution_lost,
		       first_occurred_at, last_occurred_at
		FROM telemetry_loss_unattributed_overflow
		ORDER BY device_bucket ASC, loss_kind ASC, severity ASC
	`)
	if err != nil {
		return nil, err
	}
	for oRows.Next() {
		var o LossOverflowRecord
		var findJSON string
		var oTrunc, oAttrDeg, oDevLost int
		if err := oRows.Scan(&o.DeviceBucket, &o.DeviceID, &o.LossKind, &o.Severity, &o.EventCount, &o.DistinctStreamsFolded,
			&findJSON, &oTrunc, &oAttrDeg, &oDevLost, &o.FirstOccurredAt, &o.LastOccurredAt); err != nil {
			oRows.Close()
			return nil, err
		}
		o.AttributionDegraded = (oAttrDeg != 0) || true
		o.DeviceAttributionLost = (oDevLost != 0) || (o.DeviceBucket == LossDeviceBucketGlobal)
		o.SourceTenantAttributionLost = true
		o.ExactCountsPreserved = true
		o.SeqRangeLost = true
		o.FindingIDsTruncated = (oTrunc != 0)
		if o.FindingIDsTruncated {
			summary.FindingIDsTruncated = true
		}
		if findJSON != "" {
			_ = json.Unmarshal([]byte(findJSON), &o.RelatedFindingIDs)
		}
		summary.UnattributedOverflow = append(summary.UnattributedOverflow, o)
	}
	if err := oRows.Err(); err != nil {
		oRows.Close()
		return nil, err
	}
	oRows.Close()

	rejRows, err := s.db.QueryContext(ctx, `
		SELECT dedup_seq, event_id, device_id, tenant_id, source, severity, loss_reason, recorded_at
		FROM telemetry_rejected_events
		ORDER BY dedup_seq ASC
	`)
	if err != nil {
		return nil, err
	}
	for rejRows.Next() {
		var rr RejectedEventRecord
		if err := rejRows.Scan(&rr.DedupSeq, &rr.EventID, &rr.DeviceID, &rr.TenantID, &rr.Source, &rr.Severity, &rr.LossReason, &rr.RecordedAt); err != nil {
			rejRows.Close()
			return nil, err
		}
		summary.RecentRejectedEvents = append(summary.RecentRejectedEvents, rr)
	}
	if err := rejRows.Err(); err != nil {
		rejRows.Close()
		return nil, err
	}
	rejRows.Close()

	return summary, nil
}

// InspectFindingEvidence returns tracked finding-to-source-event dependencies and their durability state.
func (s *SQLiteStorage) InspectFindingEvidence(ctx context.Context, findingEventID string) ([]FindingEvidenceRef, error) {
	return s.InspectFindingEvidenceForTenant(ctx, "", findingEventID)
}

// InspectFindingEvidenceForTenant returns tracked dependencies filtered by optional tenantID and findingEventID.
func (s *SQLiteStorage) InspectFindingEvidenceForTenant(ctx context.Context, tenantID, findingEventID string) ([]FindingEvidenceRef, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	query := `
		SELECT finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason, updated_at
		FROM finding_evidence_refs
		WHERE 1=1
	`
	var args []interface{}
	if strings.TrimSpace(findingEventID) != "" {
		query += ` AND finding_event_id = ?`
		args = append(args, findingEventID)
	}
	if strings.TrimSpace(tenantID) != "" {
		query += ` AND tenant_id = ?`
		args = append(args, tenantID)
	}
	query += ` ORDER BY finding_event_id ASC, source_event_id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var refs []FindingEvidenceRef
	for rows.Next() {
		var ref FindingEvidenceRef
		if err := rows.Scan(&ref.FindingEventID, &ref.SourceEventID, &ref.TenantID, &ref.FindingSeverity,
			&ref.EvidenceState, &ref.LossReason, &ref.UpdatedAt); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, rows.Err()
}

func (s *SQLiteStorage) safeRecordRejectedLossLocked(ctx context.Context, tenantID, source, severity, eventID, reason string) (int64, bool, bool, error) {
	return s.safeRecordRejectedLossOn(ctx, s.db, tenantID, source, severity, eventID, reason)
}

func (s *SQLiteStorage) safeRecordRejectedLossOn(ctx context.Context, runner sqlRunner, tenantID, source, severity, eventID, reason string) (int64, bool, bool, error) {
	attrDegraded, devLost, recErr := s.recordRejectedBeforeCommitOn(ctx, runner, tenantID, source, severity, eventID, reason)
	if recErr != nil {
		log.Printf("ERROR: [SQLiteStorage] Failed to persist rejected write accounting for %s: %v", eventID, recErr)
	}
	var rejTotal int64
	if runner != nil {
		_ = runner.QueryRowContext(ctx, `SELECT rejected_before_commit_total FROM agent_state WHERE id = 1`).Scan(&rejTotal)
	}
	return rejTotal, attrDegraded, devLost, recErr
}

func makeAttributionDegradedSignal(source string, deviceLost bool) health.Signal {
	msg := "telemetry loss ledger overflow active: tenant/source attribution degraded while preserving exact counts"
	if deviceLost {
		msg = "telemetry loss ledger overflow active: device and tenant/source attribution degraded into global bucket while preserving exact counts"
	}
	return health.Signal{
		Type:       health.SignalTypeStorageAttributionDegraded,
		State:      health.StorageStateAttributionDegraded,
		Message:    msg,
		OccurredAt: time.Now().UTC(),
		Metadata: map[string]interface{}{
			"attribution_degraded":    true,
			"device_attribution_lost": deviceLost,
			"trigger":                 source,
		},
	}
}

func makeEvidenceRefsSaturatedSignal(source string) health.Signal {
	return health.Signal{
		Type:       health.SignalTypeStorageEvidenceRefsSat,
		State:      health.StorageStateEvidenceRefsSat,
		Message:    "finding evidence reference ledger saturated: oldest terminal refs compacted into durable counters",
		OccurredAt: time.Now().UTC(),
		Metadata: map[string]interface{}{
			"evidence_refs_saturated": true,
			"trigger":                 source,
		},
	}
}

func tableColumnsTx(ctx context.Context, tx *sql.Tx, tableName string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s);`, tableName))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

func tableSchemaStateTx(ctx context.Context, tx *sql.Tx, tableName string, required ...string) (exists bool, needsMigration bool, err error) {
	var rawSQL sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, tableName).Scan(&rawSQL)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	sqlText := rawSQL.String
	for _, needle := range required {
		if !strings.Contains(sqlText, needle) {
			return true, true, nil
		}
	}
	return true, false, nil
}

// migrateLossLedgerSchemaLocked deterministically upgrades legacy unconstrained loss tables
// (and folds stale ACTIVE_DEVICE overflow rows after identity rotation or DB cloning) in one serializable transaction.
func (s *SQLiteStorage) migrateLossLedgerSchemaLocked(ctx context.Context) error {
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rangesExists, rangesMig, err := tableSchemaStateTx(ctx, tx, "telemetry_loss_ranges",
		"CHECK (device_id != '')",
		"loss_kind IN ('QUOTA_PRUNED'",
		"severity IN ('DEBUG'",
		"seq_end >= seq_start",
		"json_type(related_finding_ids) = 'array'",
		"finding_ids_truncated IN (0, 1)",
		"saturated_overflow IN (0, 1)",
	)
	if err != nil {
		return err
	}
	rollupsExists, rollupsMig, err := tableSchemaStateTx(ctx, tx, "telemetry_loss_attribution_rollups",
		"CHECK (device_id != '')",
		"loss_kind IN ('QUOTA_PRUNED'",
		"severity IN ('DEBUG'",
		"PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)",
		"json_type(related_finding_ids) = 'array'",
		"finding_ids_truncated IN (0, 1)",
	)
	if err != nil {
		return err
	}
	overflowExists, overflowMig, err := tableSchemaStateTx(ctx, tx, "telemetry_loss_unattributed_overflow",
		"device_bucket IN ('ACTIVE_DEVICE', '__GLOBAL_DEVICE_OVERFLOW__')",
		"loss_kind IN ('QUOTA_PRUNED'",
		"severity IN ('DEBUG'",
		"PRIMARY KEY (device_bucket, loss_kind, severity)",
		"device_attribution_lost",
	)
	if err != nil {
		return err
	}
	sidecarExists, sidecarMig, err := tableSchemaStateTx(ctx, tx, "external_loss_sidecar_state",
		"id = 1",
		"last_applied_payload_sha256",
	)
	if err != nil {
		return err
	}

	activeDeviceID, err := readActiveDeviceIDTx(ctx, tx)
	if err != nil {
		return err
	}

	var staleActiveOverflow int
	if overflowExists && !overflowMig && activeDeviceID != "" {
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow
			WHERE device_bucket = 'ACTIVE_DEVICE' AND device_id != ?
		`, activeDeviceID).Scan(&staleActiveOverflow); err != nil {
			return err
		}
	}

	if rangesExists && !rangesMig &&
		rollupsExists && !rollupsMig &&
		overflowExists && !overflowMig &&
		sidecarExists && !sidecarMig &&
		staleActiveOverflow == 0 {
		return nil
	}

	if !rangesExists {
		if _, err := tx.ExecContext(ctx, lossRangesTableDDL("telemetry_loss_ranges")); err != nil {
			return err
		}
	}
	if !rollupsExists {
		if _, err := tx.ExecContext(ctx, lossAttributionRollupsTableDDL("telemetry_loss_attribution_rollups")); err != nil {
			return err
		}
	}
	if !overflowExists {
		if _, err := tx.ExecContext(ctx, lossUnattributedOverflowTableDDL("telemetry_loss_unattributed_overflow")); err != nil {
			return err
		}
	}
	if !sidecarExists {
		if _, err := tx.ExecContext(ctx, externalLossSidecarStateDDL); err != nil {
			return err
		}
	} else if sidecarMig {
		if _, err := tx.ExecContext(ctx, `DROP TABLE telemetry_loss_sidecar_state`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, externalLossSidecarStateDDL); err != nil {
			return err
		}
	}

	type pendingOverflowItem struct {
		rawDeviceID string
		lossKind    string
		severity    string
		eventCount  int64
		streams     int64
		findingIDs  []string
		findingTr   bool
		firstAt     string
	}
	var extraOverflow []pendingOverflowItem

	// 1. Rebuild legacy telemetry_loss_ranges into telemetry_loss_ranges_v2.
	if rangesMig {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS telemetry_loss_ranges_v2`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, lossRangesTableDDL("telemetry_loss_ranges_v2")); err != nil {
			return err
		}

		cols, err := tableColumnsTx(ctx, tx, "telemetry_loss_ranges")
		if err != nil {
			return err
		}
		truncSel := "0"
		if cols["finding_ids_truncated"] {
			truncSel = "COALESCE(finding_ids_truncated, 0)"
		}
		satSel := "0"
		if cols["saturated_overflow"] {
			satSel = "COALESCE(saturated_overflow, 0)"
		}
		findSel := "'[]'"
		if cols["related_finding_ids"] {
			findSel = "COALESCE(related_finding_ids, '[]')"
		}
		reasonSel := "''"
		if cols["loss_reason"] {
			reasonSel = "COALESCE(loss_reason, '')"
		}
		lastEvSel := "''"
		if cols["last_event_id"] {
			lastEvSel = "COALESCE(last_event_id, '')"
		}

		type legacyRangeRow struct {
			rangeID   sql.NullInt64
			devID     sql.NullString
			tenantID  sql.NullString
			source    sql.NullString
			lossKind  sql.NullString
			severity  sql.NullString
			seqStart  sql.NullInt64
			seqEnd    sql.NullInt64
			cnt       sql.NullInt64
			lastEvID  sql.NullString
			reason    sql.NullString
			findJSON  sql.NullString
			findTrunc sql.NullInt64
			sat       sql.NullInt64
			firstAt   sql.NullString
			lastAt    sql.NullString
		}

		q := fmt.Sprintf(`
			SELECT range_id, COALESCE(device_id, ''), COALESCE(tenant_id, ''), COALESCE(source, ''),
			       COALESCE(loss_kind, ''), COALESCE(severity, ''),
			       COALESCE(seq_start, 0), COALESCE(seq_end, 0), COALESCE(event_count, 0),
			       %s, %s, %s, %s, %s,
			       COALESCE(first_occurred_at, CURRENT_TIMESTAMP), COALESCE(last_occurred_at, CURRENT_TIMESTAMP)
			FROM telemetry_loss_ranges
			ORDER BY range_id ASC
		`, lastEvSel, reasonSel, findSel, truncSel, satSel)

		rows, err := tx.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		var legacyRanges []legacyRangeRow
		for rows.Next() {
			var r legacyRangeRow
			if err := rows.Scan(
				&r.rangeID, &r.devID, &r.tenantID, &r.source,
				&r.lossKind, &r.severity,
				&r.seqStart, &r.seqEnd, &r.cnt,
				&r.lastEvID, &r.reason, &r.findJSON, &r.findTrunc, &r.sat,
				&r.firstAt, &r.lastAt,
			); err != nil {
				rows.Close()
				return err
			}
			legacyRanges = append(legacyRanges, r)
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return rErr
		}
		rows.Close()

		for _, r := range legacyRanges {
			canonKind := canonicalLossKind(r.lossKind.String)
			canonSev := canonicalLossSeverity(r.severity.String)
			cnt := r.cnt.Int64
			if cnt < 0 {
				cnt = 0
			}
			seqStart := r.seqStart.Int64
			if seqStart < 0 {
				seqStart = 0
			}
			seqEnd := r.seqEnd.Int64
			if seqEnd < seqStart {
				seqEnd = seqStart
			}
			parsedF, parseTrunc := parseRelatedFindingsSafe(r.findJSON.String)
			boundedF, trunc := mergeBoundedIDsWithFlag(nil, parsedF, maxRelatedFindingIDs, r.findTrunc.Int64 != 0 || parseTrunc)
			firstAt := strings.TrimSpace(r.firstAt.String)
			if firstAt == "" {
				firstAt = time.Now().UTC().Format("2006-01-02 15:04:05")
			}
			lastAt := strings.TrimSpace(r.lastAt.String)
			if lastAt == "" {
				lastAt = firstAt
			}

			devValid := isValidDeviceIdentity(activeDeviceID, r.devID.String)
			attrValid := r.source.String != queueBucketOverflowSource &&
				isValidAttributionValue(r.tenantID.String, maxLossTenantIDRunes) &&
				isValidAttributionValue(r.source.String, maxLossSourceRunes)

			if !devValid || !attrValid {
				rawDev := activeDeviceID
				if !devValid {
					rawDev = LossDeviceBucketGlobal
				}
				extraOverflow = append(extraOverflow, pendingOverflowItem{
					rawDeviceID: rawDev,
					lossKind:    canonKind,
					severity:    canonSev,
					eventCount:  cnt,
					streams:     1,
					findingIDs:  boundedF,
					findingTr:   trunc,
					firstAt:     firstAt,
				})
				continue
			}

			fBytes, _ := json.Marshal(nonNilSlice(boundedF))
			truncInt := 0
			if trunc {
				truncInt = 1
			}
			satInt := 0
			if r.sat.Int64 != 0 {
				satInt = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO telemetry_loss_ranges_v2 (
					range_id, device_id, tenant_id, source, loss_kind, severity,
					seq_start, seq_end, event_count, last_event_id, loss_reason,
					related_finding_ids, finding_ids_truncated, saturated_overflow,
					first_occurred_at, last_occurred_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, r.rangeID.Int64, activeDeviceID,
				clampRunes(r.tenantID.String, maxLossTenantIDRunes),
				clampRunes(r.source.String, maxLossSourceRunes),
				canonKind, canonSev,
				seqStart, seqEnd, cnt,
				clampRunes(r.lastEvID.String, maxLossEventIDRunes),
				clampRunes(r.reason.String, maxLossReasonRunes),
				string(fBytes), truncInt, satInt, firstAt, lastAt); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `DROP TABLE telemetry_loss_ranges`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE telemetry_loss_ranges_v2 RENAME TO telemetry_loss_ranges`); err != nil {
			return err
		}
	}

	// 2. Rebuild legacy telemetry_loss_attribution_rollups in Go (merging canonical key collisions cleanly).
	if rollupsMig {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS telemetry_loss_attribution_rollups_v2`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, lossAttributionRollupsTableDDL("telemetry_loss_attribution_rollups_v2")); err != nil {
			return err
		}

		cols, err := tableColumnsTx(ctx, tx, "telemetry_loss_attribution_rollups")
		if err != nil {
			return err
		}
		devSel := "''"
		if cols["device_id"] {
			devSel = "COALESCE(device_id, '')"
		}
		truncSel := "0"
		if cols["finding_ids_truncated"] {
			truncSel = "COALESCE(finding_ids_truncated, 0)"
		}
		findSel := "'[]'"
		if cols["related_finding_ids"] {
			findSel = "COALESCE(related_finding_ids, '[]')"
		}
		reasonSel := "''"
		if cols["loss_reason"] {
			reasonSel = "COALESCE(loss_reason, '')"
		}
		lastEvSel := "''"
		if cols["last_event_id"] {
			lastEvSel = "COALESCE(last_event_id, '')"
		}

		type legacyRollupRow struct {
			devID     sql.NullString
			tenantID  sql.NullString
			source    sql.NullString
			lossKind  sql.NullString
			severity  sql.NullString
			seqStart  sql.NullInt64
			seqEnd    sql.NullInt64
			cnt       sql.NullInt64
			lastEvID  sql.NullString
			reason    sql.NullString
			findJSON  sql.NullString
			findTrunc sql.NullInt64
			firstAt   sql.NullString
			lastAt    sql.NullString
		}

		q := fmt.Sprintf(`
			SELECT %s, COALESCE(tenant_id, ''), COALESCE(source, ''),
			       COALESCE(loss_kind, ''), COALESCE(severity, ''),
			       COALESCE(seq_start, 0), COALESCE(seq_end, 0), COALESCE(event_count, 0),
			       %s, %s, %s, %s,
			       COALESCE(first_occurred_at, CURRENT_TIMESTAMP), COALESCE(last_occurred_at, CURRENT_TIMESTAMP)
			FROM telemetry_loss_attribution_rollups
		`, devSel, lastEvSel, reasonSel, findSel, truncSel)

		rows, err := tx.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		var legacyRollups []legacyRollupRow
		for rows.Next() {
			var r legacyRollupRow
			if err := rows.Scan(
				&r.devID, &r.tenantID, &r.source,
				&r.lossKind, &r.severity,
				&r.seqStart, &r.seqEnd, &r.cnt,
				&r.lastEvID, &r.reason, &r.findJSON, &r.findTrunc,
				&r.firstAt, &r.lastAt,
			); err != nil {
				rows.Close()
				return err
			}
			legacyRollups = append(legacyRollups, r)
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return rErr
		}
		rows.Close()

		type rollupKey struct {
			deviceID string
			tenantID string
			source   string
			kind     string
			severity string
		}
		type rollupAcc struct {
			key      rollupKey
			seqStart int64
			seqEnd   int64
			cnt      int64
			lastEvID string
			reason   string
			findings []string
			trunc    bool
			firstAt  string
			lastAt   string
		}
		mergedMap := make(map[rollupKey]*rollupAcc, len(legacyRollups))
		var keys []rollupKey

		for _, r := range legacyRollups {
			canonKind := canonicalLossKind(r.lossKind.String)
			canonSev := canonicalLossSeverity(r.severity.String)
			cnt := r.cnt.Int64
			if cnt < 0 {
				cnt = 0
			}
			seqStart := r.seqStart.Int64
			if seqStart < 0 {
				seqStart = 0
			}
			seqEnd := r.seqEnd.Int64
			if seqEnd < seqStart {
				seqEnd = seqStart
			}
			parsedF, parseTrunc := parseRelatedFindingsSafe(r.findJSON.String)
			boundedF, trunc := mergeBoundedIDsWithFlag(nil, parsedF, maxRelatedFindingIDs, r.findTrunc.Int64 != 0 || parseTrunc)
			firstAt := strings.TrimSpace(r.firstAt.String)
			if firstAt == "" {
				firstAt = time.Now().UTC().Format("2006-01-02 15:04:05")
			}
			lastAt := strings.TrimSpace(r.lastAt.String)
			if lastAt == "" {
				lastAt = firstAt
			}

			devValid := isValidDeviceIdentity(activeDeviceID, r.devID.String)
			attrValid := r.source.String != queueBucketOverflowSource &&
				isValidAttributionValue(r.tenantID.String, maxLossTenantIDRunes) &&
				isValidAttributionValue(r.source.String, maxLossSourceRunes)

			if !devValid || !attrValid {
				rawDev := activeDeviceID
				if !devValid {
					rawDev = LossDeviceBucketGlobal
				}
				extraOverflow = append(extraOverflow, pendingOverflowItem{
					rawDeviceID: rawDev,
					lossKind:    canonKind,
					severity:    canonSev,
					eventCount:  cnt,
					streams:     1,
					findingIDs:  boundedF,
					findingTr:   trunc,
					firstAt:     firstAt,
				})
				continue
			}

			k := rollupKey{
				deviceID: activeDeviceID,
				tenantID: clampRunes(r.tenantID.String, maxLossTenantIDRunes),
				source:   clampRunes(r.source.String, maxLossSourceRunes),
				kind:     canonKind,
				severity: canonSev,
			}
			evIDClean := clampRunes(r.lastEvID.String, maxLossEventIDRunes)
			reasonClean := clampRunes(r.reason.String, maxLossReasonRunes)

			if existing, ok := mergedMap[k]; ok {
				existing.seqStart, existing.seqEnd = combineSeqBounds(existing.seqStart, existing.seqEnd, seqStart, seqEnd)
				existing.cnt += cnt
				if evIDClean != "" {
					existing.lastEvID = evIDClean
				}
				if reasonClean != "" {
					existing.reason = reasonClean
				}
				existing.findings, existing.trunc = mergeBoundedIDsWithFlag(
					existing.findings, boundedF, maxRelatedFindingIDs, existing.trunc || trunc,
				)
				if firstAt != "" && (existing.firstAt == "" || firstAt < existing.firstAt) {
					existing.firstAt = firstAt
				}
				if lastAt != "" && (existing.lastAt == "" || lastAt > existing.lastAt) {
					existing.lastAt = lastAt
				}
			} else {
				mergedMap[k] = &rollupAcc{
					key:      k,
					seqStart: seqStart,
					seqEnd:   seqEnd,
					cnt:      cnt,
					lastEvID: evIDClean,
					reason:   reasonClean,
					findings: boundedF,
					trunc:    trunc,
					firstAt:  firstAt,
					lastAt:   lastAt,
				}
				keys = append(keys, k)
			}
		}

		sort.Slice(keys, func(i, j int) bool {
			a, b := keys[i], keys[j]
			if a.tenantID != b.tenantID {
				return a.tenantID < b.tenantID
			}
			if a.source != b.source {
				return a.source < b.source
			}
			if a.kind != b.kind {
				return a.kind < b.kind
			}
			return a.severity < b.severity
		})

		for _, k := range keys {
			acc := mergedMap[k]
			fBytes, _ := json.Marshal(nonNilSlice(acc.findings))
			truncInt := 0
			if acc.trunc {
				truncInt = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO telemetry_loss_attribution_rollups_v2 (
					device_id, tenant_id, source, loss_kind, severity,
					seq_start, seq_end, event_count, last_event_id, loss_reason,
					related_finding_ids, finding_ids_truncated, first_occurred_at, last_occurred_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, acc.key.deviceID, acc.key.tenantID, acc.key.source, acc.key.kind, acc.key.severity,
				acc.seqStart, acc.seqEnd, acc.cnt, acc.lastEvID, acc.reason,
				string(fBytes), truncInt, acc.firstAt, acc.lastAt); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `DROP TABLE telemetry_loss_attribution_rollups`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE telemetry_loss_attribution_rollups_v2 RENAME TO telemetry_loss_attribution_rollups`); err != nil {
			return err
		}
	}

	// 3. Rebuild legacy telemetry_loss_unattributed_overflow in Go into 98-row bounded telemetry_loss_unattributed_overflow_v2.
	if overflowMig {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS telemetry_loss_unattributed_overflow_v2`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, lossUnattributedOverflowTableDDL("telemetry_loss_unattributed_overflow_v2")); err != nil {
			return err
		}

		cols, err := tableColumnsTx(ctx, tx, "telemetry_loss_unattributed_overflow")
		if err != nil {
			return err
		}
		bucketSel := "''"
		if cols["device_bucket"] {
			bucketSel = "COALESCE(device_bucket, '')"
		}
		devLostSel := "0"
		if cols["device_attribution_lost"] {
			devLostSel = "COALESCE(device_attribution_lost, 0)"
		}
		truncSel := "0"
		if cols["finding_ids_truncated"] {
			truncSel = "COALESCE(finding_ids_truncated, 0)"
		}
		findSel := "'[]'"
		if cols["related_finding_ids"] {
			findSel = "COALESCE(related_finding_ids, '[]')"
		}
		streamsSel := "1"
		if cols["distinct_streams_folded"] {
			streamsSel = "COALESCE(distinct_streams_folded, 1)"
		}

		type legacyOvRow struct {
			bucket    sql.NullString
			devID     sql.NullString
			lossKind  sql.NullString
			severity  sql.NullString
			cnt       sql.NullInt64
			streams   sql.NullInt64
			findJSON  sql.NullString
			findTrunc sql.NullInt64
			devLost   sql.NullInt64
			firstAt   sql.NullString
			lastAt    sql.NullString
		}

		q := fmt.Sprintf(`
			SELECT %s, COALESCE(device_id, ''), COALESCE(loss_kind, ''), COALESCE(severity, ''),
			       COALESCE(event_count, 0), %s, %s, %s, %s,
			       COALESCE(first_occurred_at, CURRENT_TIMESTAMP), COALESCE(last_occurred_at, CURRENT_TIMESTAMP)
			FROM telemetry_loss_unattributed_overflow
		`, bucketSel, streamsSel, findSel, truncSel, devLostSel)

		rows, err := tx.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		var legacyOvs []legacyOvRow
		for rows.Next() {
			var r legacyOvRow
			if err := rows.Scan(
				&r.bucket, &r.devID, &r.lossKind, &r.severity,
				&r.cnt, &r.streams, &r.findJSON, &r.findTrunc, &r.devLost,
				&r.firstAt, &r.lastAt,
			); err != nil {
				rows.Close()
				return err
			}
			legacyOvs = append(legacyOvs, r)
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return rErr
		}
		rows.Close()

		type ovKey struct {
			bucket   string
			kind     string
			severity string
		}
		type ovAcc struct {
			key      ovKey
			deviceID string
			cnt      int64
			streams  int64
			findings []string
			trunc    bool
			devLost  bool
			firstAt  string
			lastAt   string
		}
		ovMap := make(map[ovKey]*ovAcc, len(legacyOvs))
		var ovKeys []ovKey

		for _, r := range legacyOvs {
			canonKind := canonicalLossKind(r.lossKind.String)
			canonSev := canonicalLossSeverity(r.severity.String)
			cnt := r.cnt.Int64
			if cnt < 0 {
				cnt = 0
			}
			streams := r.streams.Int64
			if streams < 1 {
				streams = 1
			}
			parsedF, parseTrunc := parseRelatedFindingsSafe(r.findJSON.String)
			boundedF, trunc := mergeBoundedIDsWithFlag(nil, parsedF, maxRelatedFindingIDs, r.findTrunc.Int64 != 0 || parseTrunc)
			firstAt := strings.TrimSpace(r.firstAt.String)
			if firstAt == "" {
				firstAt = time.Now().UTC().Format("2006-01-02 15:04:05")
			}
			lastAt := strings.TrimSpace(r.lastAt.String)
			if lastAt == "" {
				lastAt = firstAt
			}

			bucket := LossDeviceBucketGlobal
			storedDev := LossDeviceBucketGlobal
			devLost := true
			if isValidDeviceIdentity(activeDeviceID, r.devID.String) &&
				r.bucket.String != LossDeviceBucketGlobal &&
				r.devLost.Int64 == 0 {
				bucket = LossDeviceBucketActive
				storedDev = activeDeviceID
				devLost = false
			}

			k := ovKey{bucket: bucket, kind: canonKind, severity: canonSev}
			if existing, ok := ovMap[k]; ok {
				existing.cnt += cnt
				existing.streams += streams
				existing.findings, existing.trunc = mergeBoundedIDsWithFlag(
					existing.findings, boundedF, maxRelatedFindingIDs, existing.trunc || trunc,
				)
				if devLost {
					existing.devLost = true
				}
				if firstAt != "" && (existing.firstAt == "" || firstAt < existing.firstAt) {
					existing.firstAt = firstAt
				}
				if lastAt != "" && (existing.lastAt == "" || lastAt > existing.lastAt) {
					existing.lastAt = lastAt
				}
			} else {
				ovMap[k] = &ovAcc{
					key:      k,
					deviceID: storedDev,
					cnt:      cnt,
					streams:  streams,
					findings: boundedF,
					trunc:    trunc,
					devLost:  devLost,
					firstAt:  firstAt,
					lastAt:   lastAt,
				}
				ovKeys = append(ovKeys, k)
			}
		}

		sort.Slice(ovKeys, func(i, j int) bool {
			a, b := ovKeys[i], ovKeys[j]
			if a.bucket != b.bucket {
				return a.bucket < b.bucket
			}
			if a.kind != b.kind {
				return a.kind < b.kind
			}
			return a.severity < b.severity
		})

		for _, k := range ovKeys {
			acc := ovMap[k]
			fBytes, _ := json.Marshal(nonNilSlice(acc.findings))
			truncInt := 0
			if acc.trunc {
				truncInt = 1
			}
			devLostInt := 0
			if acc.devLost {
				devLostInt = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO telemetry_loss_unattributed_overflow_v2 (
					device_bucket, loss_kind, severity, device_id,
					event_count, distinct_streams_folded, related_finding_ids, finding_ids_truncated,
					attribution_degraded, device_attribution_lost, first_occurred_at, last_occurred_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
			`, acc.key.bucket, acc.key.kind, acc.key.severity, acc.deviceID,
				acc.cnt, acc.streams, string(fBytes), truncInt, devLostInt, acc.firstAt, acc.lastAt); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `DROP TABLE telemetry_loss_unattributed_overflow`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE telemetry_loss_unattributed_overflow_v2 RENAME TO telemetry_loss_unattributed_overflow`); err != nil {
			return err
		}
	}

	// 4. Post-swap reconciliation: fold invalidated rows from legacy ranges/rollups and stale ACTIVE_DEVICE rows.
	for _, item := range extraOverflow {
		if _, _, err := upsertOverflowBucketTx(
			ctx, tx, activeDeviceID, item.rawDeviceID,
			item.lossKind, item.severity, item.eventCount, item.streams,
			item.findingIDs, item.findingTr, item.firstAt,
		); err != nil {
			return err
		}
	}

	if activeDeviceID != "" {
		if err := foldPreviousActiveOverflowToGlobalTx(ctx, tx, activeDeviceID); err != nil {
			return err
		}
	}

	// 5. Enforce bounded caps in case legacy tables exceeded limits prior to migration.
	var rangeCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_ranges`).Scan(&rangeCount); err != nil {
		return err
	}
	rangeSaturated := false
	for rangeCount > maxLossRangeRows {
		if _, _, err := compactLossLedgerOnePairTx(ctx, tx, activeDeviceID); err != nil {
			return err
		}
		rangeSaturated = true
		rangeCount--
	}

	var rollupCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_attribution_rollups`).Scan(&rollupCount); err != nil {
		return err
	}
	for rollupCount > maxAttributionRollupRows {
		if _, err := foldOldestAttributionToOverflowTx(ctx, tx, activeDeviceID); err != nil {
			return err
		}
		rollupCount--
	}

	var ovTotal, globalOvTotal int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow`).Scan(&ovTotal); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow
		WHERE device_bucket = '__GLOBAL_DEVICE_OVERFLOW__' OR device_attribution_lost = 1
	`).Scan(&globalOvTotal); err != nil {
		return err
	}

	if rangeSaturated || ovTotal > 0 || globalOvTotal > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE agent_state
			SET loss_ledger_saturated = CASE WHEN ? = 1 THEN 1 ELSE loss_ledger_saturated END,
			    attribution_degraded = CASE WHEN ? > 0 THEN 1 ELSE attribution_degraded END,
			    device_attribution_lost = CASE WHEN ? > 0 THEN 1 ELSE device_attribution_lost END
			WHERE id = 1
		`, boolToInt(rangeSaturated), ovTotal, globalOvTotal); err != nil {
			return err
		}
	}

	if s.testFaultInjectLossMigrationCommit != nil {
		if err := s.testFaultInjectLossMigrationCommit(); err != nil {
			return fmt.Errorf("injected loss migration fault: %w", err)
		}
	}

	return tx.Commit()
}

// RotateActiveDeviceID updates the local endpoint's active device_id transactionally while
// folding any previous ACTIVE_DEVICE overflow rows into __GLOBAL_DEVICE_OVERFLOW__ instead of relabeling them.
func (s *SQLiteStorage) RotateActiveDeviceID(ctx context.Context, newDeviceID string) error {
	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	trimmed := strings.TrimSpace(newDeviceID)
	if trimmed == "" ||
		trimmed != newDeviceID ||
		trimmed == LossDeviceBucketGlobal ||
		strings.EqualFold(trimmed, "unknown") ||
		!isValidAttributionValue(trimmed, maxLossDeviceIDRunes) {
		return fmt.Errorf("invalid active device_id %q", newDeviceID)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var staleCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow
		WHERE device_bucket = 'ACTIVE_DEVICE' AND device_id != ?
	`, trimmed).Scan(&staleCount); err != nil {
		return err
	}

	if err := foldPreviousActiveOverflowToGlobalTx(ctx, tx, trimmed); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET device_id = ? WHERE id = 1`, trimmed); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	s.deviceID = trimmed
	if staleCount > 0 {
		pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("device_id_rotation", true))
	}
	return nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
