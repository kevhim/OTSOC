package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// Deterministic per-row structural and B-tree index overhead estimates in bytes for SQLite readiness reporting.
	scanStatusEstimatedOverheadBytes   int64 = 96
	evidenceRefEstimatedOverheadBytes  int64 = 64
	retentionReadinessLockPollInterval       = 2 * time.Millisecond
)

func pendingGatedRetentionDecisions() []string {
	return []string{
		"retention_option_and_recent_window",
		"MaxProtectedStatusBytes",
		"MaxCompactedStatusRefs",
		"MaxPendingPrefixWindow",
		"MaxExceptionalSequenceRecords",
		"MaxErrorSignatureRollups",
		"protected_status_saturation_and_overflow_behavior",
		"active_finding_evidence_refs_cap_or_snapshot",
		"central_postgresql_evidence_archival",
		"scan_status_conflicts_ttl",
	}
}

func hasValidStreamIdentity(devID, genID string, seqNo int64) bool {
	if strings.TrimSpace(devID) == "" || seqNo <= 0 {
		return false
	}
	parsed, err := uuid.Parse(strings.TrimSpace(genID))
	return err == nil && parsed != uuid.Nil
}

func isProtectedScanStatus(status string) bool {
	return status != "COMPLETE_NO_FINDINGS"
}

// StatusClassReadiness reports row counts, estimated bytes, and ACK split for one status category.
type StatusClassReadiness struct {
	Rows                  int64 `json:"rows"`
	EstimatedBytes        int64 `json:"estimated_bytes"`
	AckedRows             int64 `json:"acked_rows"`
	AckedEstimatedBytes   int64 `json:"acked_estimated_bytes"`
	UnackedRows           int64 `json:"unacked_rows"`
	UnackedEstimatedBytes int64 `json:"unacked_estimated_bytes"`
}

func (c *StatusClassReadiness) add(acked bool, estBytes int64) {
	c.Rows++
	c.EstimatedBytes += estBytes
	if acked {
		c.AckedRows++
		c.AckedEstimatedBytes += estBytes
	} else {
		c.UnackedRows++
		c.UnackedEstimatedBytes += estBytes
	}
}

// ScanStatusClassBreakdown groups scan-status counts and estimated bytes by policy status class.
type ScanStatusClassBreakdown struct {
	CompleteNoFindings   StatusClassReadiness `json:"complete_no_findings"`
	CompleteWithFindings StatusClassReadiness `json:"complete_with_findings"`
	Partial              StatusClassReadiness `json:"partial"`
	Failed               StatusClassReadiness `json:"failed"`
	ProtectedTotal       StatusClassReadiness `json:"protected_total"`
	Other                StatusClassReadiness `json:"other,omitempty"`
}

// TenantScanStatusReadiness captures per-tenant scan-status counts and byte totals without cross-tenant mixing.
type TenantScanStatusReadiness struct {
	TenantID              string `json:"tenant_id"`
	TotalRows             int64  `json:"total_rows"`
	TotalEstimatedBytes   int64  `json:"total_estimated_bytes"`
	AckedRows             int64  `json:"acked_rows"`
	AckedEstimatedBytes   int64  `json:"acked_estimated_bytes"`
	UnackedRows           int64  `json:"unacked_rows"`
	UnackedEstimatedBytes int64  `json:"unacked_estimated_bytes"`
	ProtectedRows         int64  `json:"protected_rows"`
	ProtectedBytes        int64  `json:"protected_estimated_bytes"`
	UnattributedRows      int64  `json:"unattributed_stream_rows"`
}

// ProtectedCapacityPressure measures SQLite disk pressure and protected-status footprint relative to quotas.
type ProtectedCapacityPressure struct {
	QuotaBytes                     int64   `json:"quota_bytes"`
	PhysicalDBBytes                int64   `json:"physical_db_bytes"`
	PhysicalWALBytes               int64   `json:"physical_wal_bytes"`
	PhysicalSHMBytes               int64   `json:"physical_shm_bytes"`
	PhysicalTotalBytes             int64   `json:"physical_total_bytes"`
	LogicalUsedBytes               int64   `json:"logical_used_bytes"`
	FreelistBytes                  int64   `json:"freelist_bytes"`
	StoragePressureState           string  `json:"storage_pressure_state"`
	CriticalEmergencyWritesTotal   int64   `json:"critical_emergency_writes_total"`
	ProtectedRows                  int64   `json:"protected_rows"`
	ProtectedEstimatedBytes        int64   `json:"protected_estimated_bytes"`
	ProtectedAckedRows             int64   `json:"protected_acked_rows"`
	ProtectedAckedEstimatedBytes   int64   `json:"protected_acked_estimated_bytes"`
	ProtectedUnackedRows           int64   `json:"protected_unacked_rows"`
	ProtectedUnackedEstimatedBytes int64   `json:"protected_unacked_estimated_bytes"`
	MaxProtectedStatusBytes        int64   `json:"max_protected_status_bytes"`
	ProtectedCapConfigured         bool    `json:"protected_cap_configured"`
	ProtectedBytesOverQuota        bool    `json:"protected_bytes_over_quota"`
	ProtectedCapExceeded           bool    `json:"protected_cap_exceeded"`
	ProtectedQuotaSharePercent     float64 `json:"protected_quota_share_percent,omitempty"`
	Saturated                      bool    `json:"saturated"`
}

// ScanStatusReadinessReport summarizes durable scan-status rows, byte usage, stream attribution, and pressure.
type ScanStatusReadinessReport struct {
	TotalRows                int64                       `json:"total_rows"`
	TotalEstimatedBytes      int64                       `json:"total_estimated_bytes"`
	TotalPayloadBytes        int64                       `json:"total_payload_bytes"`
	AckedRows                int64                       `json:"acked_rows"`
	AckedEstimatedBytes      int64                       `json:"acked_estimated_bytes"`
	UnackedRows              int64                       `json:"unacked_rows"`
	UnackedEstimatedBytes    int64                       `json:"unacked_estimated_bytes"`
	UnattributedStreamRows   int64                       `json:"unattributed_stream_rows"`
	UnattributedStreamBytes  int64                       `json:"unattributed_stream_estimated_bytes"`
	EligibleUnderPolicyRows  int64                       `json:"eligible_under_policy_rows"`
	EligibleUnderPolicyBytes int64                       `json:"eligible_under_policy_estimated_bytes"`
	ByClass                  ScanStatusClassBreakdown    `json:"by_class"`
	Pressure                 ProtectedCapacityPressure   `json:"protected_capacity_pressure"`
	TenantBreakdown          []TenantScanStatusReadiness `json:"tenant_breakdown,omitempty"`
}

// SequenceGapSpan represents an unresolved contiguous sequence gap and its exact sequence span length.
type SequenceGapSpan struct {
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	SeqStart           int64  `json:"seq_start"`
	SeqEnd             int64  `json:"seq_end"`
	Span               int64  `json:"span"`
	GapReason          string `json:"gap_reason"`
}

// SequenceStreamReadiness captures per-stream watermark, disposition, gap, and prefix-blockage state.
type SequenceStreamReadiness struct {
	DeviceID                    string `json:"device_id"`
	StreamGenerationID          string `json:"stream_generation_id"`
	ContiguousPrefixSeq         int64  `json:"contiguous_prefix_seq"`
	RowsAboveWatermark          int64  `json:"rows_above_watermark"`
	PendingScanRows             int64  `json:"pending_scan_rows"`
	ScannedRows                 int64  `json:"scanned_rows"`
	PrunedUnscannedRows         int64  `json:"pruned_unscanned_rows"`
	NonScannableRows            int64  `json:"non_scannable_rows"`
	LegacyUnresolvedRows        int64  `json:"legacy_unresolved_rows"`
	TerminalRows                int64  `json:"terminal_rows"`
	RetiredScannedTotal         int64  `json:"retired_scanned_total"`
	RetiredPrunedUnscannedTotal int64  `json:"retired_pruned_unscanned_total"`
	RetiredNonScannableTotal    int64  `json:"retired_non_scannable_total"`
	UnresolvedGapCount          int64  `json:"unresolved_gap_count"`
	UnresolvedGapSequences      int64  `json:"unresolved_gap_sequences"`
	ImplicitGapCount            int64  `json:"implicit_gap_count"`
	ImplicitGapSequences        int64  `json:"implicit_gap_sequences"`
	Blocked                     bool   `json:"blocked"`
	BlockedAtSeq                int64  `json:"blocked_at_seq,omitempty"`
	BlockReason                 string `json:"block_reason,omitempty"`
	PendingPrefixBoundsExceeded bool   `json:"pending_prefix_bounds_exceeded"`
}

// SequenceLedgerReadinessReport summarizes sequence-ledger readiness, gaps, prefix blockage, and bounds.
type SequenceLedgerReadinessReport struct {
	SequenceLedgerMigrated      bool                      `json:"sequence_ledger_migrated"`
	TenantScopedStates          bool                      `json:"tenant_scoped_states"`
	StreamWatermarksShared      bool                      `json:"stream_watermarks_shared"`
	Bounds                      SequenceLedgerBounds      `json:"bounds"`
	BoundsConfigured            bool                      `json:"bounds_configured"`
	PartialBoundsConfigured     bool                      `json:"partial_bounds_configured"`
	RowsAboveWatermark          int64                     `json:"rows_above_watermark"`
	ActiveLedgerTotalRows       int64                     `json:"active_ledger_total_rows"`
	PendingScanRows             int64                     `json:"pending_scan_rows"`
	ScannedRows                 int64                     `json:"scanned_rows"`
	PrunedUnscannedRows         int64                     `json:"pruned_unscanned_rows"`
	NonScannableRows            int64                     `json:"non_scannable_rows"`
	LegacyUnresolvedRows        int64                     `json:"legacy_unresolved_rows"`
	TerminalRows                int64                     `json:"terminal_rows"`
	RetiredScannedTotal         int64                     `json:"retired_scanned_total"`
	RetiredPrunedUnscannedTotal int64                     `json:"retired_pruned_unscanned_total"`
	RetiredNonScannableTotal    int64                     `json:"retired_non_scannable_total"`
	UnresolvedGapCount          int64                     `json:"unresolved_gap_count"`
	UnresolvedGapSequences      int64                     `json:"unresolved_gap_sequences"`
	ImplicitGapCount            int64                     `json:"implicit_gap_count"`
	ImplicitGapSequences        int64                     `json:"implicit_gap_sequences"`
	GapSpans                    []SequenceGapSpan         `json:"gap_spans,omitempty"`
	Blocked                     bool                      `json:"blocked"`
	BlockReason                 string                    `json:"block_reason,omitempty"`
	BlockedStreamsCount         int                       `json:"blocked_streams_count"`
	MaxStreamRowsAboveWatermark int64                     `json:"max_stream_rows_above_watermark"`
	PendingPrefixBoundsExceeded bool                      `json:"pending_prefix_bounds_exceeded"`
	ExceptionalRecordsCount     int64                     `json:"exceptional_records_count"`
	ExceptionalBoundsExceeded   bool                      `json:"exceptional_bounds_exceeded"`
	BoundsWouldBeExceeded       bool                      `json:"bounds_would_be_exceeded"`
	Streams                     []SequenceStreamReadiness `json:"streams,omitempty"`
}

// EvidenceRefClassMetrics captures row count and estimated bytes for one finding_evidence_refs state.
type EvidenceRefClassMetrics struct {
	Rows           int64 `json:"rows"`
	EstimatedBytes int64 `json:"estimated_bytes"`
}

// PrunedSourceFindingRef identifies a finding whose source telemetry row has already been pruned under quota pressure.
type PrunedSourceFindingRef struct {
	FindingEventID  string `json:"finding_event_id"`
	SourceEventID   string `json:"source_event_id"`
	TenantID        string `json:"tenant_id"`
	FindingSeverity string `json:"finding_severity"`
	EvidenceState   string `json:"evidence_state"`
	LossReason      string `json:"loss_reason"`
}

// FindingEvidenceReadinessReport summarizes ACTIVE vs terminal finding_evidence_refs capacity and pruned-source exposure.
type FindingEvidenceReadinessReport struct {
	TotalRefs                        int64                              `json:"total_refs"`
	TotalEstimatedBytes              int64                              `json:"total_estimated_bytes"`
	ActiveRefs                       int64                              `json:"active_refs"`
	ActiveEstimatedBytes             int64                              `json:"active_estimated_bytes"`
	TerminalRefs                     int64                              `json:"terminal_refs"`
	TerminalEstimatedBytes           int64                              `json:"terminal_estimated_bytes"`
	CompactableTerminalPoolRefs      int64                              `json:"compactable_terminal_pool_refs"`
	CompactableTerminalPoolBytes     int64                              `json:"compactable_terminal_pool_bytes"`
	TerminalRefCap                   int                                `json:"terminal_ref_cap"`
	ActiveRefsBounded                bool                               `json:"active_refs_bounded"`
	EvidenceLossTotal                int64                              `json:"evidence_loss_total"`
	CompactedEvidenceRefsTotal       int64                              `json:"compacted_evidence_refs_total"`
	EvidenceRefsSaturated            bool                               `json:"evidence_refs_saturated"`
	TerminalPoolAtOrAboveCap         bool                               `json:"terminal_pool_at_or_above_cap"`
	FindingsWithPrunedSourceCount    int64                              `json:"findings_with_pruned_source_count"`
	DistinctFindingsWithPrunedSource int64                              `json:"distinct_findings_with_pruned_source"`
	PrunedSourceFindings             []PrunedSourceFindingRef           `json:"pruned_source_findings,omitempty"`
	StateBreakdown                   map[string]EvidenceRefClassMetrics `json:"state_breakdown"`
}

// RetentionSchemaReconciliation documents alignment between existing Slice 2/4A schemas and PHASE4_STORAGE_AND_MEMORY_POLICY.md.
type RetentionSchemaReconciliation struct {
	CurrentWatermarksTable     string   `json:"current_watermarks_table"`
	CurrentSequenceStatesTable string   `json:"current_sequence_states_table"`
	PolicyRecommendation       string   `json:"policy_recommendation"`
	OptionDStatus              string   `json:"option_d_status"`
	Section142Status           string   `json:"section_14_2_status"`
	Section153Status           string   `json:"section_15_3_status"`
	CompactionSchemaPresent    bool     `json:"compaction_schema_present"`
	RequiresAdditiveOrRebuild  bool     `json:"requires_additive_or_rebuild"`
	ReconciliationNotes        []string `json:"reconciliation_notes"`
}

// RetentionReadinessReport provides read-only Slice 4C Stage 1 readiness across scan statuses, sequence ledger, and evidence refs.
type RetentionReadinessReport struct {
	TenantScope           string                         `json:"tenant_scope,omitempty"`
	DeviceID              string                         `json:"device_id"`
	StreamGenerationID    string                         `json:"stream_generation_id"`
	PolicyConfigured      bool                           `json:"policy_configured"`
	Policy                ProtectedStatusRetentionConfig `json:"policy"`
	LiveCompactionActive  bool                           `json:"live_compaction_active"`
	PendingGatedDecisions []string                       `json:"pending_gated_decisions"`
	SchemaReconciliation  RetentionSchemaReconciliation  `json:"schema_reconciliation"`
	ScanStatuses          ScanStatusReadinessReport      `json:"scan_statuses"`
	SequenceLedger        SequenceLedgerReadinessReport  `json:"sequence_ledger"`
	FindingEvidence       FindingEvidenceReadinessReport `json:"finding_evidence"`
}

// DryRunRollupBucketProjection summarizes a simulated compaction rollup group without persisting tables.
type DryRunRollupBucketProjection struct {
	TenantID           string `json:"tenant_id"`
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	RollupKind         string `json:"rollup_kind"`
	ScanStatus         string `json:"scan_status"`
	ErrorSignature     string `json:"error_signature,omitempty"`
	RowCount           int64  `json:"row_count"`
	MinSeqNo           int64  `json:"min_seq_no"`
	MaxSeqNo           int64  `json:"max_seq_no"`
}

// StreamDryRunProjection reports per-stream watermark preservation and dry-run eligibility.
type StreamDryRunProjection struct {
	TenantID                        string `json:"tenant_id,omitempty"`
	DeviceID                        string `json:"device_id"`
	StreamGenerationID              string `json:"stream_generation_id"`
	CurrentContiguousPrefixSeq      int64  `json:"current_contiguous_prefix_seq"`
	ProjectedContiguousPrefixSeq    int64  `json:"projected_contiguous_prefix_seq"`
	Blocked                         bool   `json:"blocked"`
	BlockedAtSeq                    int64  `json:"blocked_at_seq,omitempty"`
	BlockReason                     string `json:"block_reason,omitempty"`
	RowsAboveWatermark              int64  `json:"rows_above_watermark"`
	GapCount                        int64  `json:"gap_count"`
	GapSequences                    int64  `json:"gap_sequences"`
	EligibleCleanCompactionRows     int64  `json:"eligible_clean_compaction_rows"`
	EligibleProtectedCompactionRows int64  `json:"eligible_protected_compaction_rows"`
	RetainedUnackedRows             int64  `json:"retained_unacked_rows"`
	RetainedWindowRows              int64  `json:"retained_window_rows"`
	RetainedTombstoneCapBlockedRows int64  `json:"retained_tombstone_cap_blocked_rows"`
	WouldExceedPendingPrefixWindow  bool   `json:"would_exceed_pending_prefix_window"`
}

// DryRunEvidenceProjection confirms ACTIVE evidence refs remain preserved across dry-run compaction previews.
type DryRunEvidenceProjection struct {
	ActiveRefsPreserved         int64 `json:"active_refs_preserved"`
	ActiveEstimatedBytes        int64 `json:"active_estimated_bytes"`
	TerminalRefs                int64 `json:"terminal_refs"`
	CompactableTerminalPoolRefs int64 `json:"compactable_terminal_pool_refs"`
	EvidenceRefsSaturated       bool  `json:"evidence_refs_saturated"`
	FindingsWithPrunedSource    int64 `json:"findings_with_pruned_source"`
}

// DryRunInvariantChecks verifies all mandatory Slice 4 safety invariants held during projection.
type DryRunInvariantChecks struct {
	ZeroConfigDisablesCompaction bool `json:"zero_config_disables_compaction"`
	NoUnackedMarkedCompactable   bool `json:"no_unacked_marked_compactable"`
	NoMissingIdentityCompacted   bool `json:"no_missing_identity_compacted"`
	NoWatermarkCrossedGapsOrPend bool `json:"no_watermark_crossed_gaps_or_pending"`
	ActiveEvidenceRefsPreserved  bool `json:"active_evidence_refs_preserved"`
	ReadOnlyNoMutation           bool `json:"read_only_no_mutation"`
}

// RetentionDryRunPreview reports deterministic non-mutating projections for a candidate retention configuration.
type RetentionDryRunPreview struct {
	TenantScope                      string                         `json:"tenant_scope,omitempty"`
	DryRunOnly                       bool                           `json:"dry_run_only"`
	DatabaseMutated                  bool                           `json:"database_mutated"`
	PolicyConfigured                 bool                           `json:"policy_configured"`
	Policy                           ProtectedStatusRetentionConfig `json:"policy"`
	CompactionEnabled                bool                           `json:"compaction_enabled"`
	DisabledReason                   string                         `json:"disabled_reason,omitempty"`
	TotalScanStatuses                int64                          `json:"total_scan_statuses"`
	TotalEstimatedBytes              int64                          `json:"total_estimated_bytes"`
	EligibleRows                     int64                          `json:"eligible_rows"`
	EligibleEstimatedBytes           int64                          `json:"eligible_estimated_bytes"`
	EligibleCleanRows                int64                          `json:"eligible_clean_rows"`
	EligibleCleanBytes               int64                          `json:"eligible_clean_estimated_bytes"`
	EligibleProtectedRows            int64                          `json:"eligible_protected_rows"`
	EligibleProtectedBytes           int64                          `json:"eligible_protected_estimated_bytes"`
	WouldCompactCleanRows            int64                          `json:"would_compact_clean_rows"`
	WouldCompactFindingStatusRows    int64                          `json:"would_compact_finding_status_rows"`
	WouldCompactPartialRows          int64                          `json:"would_compact_partial_rows"`
	WouldCompactFailedRows           int64                          `json:"would_compact_failed_rows"`
	RetainedRows                     int64                          `json:"retained_rows"`
	RetainedEstimatedBytes           int64                          `json:"retained_estimated_bytes"`
	RetainedUnackedRows              int64                          `json:"retained_unacked_rows"`
	RetainedUnackedBytes             int64                          `json:"retained_unacked_estimated_bytes"`
	RetainedProtectedRows            int64                          `json:"retained_protected_rows"`
	RetainedProtectedBytes           int64                          `json:"retained_protected_estimated_bytes"`
	RetainedProtectedUnackedRows     int64                          `json:"retained_protected_unacked_rows"`
	RetainedProtectedUnackedBytes    int64                          `json:"retained_protected_unacked_estimated_bytes"`
	RetainedMissingIdentityRows      int64                          `json:"retained_missing_stream_identity_rows"`
	RetainedMissingIdentityBytes     int64                          `json:"retained_missing_stream_identity_estimated_bytes"`
	RetainedWindowRows               int64                          `json:"retained_window_rows"`
	RetainedWindowBytes              int64                          `json:"retained_window_estimated_bytes"`
	RetainedTombstoneCapBlockedRows  int64                          `json:"retained_tombstone_cap_blocked_rows"`
	RetainedTombstoneCapBlockedBytes int64                          `json:"retained_tombstone_cap_blocked_estimated_bytes"`
	ProtectedStatusSaturated         bool                           `json:"protected_status_saturated"`
	ProtectedStatusOverageBytes      int64                          `json:"protected_status_overage_bytes"`
	OutOfPrefixTombstonesRequired    int64                          `json:"out_of_prefix_tombstones_required"`
	TombstonesSaturated              bool                           `json:"tombstones_saturated"`
	SimulatedErrorSignatures         int64                          `json:"simulated_error_signatures"`
	ErrorSignatureRollupsSaturated   bool                           `json:"error_signature_rollups_saturated"`
	ProjectedRollups                 []DryRunRollupBucketProjection `json:"projected_rollups,omitempty"`
	StreamProjections                []StreamDryRunProjection       `json:"stream_projections,omitempty"`
	SequenceProjection               SequenceLedgerReadinessReport  `json:"sequence_projection"`
	EvidenceProjection               DryRunEvidenceProjection       `json:"evidence_projection"`
	Invariants                       DryRunInvariantChecks          `json:"invariants"`
}

type scanStatusInspectionRow struct {
	StatusID       string
	SourceEventID  string
	TenantID       string
	DeviceID       string
	StreamGenID    string
	SourceSeqNo    int64
	ScanStatus     string
	PartialReasons string
	Errors         string
	Acked          bool
	ValidStreamID  bool
	PayloadBytes   int64
	EstimatedBytes int64
	CreatedAt      string
}

func (s *SQLiteStorage) loadScanStatusRowsLocked(ctx context.Context, tenantFilter string) ([]scanStatusInspectionRow, error) {
	query := `
		SELECT status_id, source_event_id, tenant_id,
		       COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0),
		       scan_status, COALESCE(partial_reasons, '[]'), COALESCE(errors, '[]'),
		       COALESCE(status_acked, 0), COALESCE(status_acked_at, ''),
		       COALESCE(next_transport_attempt_at, ''), COALESCE(last_transport_error, ''),
		       COALESCE(transport_conflict_reason, ''), COALESCE(transport_state, 'PENDING'),
		       COALESCE(created_at, '')
		FROM detection_scan_status
	`
	var args []interface{}
	if tenantFilter != "" {
		query += ` WHERE tenant_id = ?`
		args = append(args, tenantFilter)
	}
	query += ` ORDER BY tenant_id ASC, device_id ASC, stream_generation_id ASC, source_seq_no ASC, created_at ASC, status_id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("inspect detection_scan_status rows: %w", err)
	}
	defer rows.Close()

	var out []scanStatusInspectionRow
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var r scanStatusInspectionRow
		var ackedInt int
		var ackedAt, nextAttemptAt, lastErr, conflictReason, transportState string
		if err := rows.Scan(
			&r.StatusID, &r.SourceEventID, &r.TenantID,
			&r.DeviceID, &r.StreamGenID, &r.SourceSeqNo,
			&r.ScanStatus, &r.PartialReasons, &r.Errors,
			&ackedInt, &ackedAt,
			&nextAttemptAt, &lastErr, &conflictReason, &transportState,
			&r.CreatedAt,
		); err != nil {
			return nil, err
		}
		r.Acked = (ackedInt == 1)
		r.ValidStreamID = hasValidStreamIdentity(r.DeviceID, r.StreamGenID, r.SourceSeqNo)
		r.PayloadBytes = int64(len(r.StatusID) + len(r.SourceEventID) + len(r.TenantID) +
			len(r.DeviceID) + len(r.StreamGenID) + len(r.ScanStatus) +
			len(r.PartialReasons) + len(r.Errors) +
			len(ackedAt) + len(nextAttemptAt) + len(lastErr) + len(conflictReason) +
			len(transportState) + len(r.CreatedAt))
		r.EstimatedBytes = r.PayloadBytes + scanStatusEstimatedOverheadBytes
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *SQLiteStorage) inspectScanStatusReadinessLocked(ctx context.Context, tenantFilter string, cfg ProtectedStatusRetentionConfig) (ScanStatusReadinessReport, error) {
	normCfg := cfg.normalized()
	rows, err := s.loadScanStatusRowsLocked(ctx, tenantFilter)
	if err != nil {
		return ScanStatusReadinessReport{}, err
	}

	fp, err := s.measureFootprintLocked(ctx)
	if err != nil {
		return ScanStatusReadinessReport{}, fmt.Errorf("measure SQLite footprint: %w", err)
	}

	var rawPressure sql.NullString
	var critEmergencyWrites int64
	if err := s.db.QueryRowContext(ctx, `
		SELECT storage_pressure_state, COALESCE(critical_emergency_writes_total, 0)
		FROM agent_state WHERE id = 1
	`).Scan(&rawPressure, &critEmergencyWrites); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ScanStatusReadinessReport{}, fmt.Errorf("read storage pressure state: %w", err)
	}
	pressureState := strings.TrimSpace(rawPressure.String)
	if pressureState == "" {
		pressureState = "NORMAL"
	}

	report := ScanStatusReadinessReport{
		Pressure: ProtectedCapacityPressure{
			QuotaBytes:                   s.quotaBytes,
			PhysicalDBBytes:              fp.dbBytes,
			PhysicalWALBytes:             fp.walBytes,
			PhysicalSHMBytes:             fp.shmBytes,
			PhysicalTotalBytes:           fp.physicalTotal,
			LogicalUsedBytes:             fp.logicalUsed,
			FreelistBytes:                fp.freelistBytes,
			StoragePressureState:         pressureState,
			CriticalEmergencyWritesTotal: critEmergencyWrites,
			MaxProtectedStatusBytes:      normCfg.MaxProtectedStatusBytes,
			ProtectedCapConfigured:       normCfg.MaxProtectedStatusBytes > 0,
		},
	}

	tenantMap := make(map[string]*TenantScanStatusReadiness)
	for i, r := range rows {
		if i&0x3f == 0 {
			if err := ctx.Err(); err != nil {
				return report, err
			}
		}
		report.TotalRows++
		report.TotalPayloadBytes += r.PayloadBytes
		report.TotalEstimatedBytes += r.EstimatedBytes
		if r.Acked {
			report.AckedRows++
			report.AckedEstimatedBytes += r.EstimatedBytes
		} else {
			report.UnackedRows++
			report.UnackedEstimatedBytes += r.EstimatedBytes
		}
		if !r.ValidStreamID {
			report.UnattributedStreamRows++
			report.UnattributedStreamBytes += r.EstimatedBytes
		}

		tEntry, ok := tenantMap[r.TenantID]
		if !ok {
			tEntry = &TenantScanStatusReadiness{TenantID: r.TenantID}
			tenantMap[r.TenantID] = tEntry
		}
		tEntry.TotalRows++
		tEntry.TotalEstimatedBytes += r.EstimatedBytes
		if r.Acked {
			tEntry.AckedRows++
			tEntry.AckedEstimatedBytes += r.EstimatedBytes
		} else {
			tEntry.UnackedRows++
			tEntry.UnackedEstimatedBytes += r.EstimatedBytes
		}
		if !r.ValidStreamID {
			tEntry.UnattributedRows++
		}

		switch r.ScanStatus {
		case "COMPLETE_NO_FINDINGS":
			report.ByClass.CompleteNoFindings.add(r.Acked, r.EstimatedBytes)
		case "COMPLETE_WITH_FINDINGS":
			report.ByClass.CompleteWithFindings.add(r.Acked, r.EstimatedBytes)
			report.ByClass.ProtectedTotal.add(r.Acked, r.EstimatedBytes)
		case "PARTIAL_SCAN_BUDGET_EXCEEDED", "PARTIAL_SCAN_RULE_TIMEOUT":
			report.ByClass.Partial.add(r.Acked, r.EstimatedBytes)
			report.ByClass.ProtectedTotal.add(r.Acked, r.EstimatedBytes)
		case "FAILED":
			report.ByClass.Failed.add(r.Acked, r.EstimatedBytes)
			report.ByClass.ProtectedTotal.add(r.Acked, r.EstimatedBytes)
		default:
			report.ByClass.Other.add(r.Acked, r.EstimatedBytes)
		}

		if isProtectedScanStatus(r.ScanStatus) {
			tEntry.ProtectedRows++
			tEntry.ProtectedBytes += r.EstimatedBytes
		}
	}

	tenants := make([]string, 0, len(tenantMap))
	for tID := range tenantMap {
		tenants = append(tenants, tID)
	}
	sort.Strings(tenants)
	for _, tID := range tenants {
		report.TenantBreakdown = append(report.TenantBreakdown, *tenantMap[tID])
	}

	p := &report.Pressure
	p.ProtectedRows = report.ByClass.ProtectedTotal.Rows
	p.ProtectedEstimatedBytes = report.ByClass.ProtectedTotal.EstimatedBytes
	p.ProtectedAckedRows = report.ByClass.ProtectedTotal.AckedRows
	p.ProtectedAckedEstimatedBytes = report.ByClass.ProtectedTotal.AckedEstimatedBytes
	p.ProtectedUnackedRows = report.ByClass.ProtectedTotal.UnackedRows
	p.ProtectedUnackedEstimatedBytes = report.ByClass.ProtectedTotal.UnackedEstimatedBytes

	if p.QuotaBytes > 0 {
		p.ProtectedBytesOverQuota = p.ProtectedEstimatedBytes > p.QuotaBytes
		p.ProtectedQuotaSharePercent = (float64(p.ProtectedEstimatedBytes) * 100.0) / float64(p.QuotaBytes)
	}
	if p.MaxProtectedStatusBytes > 0 {
		p.ProtectedCapExceeded = p.ProtectedEstimatedBytes > p.MaxProtectedStatusBytes
	}
	p.Saturated = (p.StoragePressureState == "EMERGENCY") ||
		p.CriticalEmergencyWritesTotal > 0 ||
		p.ProtectedCapExceeded ||
		p.ProtectedBytesOverQuota

	if normCfg.IsCompactionEnabled() {
		seqReport, sErr := s.inspectSequenceLedgerReadinessLocked(ctx, tenantFilter, SequenceLedgerBounds{
			MaxPendingPrefixWindow:        normCfg.MaxPendingPrefixWindow,
			MaxExceptionalSequenceRecords: normCfg.MaxExceptionalSequenceRecords,
		})
		if sErr != nil {
			return report, sErr
		}
		sim := simulateCompactionRows(rows, seqReport.Streams, normCfg)
		report.EligibleUnderPolicyRows = sim.eligibleRows
		report.EligibleUnderPolicyBytes = sim.eligibleBytes
	}

	return report, nil
}

func detectImplicitGaps(prefixSeq int64, streamStates []SequenceStateRecord, explicitGaps []SequenceGapRecord) (int64, int64) {
	if len(streamStates) == 0 {
		return 0, 0
	}
	gapIntervals := make([]seqGapInterval, 0, len(explicitGaps))
	for _, g := range explicitGaps {
		gapIntervals = append(gapIntervals, seqGapInterval{start: g.SeqStart, end: g.SeqEnd})
	}
	sort.Slice(gapIntervals, func(i, j int) bool { return gapIntervals[i].start < gapIntervals[j].start })

	sorted := append([]SequenceStateRecord(nil), streamStates...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SeqNo < sorted[j].SeqNo })

	var implicitCount, implicitSeqs int64
	expected := prefixSeq + 1
	for _, st := range sorted {
		if st.SeqNo <= prefixSeq {
			continue
		}
		if st.SeqNo > expected {
			curStart := expected
			holeEnd := st.SeqNo - 1
			for _, g := range gapIntervals {
				if g.end < curStart {
					continue
				}
				if g.start > holeEnd {
					break
				}
				if g.start > curStart {
					implicitCount++
					implicitSeqs += g.start - curStart
				}
				if g.end+1 > curStart {
					curStart = g.end + 1
				}
			}
			if curStart <= holeEnd {
				implicitCount++
				implicitSeqs += (holeEnd - curStart + 1)
			}
		}
		if st.SeqNo+1 > expected {
			expected = st.SeqNo + 1
		}
	}
	return implicitCount, implicitSeqs
}

func (s *SQLiteStorage) inspectSequenceLedgerReadinessLocked(ctx context.Context, tenantFilter string, bounds SequenceLedgerBounds) (SequenceLedgerReadinessReport, error) {
	sum, err := s.inspectSequenceLedgerLocked(ctx)
	if err != nil {
		return SequenceLedgerReadinessReport{}, err
	}

	report := SequenceLedgerReadinessReport{
		SequenceLedgerMigrated:  sum.SequenceLedgerMigrated,
		TenantScopedStates:      tenantFilter != "",
		StreamWatermarksShared:  tenantFilter != "",
		Bounds:                  bounds,
		BoundsConfigured:        bounds.MaxPendingPrefixWindow > 0 && bounds.MaxExceptionalSequenceRecords > 0,
		PartialBoundsConfigured: (bounds.MaxPendingPrefixWindow > 0) != (bounds.MaxExceptionalSequenceRecords > 0),
	}

	type streamKey struct{ dev, gen string }
	statesByStream := make(map[streamKey][]SequenceStateRecord)
	allowedStreams := make(map[streamKey]bool)

	for _, st := range sum.States {
		if tenantFilter != "" && st.TenantID != tenantFilter {
			continue
		}
		k := streamKey{st.DeviceID, st.StreamGenerationID}
		statesByStream[k] = append(statesByStream[k], st)
		allowedStreams[k] = true
	}

	if tenantFilter != "" {
		// Also include streams referenced by tenant's persisted scan statuses (whose sequence row may already be watermark-retired).
		rows, qErr := s.db.QueryContext(ctx, `
			SELECT DISTINCT device_id, stream_generation_id
			FROM detection_scan_status
			WHERE tenant_id = ? AND device_id != '' AND stream_generation_id != ''
		`, tenantFilter)
		if qErr != nil {
			return report, fmt.Errorf("discover tenant scan-status streams: %w", qErr)
		}
		for rows.Next() {
			if err := ctx.Err(); err != nil {
				rows.Close()
				return report, err
			}
			var dev, gen string
			if sErr := rows.Scan(&dev, &gen); sErr != nil {
				rows.Close()
				return report, sErr
			}
			allowedStreams[streamKey{dev, gen}] = true
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return report, rErr
		}
		rows.Close()
	}

	gapsByStream := make(map[streamKey][]SequenceGapRecord)
	for _, g := range sum.Gaps {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		k := streamKey{g.DeviceID, g.StreamGenerationID}
		if tenantFilter != "" && !allowedStreams[k] {
			continue
		}
		gapsByStream[k] = append(gapsByStream[k], g)
		span := g.SeqEnd - g.SeqStart + 1
		if span < 0 {
			span = 0
		}
		report.GapSpans = append(report.GapSpans, SequenceGapSpan{
			DeviceID:           g.DeviceID,
			StreamGenerationID: g.StreamGenerationID,
			SeqStart:           g.SeqStart,
			SeqEnd:             g.SeqEnd,
			Span:               span,
			GapReason:          g.GapReason,
		})
	}

	for _, w := range sum.Watermarks {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		k := streamKey{w.DeviceID, w.StreamGenerationID}
		if tenantFilter != "" && !allowedStreams[k] {
			continue
		}
		sList := statesByStream[k]
		gList := gapsByStream[k]

		sr := SequenceStreamReadiness{
			DeviceID:                    w.DeviceID,
			StreamGenerationID:          w.StreamGenerationID,
			ContiguousPrefixSeq:         w.ContiguousPrefixSeq,
			RetiredScannedTotal:         w.ScannedTotal,
			RetiredPrunedUnscannedTotal: w.PrunedUnscannedTotal,
			RetiredNonScannableTotal:    w.NonScannableTotal,
			Blocked:                     w.Blocked,
			BlockedAtSeq:                w.BlockedAtSeq,
			BlockReason:                 w.BlockReason,
		}

		for _, st := range sList {
			report.ActiveLedgerTotalRows++
			above := st.SeqNo > w.ContiguousPrefixSeq
			if above {
				sr.RowsAboveWatermark++
				report.RowsAboveWatermark++
			}
			switch st.Disposition {
			case SequenceDispositionPendingScan:
				sr.PendingScanRows++
				report.PendingScanRows++
			case SequenceDispositionScanned:
				sr.ScannedRows++
				report.ScannedRows++
				sr.TerminalRows++
				report.TerminalRows++
			case SequenceDispositionPrunedUnscanned:
				sr.PrunedUnscannedRows++
				report.PrunedUnscannedRows++
				sr.TerminalRows++
				report.TerminalRows++
			case SequenceDispositionNonScannable:
				sr.NonScannableRows++
				report.NonScannableRows++
				sr.TerminalRows++
				report.TerminalRows++
			case SequenceDispositionLegacyUnresolved:
				sr.LegacyUnresolvedRows++
				report.LegacyUnresolvedRows++
			}
		}

		for _, g := range gList {
			sr.UnresolvedGapCount++
			report.UnresolvedGapCount++
			span := g.SeqEnd - g.SeqStart + 1
			if span > 0 {
				sr.UnresolvedGapSequences += span
				report.UnresolvedGapSequences += span
			}
		}

		// When filtered by tenant, do not fabricate implicit gaps from another tenant's sequences
		// sharing the same (device_id, stream_generation_id).
		if tenantFilter == "" {
			impCnt, impSeqs := detectImplicitGaps(w.ContiguousPrefixSeq, sList, gList)
			sr.ImplicitGapCount = impCnt
			sr.ImplicitGapSequences = impSeqs
			report.ImplicitGapCount += impCnt
			report.ImplicitGapSequences += impSeqs
		}

		if sr.RowsAboveWatermark > report.MaxStreamRowsAboveWatermark {
			report.MaxStreamRowsAboveWatermark = sr.RowsAboveWatermark
		}
		if bounds.MaxPendingPrefixWindow > 0 && sr.RowsAboveWatermark > int64(bounds.MaxPendingPrefixWindow) {
			sr.PendingPrefixBoundsExceeded = true
			report.PendingPrefixBoundsExceeded = true
		}

		// Preserve blockage visibility when stream is blocked globally or within tenant-visible rows.
		if tenantFilter != "" {
			hasTenantOutOfPrefixTerminal := (sr.TerminalRows > 0 && sr.RowsAboveWatermark > 0)
			if !hasTenantOutOfPrefixTerminal && sr.LegacyUnresolvedRows == 0 && sr.UnresolvedGapCount == 0 {
				sr.Blocked = false
				sr.BlockedAtSeq = 0
				sr.BlockReason = ""
			}
		}
		if sr.Blocked {
			report.Blocked = true
			report.BlockedStreamsCount++
			if report.BlockReason == "" {
				report.BlockReason = sr.BlockReason
			}
		}

		report.RetiredScannedTotal += sr.RetiredScannedTotal
		report.RetiredPrunedUnscannedTotal += sr.RetiredPrunedUnscannedTotal
		report.RetiredNonScannableTotal += sr.RetiredNonScannableTotal
		report.Streams = append(report.Streams, sr)
	}

	report.ExceptionalRecordsCount = report.LegacyUnresolvedRows + report.UnresolvedGapCount + report.ImplicitGapCount
	if bounds.MaxExceptionalSequenceRecords > 0 && report.ExceptionalRecordsCount > int64(bounds.MaxExceptionalSequenceRecords) {
		report.ExceptionalBoundsExceeded = true
	}
	report.BoundsWouldBeExceeded = report.PendingPrefixBoundsExceeded || report.ExceptionalBoundsExceeded

	return report, nil
}

func isCompactableTerminalEvidenceState(state string) bool {
	switch state {
	case EvidenceStateAckedAfterLoss,
		EvidenceStateFindingInDLQ,
		EvidenceStateSourceInDLQ,
		EvidenceStateFindingPruned,
		EvidenceStatePrunedUnexported:
		return true
	default:
		return false
	}
}

func (s *SQLiteStorage) inspectFindingEvidenceReadinessLocked(ctx context.Context, tenantFilter string) (FindingEvidenceReadinessReport, error) {
	report := FindingEvidenceReadinessReport{
		TerminalRefCap:    maxEvidenceLossRefRows,
		ActiveRefsBounded: false,
		StateBreakdown:    make(map[string]EvidenceRefClassMetrics),
	}

	var evSatInt int
	if err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(evidence_loss_total, 0),
		       COALESCE(compacted_evidence_refs_total, 0),
		       COALESCE(evidence_refs_saturated, 0)
		FROM agent_state WHERE id = 1
	`).Scan(&report.EvidenceLossTotal, &report.CompactedEvidenceRefsTotal, &evSatInt); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return report, fmt.Errorf("read finding evidence agent_state flags: %w", err)
	}
	report.EvidenceRefsSaturated = (evSatInt != 0)

	query := `
		SELECT finding_event_id, source_event_id, tenant_id, finding_severity,
		       evidence_state, COALESCE(loss_reason, ''), COALESCE(updated_at, '')
		FROM finding_evidence_refs
	`
	var args []interface{}
	if tenantFilter != "" {
		query += ` WHERE tenant_id = ?`
		args = append(args, tenantFilter)
	}
	query += ` ORDER BY tenant_id ASC, finding_event_id ASC, source_event_id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return report, fmt.Errorf("inspect finding_evidence_refs: %w", err)
	}
	defer rows.Close()

	distinctPrunedFindings := make(map[string]bool)
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		var findID, srcID, tenID, sev, state, reason, updatedAt string
		if err := rows.Scan(&findID, &srcID, &tenID, &sev, &state, &reason, &updatedAt); err != nil {
			return report, err
		}
		estBytes := int64(len(findID)+len(srcID)+len(tenID)+len(sev)+len(state)+len(reason)+len(updatedAt)) + evidenceRefEstimatedOverheadBytes

		report.TotalRefs++
		report.TotalEstimatedBytes += estBytes

		cur := report.StateBreakdown[state]
		cur.Rows++
		cur.EstimatedBytes += estBytes
		report.StateBreakdown[state] = cur

		if state == EvidenceStateActive {
			report.ActiveRefs++
			report.ActiveEstimatedBytes += estBytes
		} else {
			report.TerminalRefs++
			report.TerminalEstimatedBytes += estBytes
		}
		if isCompactableTerminalEvidenceState(state) {
			report.CompactableTerminalPoolRefs++
			report.CompactableTerminalPoolBytes += estBytes
		}

		sourcePruned := (state == EvidenceStatePrunedUnexported) ||
			(state == EvidenceStateAckedAfterLoss && reason == "QUOTA_PRUNED_FINDING_EVIDENCE")
		if sourcePruned {
			report.FindingsWithPrunedSourceCount++
			distinctPrunedFindings[tenID+"|"+findID] = true
			report.PrunedSourceFindings = append(report.PrunedSourceFindings, PrunedSourceFindingRef{
				FindingEventID:  findID,
				SourceEventID:   srcID,
				TenantID:        tenID,
				FindingSeverity: sev,
				EvidenceState:   state,
				LossReason:      reason,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return report, err
	}

	report.DistinctFindingsWithPrunedSource = int64(len(distinctPrunedFindings))
	report.TerminalPoolAtOrAboveCap = report.CompactableTerminalPoolRefs >= int64(maxEvidenceLossRefRows)
	return report, nil
}

func (s *SQLiteStorage) buildSchemaReconciliationLocked(ctx context.Context) (RetentionSchemaReconciliation, error) {
	var compactionTables int
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'table' AND name IN (
			'detection_status_rollups',
			'detection_status_finding_rollups',
			'detection_status_error_rollups',
			'detection_status_compacted_refs'
		)
	`).Scan(&compactionTables); err != nil {
		return RetentionSchemaReconciliation{}, fmt.Errorf("inspect compaction table readiness: %w", err)
	}

	return RetentionSchemaReconciliation{
		CurrentWatermarksTable:     "detection_status_watermarks (device_id, stream_generation_id, contiguous_prefix_seq, scanned_total, pruned_unscanned_total, non_scannable_total)",
		CurrentSequenceStatesTable: "detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition IN (PENDING_SCAN, SCANNED, PRUNED_UNSCANNED, NON_SCANNABLE, LEGACY_UNRESOLVED), scan_status)",
		PolicyRecommendation:       "PHASE4_STORAGE_AND_MEMORY_POLICY.md sec 5.1 recommends Option C (unapproved).",
		OptionDStatus:              "PHASE4_STORAGE_AND_MEMORY_POLICY.md sec 13.3 explicitly labels Option D a superseded draft.",
		Section142Status:           "PHASE4_STORAGE_AND_MEMORY_POLICY.md sec 14.2 supplies corrected sequence/watermark mechanics, not owner approval.",
		Section153Status:           "PHASE4_STORAGE_AND_MEMORY_POLICY.md sec 15.3 confirms remaining retention/cap policies are unapproved and disabled.",
		CompactionSchemaPresent:    compactionTables > 0,
		RequiresAdditiveOrRebuild:  true,
		ReconciliationNotes: []string{
			"Existing Slice 2 detection_status_watermarks.contiguous_prefix_seq and scanned_total retire scanned sequence-state rows ahead of compaction and must be preserved alongside any future contiguous_compacted_prefix_seq counters.",
			"Existing Slice 2 detection_sequence_states CHECK constraint omits COMPACTED and includes LEGACY_UNRESOLVED plus scan_status/timestamps; future compaction upgrades require a transactional _v2 rebuild preserving all existing dispositions and gaps.",
		},
	}, nil
}

func (s *SQLiteStorage) tryLockContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.mu.TryLock() {
		return nil
	}
	ticker := time.NewTicker(retentionReadinessLockPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			// Check ctx.Err before TryLock so an expired context does not steal the mutex after select ties.
			if err := ctx.Err(); err != nil {
				return err
			}
			if s.mu.TryLock() {
				return nil
			}
		}
	}
}

// InspectRetentionReadiness returns a read-only Slice 4C readiness report across scan statuses,
// sequence ledger state, capacity pressure, and finding evidence references without mutating SQLite.
func (s *SQLiteStorage) InspectRetentionReadiness(ctx context.Context) (*RetentionReadinessReport, error) {
	return s.InspectRetentionReadinessForTenant(ctx, "")
}

// InspectRetentionReadinessForTenant returns a read-only Slice 4C readiness report scoped to tenantID
// (or all tenants when tenantID is empty), preserving tenant isolation and never mutating SQLite.
func (s *SQLiteStorage) InspectRetentionReadinessForTenant(ctx context.Context, tenantID string) (*RetentionReadinessReport, error) {
	if s == nil {
		return nil, errors.New("DEGRADED_STORAGE: storage instance is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.tryLockContext(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	if err := s.db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("DEGRADED_STORAGE: DB unavailable or closed: %w", err)
	}

	return s.inspectRetentionReadinessLocked(ctx, strings.TrimSpace(tenantID), s.statusRetention, s.sequenceBounds)
}

func (s *SQLiteStorage) inspectRetentionReadinessLocked(
	ctx context.Context,
	tenantFilter string,
	statusCfg ProtectedStatusRetentionConfig,
	seqBounds SequenceLedgerBounds,
) (*RetentionReadinessReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	schemaRec, err := s.buildSchemaReconciliationLocked(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scanReport, err := s.inspectScanStatusReadinessLocked(ctx, tenantFilter, statusCfg)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seqReport, err := s.inspectSequenceLedgerReadinessLocked(ctx, tenantFilter, seqBounds)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	evReport, err := s.inspectFindingEvidenceReadinessLocked(ctx, tenantFilter)
	if err != nil {
		return nil, err
	}

	return &RetentionReadinessReport{
		TenantScope:           tenantFilter,
		DeviceID:              s.deviceID,
		StreamGenerationID:    s.currentStreamGenerationID(),
		PolicyConfigured:      statusCfg.IsCompactionEnabled(),
		Policy:                statusCfg,
		LiveCompactionActive:  s.statusRetention.IsCompactionEnabled(),
		PendingGatedDecisions: pendingGatedRetentionDecisions(),
		SchemaReconciliation:  schemaRec,
		ScanStatuses:          scanReport,
		SequenceLedger:        seqReport,
		FindingEvidence:       evReport,
	}, nil
}

type compactionSimulationOutcome struct {
	eligibleRows                   int64
	eligibleBytes                  int64
	eligibleCleanRows              int64
	eligibleCleanBytes             int64
	eligibleProtectedRows          int64
	eligibleProtectedBytes         int64
	wouldCompactCleanRows          int64
	wouldCompactFindingStatusRows  int64
	wouldCompactPartialRows        int64
	wouldCompactFailedRows         int64
	retainedUnackedRows            int64
	retainedUnackedBytes           int64
	retainedProtectedRows          int64
	retainedProtectedBytes         int64
	retainedProtectedUnackedRows   int64
	retainedProtectedUnackedBytes  int64
	retainedMissingIDRows          int64
	retainedMissingIDBytes         int64
	retainedWindowRows             int64
	retainedWindowBytes            int64
	retainedTombstoneBlockedRows   int64
	retainedTombstoneBlockedBytes  int64
	outOfPrefixTombstonesRequired  int64
	tombstonesSaturated            bool
	simulatedErrorSignatures       int64
	errorSignatureRollupsSaturated bool
	projectedRollups               []DryRunRollupBucketProjection
	streamProjections              []StreamDryRunProjection
	unackedMarkedCompactable       int64
	missingIdentityMarkedCompact   int64
}

func normalizeCompactionErrorSignature(scanStatus, errorsJSON string) string {
	var errs []string
	if errorsJSON != "" {
		_ = json.Unmarshal([]byte(errorsJSON), &errs)
	}
	first := ""
	if len(errs) > 0 {
		first = strings.TrimSpace(errs[0])
	}
	if first == "" {
		return scanStatus + "|no_error_text"
	}
	// Strip trailing dynamic identifiers/paths after ':' if long while keeping prefix deterministic.
	if idx := strings.Index(first, ":"); idx > 0 && idx < 48 {
		first = strings.TrimSpace(first[:idx])
	}
	if len(first) > 96 {
		first = first[:96]
	}
	sum := sha256.Sum256([]byte(scanStatus + "|" + first))
	return hex.EncodeToString(sum[:8])
}

func simulateCompactionRows(
	rows []scanStatusInspectionRow,
	streams []SequenceStreamReadiness,
	cfg ProtectedStatusRetentionConfig,
) compactionSimulationOutcome {
	norm := cfg.normalized()
	prefixByStream := make(map[string]int64, len(streams))
	streamMeta := make(map[string]SequenceStreamReadiness, len(streams))
	for _, st := range streams {
		key := st.DeviceID + "|" + st.StreamGenerationID
		prefixByStream[key] = st.ContiguousPrefixSeq
		streamMeta[key] = st
	}

	var out compactionSimulationOutcome
	type tenantStreamKey struct {
		tenantID string
		devID    string
		genID    string
	}
	grouped := make(map[tenantStreamKey][]scanStatusInspectionRow)
	var groupKeys []tenantStreamKey

	streamProjMap := make(map[tenantStreamKey]*StreamDryRunProjection)
	getStreamProj := func(k tenantStreamKey) *StreamDryRunProjection {
		if p, ok := streamProjMap[k]; ok {
			return p
		}
		meta := streamMeta[k.devID+"|"+k.genID]
		p := &StreamDryRunProjection{
			TenantID:                       k.tenantID,
			DeviceID:                       k.devID,
			StreamGenerationID:             k.genID,
			CurrentContiguousPrefixSeq:     meta.ContiguousPrefixSeq,
			ProjectedContiguousPrefixSeq:   meta.ContiguousPrefixSeq,
			Blocked:                        meta.Blocked,
			BlockedAtSeq:                   meta.BlockedAtSeq,
			BlockReason:                    meta.BlockReason,
			RowsAboveWatermark:             meta.RowsAboveWatermark,
			GapCount:                       meta.UnresolvedGapCount,
			GapSequences:                   meta.UnresolvedGapSequences,
			WouldExceedPendingPrefixWindow: meta.PendingPrefixBoundsExceeded,
		}
		streamProjMap[k] = p
		return p
	}

	for _, r := range rows {
		if !r.Acked {
			out.retainedUnackedRows++
			out.retainedUnackedBytes += r.EstimatedBytes
			if isProtectedScanStatus(r.ScanStatus) {
				out.retainedProtectedRows++
				out.retainedProtectedBytes += r.EstimatedBytes
				out.retainedProtectedUnackedRows++
				out.retainedProtectedUnackedBytes += r.EstimatedBytes
			}
			if r.ValidStreamID {
				k := tenantStreamKey{tenantID: r.TenantID, devID: r.DeviceID, genID: r.StreamGenID}
				getStreamProj(k).RetainedUnackedRows++
			}
			continue
		}
		if !r.ValidStreamID {
			out.retainedMissingIDRows++
			out.retainedMissingIDBytes += r.EstimatedBytes
			if isProtectedScanStatus(r.ScanStatus) {
				out.retainedProtectedRows++
				out.retainedProtectedBytes += r.EstimatedBytes
			}
			continue
		}

		k := tenantStreamKey{tenantID: r.TenantID, devID: r.DeviceID, genID: r.StreamGenID}
		if _, exists := grouped[k]; !exists {
			groupKeys = append(groupKeys, k)
			_ = getStreamProj(k)
		}
		grouped[k] = append(grouped[k], r)
	}

	sort.Slice(groupKeys, func(i, j int) bool {
		if groupKeys[i].tenantID != groupKeys[j].tenantID {
			return groupKeys[i].tenantID < groupKeys[j].tenantID
		}
		if groupKeys[i].devID != groupKeys[j].devID {
			return groupKeys[i].devID < groupKeys[j].devID
		}
		return groupKeys[i].genID < groupKeys[j].genID
	})

	// Count all rows per stream (including unACKed attributed rows) when anchoring hot window newest positions
	// so newest unACKed traffic does not freeze aged ACKed records indefinitely beyond the recent window.
	allProtectedRankByStatusID := make(map[string]int)
	allCleanRankByStatusID := make(map[string]int)
	allAttributed := make(map[tenantStreamKey][]scanStatusInspectionRow)
	for _, r := range rows {
		if !r.ValidStreamID {
			continue
		}
		k := tenantStreamKey{tenantID: r.TenantID, devID: r.DeviceID, genID: r.StreamGenID}
		allAttributed[k] = append(allAttributed[k], r)
	}
	for _, list := range allAttributed {
		var prot, clean []scanStatusInspectionRow
		for _, r := range list {
			if isProtectedScanStatus(r.ScanStatus) {
				prot = append(prot, r)
			} else {
				clean = append(clean, r)
			}
		}
		sortNewestFirst := func(s []scanStatusInspectionRow) {
			sort.Slice(s, func(i, j int) bool {
				if s[i].SourceSeqNo != s[j].SourceSeqNo {
					return s[i].SourceSeqNo > s[j].SourceSeqNo
				}
				if s[i].CreatedAt != s[j].CreatedAt {
					return s[i].CreatedAt > s[j].CreatedAt
				}
				return s[i].StatusID > s[j].StatusID
			})
		}
		sortNewestFirst(prot)
		sortNewestFirst(clean)
		for idx, r := range prot {
			allProtectedRankByStatusID[r.StatusID] = idx
		}
		for idx, r := range clean {
			allCleanRankByStatusID[r.StatusID] = idx
		}
	}

	var cleanCandidates, protectedCandidates []scanStatusInspectionRow
	cleanHotWindow := norm.CleanStatusHotWindow
	if norm.RetentionOption == RetentionOptionA && cleanHotWindow == 0 {
		cleanHotWindow = norm.RecentProtectedStatusWindow
	}

	for _, k := range groupKeys {
		sp := getStreamProj(k)
		for _, r := range grouped[k] {
			if !r.Acked {
				out.unackedMarkedCompactable++
				continue
			}
			if !r.ValidStreamID {
				out.missingIdentityMarkedCompact++
				continue
			}
			if isProtectedScanStatus(r.ScanStatus) {
				if allProtectedRankByStatusID[r.StatusID] < norm.RecentProtectedStatusWindow {
					out.retainedWindowRows++
					out.retainedWindowBytes += r.EstimatedBytes
					out.retainedProtectedRows++
					out.retainedProtectedBytes += r.EstimatedBytes
					sp.RetainedWindowRows++
					continue
				}
				protectedCandidates = append(protectedCandidates, r)
			} else {
				if cleanHotWindow > 0 && allCleanRankByStatusID[r.StatusID] < cleanHotWindow {
					out.retainedWindowRows++
					out.retainedWindowBytes += r.EstimatedBytes
					sp.RetainedWindowRows++
					continue
				}
				cleanCandidates = append(cleanCandidates, r)
			}
		}
	}

	sortOldestFirst := func(s []scanStatusInspectionRow) {
		sort.Slice(s, func(i, j int) bool {
			if s[i].SourceSeqNo != s[j].SourceSeqNo {
				return s[i].SourceSeqNo < s[j].SourceSeqNo
			}
			if s[i].CreatedAt != s[j].CreatedAt {
				return s[i].CreatedAt < s[j].CreatedAt
			}
			if s[i].TenantID != s[j].TenantID {
				return s[i].TenantID < s[j].TenantID
			}
			return s[i].StatusID < s[j].StatusID
		})
	}
	sortOldestFirst(cleanCandidates)
	sortOldestFirst(protectedCandidates)

	// Per §14.2, clean statuses compact before ACKed protected statuses when tombstone capacity is finite.
	var tombstonesUsed int64
	type rollupKey struct {
		tenantID string
		devID    string
		genID    string
		kind     string
		status   string
		sig      string
	}
	rollups := make(map[rollupKey]*DryRunRollupBucketProjection)
	errorSigs := make(map[string]bool)

	processCandidate := func(r scanStatusInspectionRow, protected bool) {
		if !r.Acked {
			out.unackedMarkedCompactable++
			return
		}
		k := tenantStreamKey{tenantID: r.TenantID, devID: r.DeviceID, genID: r.StreamGenID}
		sp := getStreamProj(k)
		prefixSeq := prefixByStream[r.DeviceID+"|"+r.StreamGenID]
		if r.SourceSeqNo > prefixSeq {
			out.outOfPrefixTombstonesRequired++
			if tombstonesUsed >= int64(norm.MaxCompactedStatusRefs) {
				out.tombstonesSaturated = true
				out.retainedTombstoneBlockedRows++
				out.retainedTombstoneBlockedBytes += r.EstimatedBytes
				sp.RetainedTombstoneCapBlockedRows++
				if protected {
					out.retainedProtectedRows++
					out.retainedProtectedBytes += r.EstimatedBytes
				}
				return
			}
			tombstonesUsed++
		}

		out.eligibleRows++
		out.eligibleBytes += r.EstimatedBytes
		if protected {
			out.eligibleProtectedRows++
			out.eligibleProtectedBytes += r.EstimatedBytes
			sp.EligibleProtectedCompactionRows++
		} else {
			out.eligibleCleanRows++
			out.eligibleCleanBytes += r.EstimatedBytes
			sp.EligibleCleanCompactionRows++
		}

		rollupKind := "CLEAN_ROLLUP"
		errSig := ""
		switch r.ScanStatus {
		case "COMPLETE_NO_FINDINGS":
			out.wouldCompactCleanRows++
		case "COMPLETE_WITH_FINDINGS":
			out.wouldCompactFindingStatusRows++
			rollupKind = "FINDINGS_STATUS_ROLLUP"
		case "PARTIAL_SCAN_BUDGET_EXCEEDED", "PARTIAL_SCAN_RULE_TIMEOUT":
			out.wouldCompactPartialRows++
			rollupKind = "ERROR_SIGNATURE_ROLLUP"
			errSig = normalizeCompactionErrorSignature(r.ScanStatus, r.Errors)
		case "FAILED":
			out.wouldCompactFailedRows++
			rollupKind = "ERROR_SIGNATURE_ROLLUP"
			errSig = normalizeCompactionErrorSignature(r.ScanStatus, r.Errors)
		}

		if errSig != "" {
			sigKey := fmt.Sprintf("%s|%s|%s|%s", r.TenantID, r.DeviceID, r.StreamGenID, errSig)
			errorSigs[sigKey] = true
		}

		rk := rollupKey{
			tenantID: r.TenantID,
			devID:    r.DeviceID,
			genID:    r.StreamGenID,
			kind:     rollupKind,
			status:   r.ScanStatus,
			sig:      errSig,
		}
		rb, exists := rollups[rk]
		if !exists {
			rb = &DryRunRollupBucketProjection{
				TenantID:           r.TenantID,
				DeviceID:           r.DeviceID,
				StreamGenerationID: r.StreamGenID,
				RollupKind:         rollupKind,
				ScanStatus:         r.ScanStatus,
				ErrorSignature:     errSig,
				MinSeqNo:           r.SourceSeqNo,
				MaxSeqNo:           r.SourceSeqNo,
			}
			rollups[rk] = rb
		}
		rb.RowCount++
		if r.SourceSeqNo < rb.MinSeqNo {
			rb.MinSeqNo = r.SourceSeqNo
		}
		if r.SourceSeqNo > rb.MaxSeqNo {
			rb.MaxSeqNo = r.SourceSeqNo
		}
	}

	for _, r := range cleanCandidates {
		processCandidate(r, false)
	}
	for _, r := range protectedCandidates {
		processCandidate(r, true)
	}

	out.simulatedErrorSignatures = int64(len(errorSigs))
	if norm.MaxErrorSignatureRollups > 0 && out.simulatedErrorSignatures > int64(norm.MaxErrorSignatureRollups) {
		out.errorSignatureRollupsSaturated = true
	}

	rkList := make([]rollupKey, 0, len(rollups))
	for rk := range rollups {
		rkList = append(rkList, rk)
	}
	sort.Slice(rkList, func(i, j int) bool {
		a, b := rkList[i], rkList[j]
		if a.tenantID != b.tenantID {
			return a.tenantID < b.tenantID
		}
		if a.devID != b.devID {
			return a.devID < b.devID
		}
		if a.genID != b.genID {
			return a.genID < b.genID
		}
		if a.kind != b.kind {
			return a.kind < b.kind
		}
		if a.status != b.status {
			return a.status < b.status
		}
		return a.sig < b.sig
	})
	for _, rk := range rkList {
		out.projectedRollups = append(out.projectedRollups, *rollups[rk])
	}

	represented := make(map[string]bool, len(streamProjMap))
	for _, k := range groupKeys {
		out.streamProjections = append(out.streamProjections, *streamProjMap[k])
		represented[k.devID+"|"+k.genID] = true
	}
	// Include any streams from unACKed rows not already emitted.
	for k, sp := range streamProjMap {
		seen := false
		for _, gk := range groupKeys {
			if gk == k {
				seen = true
				break
			}
		}
		if !seen {
			out.streamProjections = append(out.streamProjections, *sp)
			represented[k.devID+"|"+k.genID] = true
		}
	}
	// Include sequence-ledger streams with zero scan_status rows so prefix blockage/gaps remain visible.
	for _, st := range streams {
		sKey := st.DeviceID + "|" + st.StreamGenerationID
		if !represented[sKey] {
			represented[sKey] = true
			out.streamProjections = append(out.streamProjections, StreamDryRunProjection{
				DeviceID:                       st.DeviceID,
				StreamGenerationID:             st.StreamGenerationID,
				CurrentContiguousPrefixSeq:     st.ContiguousPrefixSeq,
				ProjectedContiguousPrefixSeq:   st.ContiguousPrefixSeq,
				Blocked:                        st.Blocked,
				BlockedAtSeq:                   st.BlockedAtSeq,
				BlockReason:                    st.BlockReason,
				RowsAboveWatermark:             st.RowsAboveWatermark,
				GapCount:                       st.UnresolvedGapCount,
				GapSequences:                   st.UnresolvedGapSequences,
				WouldExceedPendingPrefixWindow: st.PendingPrefixBoundsExceeded,
			})
		}
	}
	sort.Slice(out.streamProjections, func(i, j int) bool {
		a, b := out.streamProjections[i], out.streamProjections[j]
		if a.TenantID != b.TenantID {
			return a.TenantID < b.TenantID
		}
		if a.DeviceID != b.DeviceID {
			return a.DeviceID < b.DeviceID
		}
		return a.StreamGenerationID < b.StreamGenerationID
	})

	return out
}

// PreviewRetentionCompaction simulates compaction readiness against a candidate configuration
// in strictly read-only mode without modifying SQLite rows, watermarks, or ACTIVE evidence refs.
func (s *SQLiteStorage) PreviewRetentionCompaction(ctx context.Context, candidate ProtectedStatusRetentionConfig) (*RetentionDryRunPreview, error) {
	return s.PreviewRetentionCompactionForTenant(ctx, "", candidate)
}

// PreviewRetentionCompactionForTenant runs a strictly read-only dry-run compaction preview
// scoped to tenantID (or all tenants when tenantID is empty).
func (s *SQLiteStorage) PreviewRetentionCompactionForTenant(ctx context.Context, tenantID string, candidate ProtectedStatusRetentionConfig) (*RetentionDryRunPreview, error) {
	if err := candidate.Validate(); err != nil {
		return nil, fmt.Errorf("invalid retention preview config: %w", err)
	}
	norm := candidate.normalized()
	tenantFilter := strings.TrimSpace(tenantID)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	seqBounds := SequenceLedgerBounds{
		MaxPendingPrefixWindow:        norm.MaxPendingPrefixWindow,
		MaxExceptionalSequenceRecords: norm.MaxExceptionalSequenceRecords,
	}
	readiness, err := s.inspectRetentionReadinessLocked(ctx, tenantFilter, norm, seqBounds)
	if err != nil {
		return nil, err
	}

	preview := &RetentionDryRunPreview{
		TenantScope:         tenantFilter,
		DryRunOnly:          true,
		DatabaseMutated:     false,
		PolicyConfigured:    norm.IsCompactionEnabled(),
		Policy:              norm,
		CompactionEnabled:   norm.IsCompactionEnabled(),
		TotalScanStatuses:   readiness.ScanStatuses.TotalRows,
		TotalEstimatedBytes: readiness.ScanStatuses.TotalEstimatedBytes,
		SequenceProjection:  readiness.SequenceLedger,
		EvidenceProjection: DryRunEvidenceProjection{
			ActiveRefsPreserved:         readiness.FindingEvidence.ActiveRefs,
			ActiveEstimatedBytes:        readiness.FindingEvidence.ActiveEstimatedBytes,
			TerminalRefs:                readiness.FindingEvidence.TerminalRefs,
			CompactableTerminalPoolRefs: readiness.FindingEvidence.CompactableTerminalPoolRefs,
			EvidenceRefsSaturated:       readiness.FindingEvidence.EvidenceRefsSaturated,
			FindingsWithPrunedSource:    readiness.FindingEvidence.FindingsWithPrunedSourceCount,
		},
	}

	if !norm.IsCompactionEnabled() {
		preview.DisabledReason = "zero-valued or incomplete owner-controlled retention configuration keeps compaction disabled"
		preview.RetainedRows = readiness.ScanStatuses.TotalRows
		preview.RetainedEstimatedBytes = readiness.ScanStatuses.TotalEstimatedBytes
		preview.RetainedUnackedRows = readiness.ScanStatuses.UnackedRows
		preview.RetainedUnackedBytes = readiness.ScanStatuses.UnackedEstimatedBytes
		preview.RetainedProtectedRows = readiness.ScanStatuses.ByClass.ProtectedTotal.Rows
		preview.RetainedProtectedBytes = readiness.ScanStatuses.ByClass.ProtectedTotal.EstimatedBytes
		preview.RetainedProtectedUnackedRows = readiness.ScanStatuses.ByClass.ProtectedTotal.UnackedRows
		preview.RetainedProtectedUnackedBytes = readiness.ScanStatuses.ByClass.ProtectedTotal.UnackedEstimatedBytes
		preview.RetainedMissingIdentityRows = readiness.ScanStatuses.UnattributedStreamRows
		preview.RetainedMissingIdentityBytes = readiness.ScanStatuses.UnattributedStreamBytes
		if norm.MaxProtectedStatusBytes > 0 && preview.RetainedProtectedBytes > norm.MaxProtectedStatusBytes {
			preview.ProtectedStatusSaturated = true
			preview.ProtectedStatusOverageBytes = preview.RetainedProtectedBytes - norm.MaxProtectedStatusBytes
		}
		for _, sr := range readiness.SequenceLedger.Streams {
			preview.StreamProjections = append(preview.StreamProjections, StreamDryRunProjection{
				DeviceID:                       sr.DeviceID,
				StreamGenerationID:             sr.StreamGenerationID,
				CurrentContiguousPrefixSeq:     sr.ContiguousPrefixSeq,
				ProjectedContiguousPrefixSeq:   sr.ContiguousPrefixSeq,
				Blocked:                        sr.Blocked,
				BlockedAtSeq:                   sr.BlockedAtSeq,
				BlockReason:                    sr.BlockReason,
				RowsAboveWatermark:             sr.RowsAboveWatermark,
				GapCount:                       sr.UnresolvedGapCount,
				GapSequences:                   sr.UnresolvedGapSequences,
				WouldExceedPendingPrefixWindow: sr.PendingPrefixBoundsExceeded,
			})
		}
		preview.Invariants = DryRunInvariantChecks{
			ZeroConfigDisablesCompaction: true,
			NoUnackedMarkedCompactable:   true,
			NoMissingIdentityCompacted:   true,
			NoWatermarkCrossedGapsOrPend: true,
			ActiveEvidenceRefsPreserved:  true,
			ReadOnlyNoMutation:           true,
		}
		return preview, nil
	}

	rows, err := s.loadScanStatusRowsLocked(ctx, tenantFilter)
	if err != nil {
		return nil, err
	}
	sim := simulateCompactionRows(rows, readiness.SequenceLedger.Streams, norm)

	preview.EligibleRows = sim.eligibleRows
	preview.EligibleEstimatedBytes = sim.eligibleBytes
	preview.EligibleCleanRows = sim.eligibleCleanRows
	preview.EligibleCleanBytes = sim.eligibleCleanBytes
	preview.EligibleProtectedRows = sim.eligibleProtectedRows
	preview.EligibleProtectedBytes = sim.eligibleProtectedBytes
	preview.WouldCompactCleanRows = sim.wouldCompactCleanRows
	preview.WouldCompactFindingStatusRows = sim.wouldCompactFindingStatusRows
	preview.WouldCompactPartialRows = sim.wouldCompactPartialRows
	preview.WouldCompactFailedRows = sim.wouldCompactFailedRows
	preview.RetainedRows = preview.TotalScanStatuses - sim.eligibleRows
	preview.RetainedEstimatedBytes = preview.TotalEstimatedBytes - sim.eligibleBytes
	preview.RetainedUnackedRows = sim.retainedUnackedRows
	preview.RetainedUnackedBytes = sim.retainedUnackedBytes
	preview.RetainedProtectedRows = sim.retainedProtectedRows
	preview.RetainedProtectedBytes = sim.retainedProtectedBytes
	preview.RetainedProtectedUnackedRows = sim.retainedProtectedUnackedRows
	preview.RetainedProtectedUnackedBytes = sim.retainedProtectedUnackedBytes
	preview.RetainedMissingIdentityRows = sim.retainedMissingIDRows
	preview.RetainedMissingIdentityBytes = sim.retainedMissingIDBytes
	preview.RetainedWindowRows = sim.retainedWindowRows
	preview.RetainedWindowBytes = sim.retainedWindowBytes
	preview.RetainedTombstoneCapBlockedRows = sim.retainedTombstoneBlockedRows
	preview.RetainedTombstoneCapBlockedBytes = sim.retainedTombstoneBlockedBytes
	preview.OutOfPrefixTombstonesRequired = sim.outOfPrefixTombstonesRequired
	preview.TombstonesSaturated = sim.tombstonesSaturated
	preview.SimulatedErrorSignatures = sim.simulatedErrorSignatures
	preview.ErrorSignatureRollupsSaturated = sim.errorSignatureRollupsSaturated
	preview.ProjectedRollups = sim.projectedRollups
	preview.StreamProjections = sim.streamProjections

	if norm.MaxProtectedStatusBytes > 0 && preview.RetainedProtectedBytes > norm.MaxProtectedStatusBytes {
		preview.ProtectedStatusSaturated = true
		preview.ProtectedStatusOverageBytes = preview.RetainedProtectedBytes - norm.MaxProtectedStatusBytes
	}

	watermarksPreserved := true
	for _, sp := range preview.StreamProjections {
		if sp.ProjectedContiguousPrefixSeq != sp.CurrentContiguousPrefixSeq {
			watermarksPreserved = false
			break
		}
	}

	preview.Invariants = DryRunInvariantChecks{
		ZeroConfigDisablesCompaction: !s.statusRetention.IsCompactionEnabled(),
		NoUnackedMarkedCompactable:   sim.unackedMarkedCompactable == 0 && preview.RetainedUnackedRows == readiness.ScanStatuses.UnackedRows,
		NoMissingIdentityCompacted:   sim.missingIdentityMarkedCompact == 0 && preview.RetainedMissingIdentityRows == readiness.ScanStatuses.UnattributedStreamRows,
		NoWatermarkCrossedGapsOrPend: watermarksPreserved,
		ActiveEvidenceRefsPreserved:  true,
		ReadOnlyNoMutation:           true,
	}

	return preview, nil
}
