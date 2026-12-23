package resourcereport

import (
	"context"
	"database/sql"
	"log"
	"time"

	"redcyberfox/agent/internal/storage"
)

// RuleInfo describes a detection rule loaded by the endpoint.
type RuleInfo struct {
	RuleID   string `json:"rule_id"`
	Version  string `json:"version"`
	Severity string `json:"severity"`
}

// Manifest captures endpoint runtime metadata, hardware topology, and measurement bounds.
type Manifest struct {
	SourceRevision     string     `json:"source_revision"`
	Dirty              bool       `json:"dirty"`
	OS                 string     `json:"os"`
	Architecture       string     `json:"architecture"`
	Toolchain          string     `json:"toolchain"`
	LogicalCPUs        int        `json:"logical_cpus"`
	Profile            string     `json:"profile"`
	Rules              []RuleInfo `json:"rules"`
	SamplingIntervalMs int64      `json:"sampling_interval_ms"`
	DurationMs         int64      `json:"duration_ms"`
	SampleLimit        int        `json:"sample_limit"`
	OutputByteLimit    int64      `json:"output_byte_limit"`
}

// ContributingFile details an individual persistence file and its measured size.
type ContributingFile struct {
	Path      string  `json:"path"`
	SizeBytes *uint64 `json:"size_bytes"`
	Exists    bool    `json:"exists"`
	Error     string  `json:"error,omitempty"`
}

// Sample records an individual measurement snapshot.
// Absent or invalid measurements are represented as null (pointers), never fabricated as zero.
type Sample struct {
	SampleIndex                 int                `json:"sample_index"`
	Timestamp                   string             `json:"timestamp"` // RFC3339 UTC
	CPUPercent                  *float64           `json:"cpu_percent"`
	RSSBytes                    *uint64            `json:"rss_bytes"`
	PersistenceBytes            *uint64            `json:"persistence_bytes"`
	ContributingFiles           []ContributingFile `json:"contributing_files"`
	WriteIOBytesPerSec          *float64           `json:"write_io_bytes_per_sec"`
	QueueDepth                  *uint64            `json:"queue_depth"`
	QueueCapacity               *uint64            `json:"queue_capacity"`
	QueueSaturationPercent      *float64           `json:"queue_saturation_percent"`
	QueueOldestEventAgeSeconds  *float64           `json:"queue_oldest_event_age_seconds"`
	BlockedEnqueueAttemptsTotal *uint64            `json:"blocked_enqueue_attempts_total,omitempty"`
	PressureEpisodesTotal       *uint64            `json:"pressure_episodes_total,omitempty"`
	BackpressureEventsTotal     *uint64            `json:"backpressure_events_total,omitempty"` // alias for BlockedEnqueueAttemptsTotal
	Connectivity                string             `json:"connectivity"`
	GovernorState               string             `json:"governor_state"`
	SamplingError               *string            `json:"sampling_error,omitempty"`
	EventsDroppedTotal          *uint64            `json:"events_dropped_total"`    // kept null (future priority sampling)
	EventsAggregatedTotal       *uint64            `json:"events_aggregated_total"` // kept null (future priority sampling)
}

// DurableStorageSnapshot records durable database row counts inspected prior to database close.
// Distinguishes source telemetry from derived detection findings, pending events, DLQ, and backlog.
type DurableStorageSnapshot struct {
	InitialBacklogPendingEvents  *uint64                         `json:"initial_backlog_pending_events,omitempty"`
	DurablePendingEvents         *uint64                         `json:"durable_pending_events"`
	DurableDLQEvents             *uint64                         `json:"durable_dlq_events"`
	DurableTotalEvents           *uint64                         `json:"durable_total_events"`
	SourceTelemetryEvents        *uint64                         `json:"source_telemetry_events"`
	DerivedFindingsEvents        *uint64                         `json:"derived_findings_events"`
	PrunedEventsTotal            *uint64                         `json:"pruned_events_total"` // kept null (retention pruning not active in Phase 4)
	SequenceLedgerRows           *uint64                         `json:"sequence_ledger_rows,omitempty"`
	SequencePendingScanRows      *uint64                         `json:"sequence_pending_scan_rows,omitempty"`
	SequenceOutOfPrefixBlocked   *uint64                         `json:"sequence_out_of_prefix_blocked,omitempty"`
	SequenceLegacyUnresolvedRows *uint64                         `json:"sequence_legacy_unresolved_rows,omitempty"`
	SequenceLegacyGapSequences   *uint64                         `json:"sequence_legacy_gap_sequences,omitempty"`
	SequenceWatermarkBlocked     *bool                           `json:"sequence_watermark_blocked,omitempty"`
	RetentionReadiness           *RetentionReadinessSummary      `json:"retention_readiness,omitempty"`
	WriterMode                   string                          `json:"writer_mode,omitempty"`
	GroupWriter                  *storage.GroupWriterDiagnostics `json:"group_writer,omitempty"`
}

// RetentionReadinessSummary captures a bounded, scalar-only read-only summary of local
// SQLite Stage 4C readiness metrics without exposing raw IDs, payloads, SQL text, or arrays.
type RetentionReadinessSummary struct {
	PolicyConfigured             bool   `json:"policy_configured"`
	LiveCompactionActive         bool   `json:"live_compaction_active"`
	CompactionSchemaPresent      bool   `json:"compaction_schema_present"`
	RequiresAdditiveOrRebuild    bool   `json:"requires_additive_or_rebuild"`
	PendingGatedDecisionsCount   int    `json:"pending_gated_decisions_count"`
	ScanStatusTotalRows          int64  `json:"scan_status_total_rows"`
	ScanStatusEstimatedBytes     int64  `json:"scan_status_estimated_bytes"`
	ScanStatusAckedRows          int64  `json:"scan_status_acked_rows"`
	ScanStatusUnackedRows        int64  `json:"scan_status_unacked_rows"`
	UnattributedStreamRows       int64  `json:"unattributed_stream_rows"`
	EligibleUnderPolicyRows      int64  `json:"eligible_under_policy_rows"`
	EligibleUnderPolicyBytes     int64  `json:"eligible_under_policy_estimated_bytes"`
	ProtectedStatusRows          int64  `json:"protected_status_rows"`
	ProtectedStatusBytes         int64  `json:"protected_status_estimated_bytes"`
	ProtectedCapConfigured       bool   `json:"protected_cap_configured"`
	ProtectedCapacitySaturated   bool   `json:"protected_capacity_saturated"`
	StoragePressureState         string `json:"storage_pressure_state,omitempty"`
	SequenceLedgerMigrated       bool   `json:"sequence_ledger_migrated"`
	SequenceRowsAboveWatermark   int64  `json:"sequence_rows_above_watermark"`
	SequencePendingScanRows      int64  `json:"sequence_pending_scan_rows"`
	SequenceLegacyUnresolvedRows int64  `json:"sequence_legacy_unresolved_rows"`
	SequenceTerminalRows         int64  `json:"sequence_terminal_rows"`
	SequenceUnresolvedGapCount   int64  `json:"sequence_unresolved_gap_count"`
	SequenceUnresolvedGapSeqs    int64  `json:"sequence_unresolved_gap_sequences"`
	SequenceWatermarkBlocked     bool   `json:"sequence_watermark_blocked"`
	SequenceBlockedStreamsCount  int    `json:"sequence_blocked_streams_count"`
	SequenceBoundsConfigured     bool   `json:"sequence_bounds_configured"`
	SequenceBoundsWouldExceed    bool   `json:"sequence_bounds_would_exceed"`
	EvidenceActiveRefs           int64  `json:"evidence_active_refs"`
	EvidenceActiveBytes          int64  `json:"evidence_active_estimated_bytes"`
	EvidenceTerminalRefs         int64  `json:"evidence_terminal_refs"`
	EvidenceTerminalBytes        int64  `json:"evidence_terminal_estimated_bytes"`
	EvidenceTerminalRefCap       int    `json:"evidence_terminal_ref_cap"`
	EvidenceRefsSaturated        bool   `json:"evidence_refs_saturated"`
	EvidenceTerminalAtOrAboveCap bool   `json:"evidence_terminal_at_or_above_cap"`
	FindingsWithPrunedSource     int64  `json:"findings_with_pruned_source_count"`
}

func sanitizeStoragePressureState(raw string) string {
	switch raw {
	case "", "OK", "PRUNING", "EMERGENCY", "NORMAL":
		return raw
	default:
		return "UNKNOWN"
	}
}

// SummarizeRetentionReadiness maps an existing SQLite RetentionReadinessReport into a bounded scalar summary.
func SummarizeRetentionReadiness(r *storage.RetentionReadinessReport) *RetentionReadinessSummary {
	if r == nil {
		return nil
	}
	return &RetentionReadinessSummary{
		PolicyConfigured:             r.PolicyConfigured,
		LiveCompactionActive:         r.LiveCompactionActive,
		CompactionSchemaPresent:      r.SchemaReconciliation.CompactionSchemaPresent,
		RequiresAdditiveOrRebuild:    r.SchemaReconciliation.RequiresAdditiveOrRebuild,
		PendingGatedDecisionsCount:   len(r.PendingGatedDecisions),
		ScanStatusTotalRows:          r.ScanStatuses.TotalRows,
		ScanStatusEstimatedBytes:     r.ScanStatuses.TotalEstimatedBytes,
		ScanStatusAckedRows:          r.ScanStatuses.AckedRows,
		ScanStatusUnackedRows:        r.ScanStatuses.UnackedRows,
		UnattributedStreamRows:       r.ScanStatuses.UnattributedStreamRows,
		EligibleUnderPolicyRows:      r.ScanStatuses.EligibleUnderPolicyRows,
		EligibleUnderPolicyBytes:     r.ScanStatuses.EligibleUnderPolicyBytes,
		ProtectedStatusRows:          r.ScanStatuses.ByClass.ProtectedTotal.Rows,
		ProtectedStatusBytes:         r.ScanStatuses.ByClass.ProtectedTotal.EstimatedBytes,
		ProtectedCapConfigured:       r.ScanStatuses.Pressure.ProtectedCapConfigured,
		ProtectedCapacitySaturated:   r.ScanStatuses.Pressure.Saturated,
		StoragePressureState:         sanitizeStoragePressureState(r.ScanStatuses.Pressure.StoragePressureState),
		SequenceLedgerMigrated:       r.SequenceLedger.SequenceLedgerMigrated,
		SequenceRowsAboveWatermark:   r.SequenceLedger.RowsAboveWatermark,
		SequencePendingScanRows:      r.SequenceLedger.PendingScanRows,
		SequenceLegacyUnresolvedRows: r.SequenceLedger.LegacyUnresolvedRows,
		SequenceTerminalRows:         r.SequenceLedger.TerminalRows,
		SequenceUnresolvedGapCount:   r.SequenceLedger.UnresolvedGapCount,
		SequenceUnresolvedGapSeqs:    r.SequenceLedger.UnresolvedGapSequences,
		SequenceWatermarkBlocked:     r.SequenceLedger.Blocked,
		SequenceBlockedStreamsCount:  r.SequenceLedger.BlockedStreamsCount,
		SequenceBoundsConfigured:     r.SequenceLedger.BoundsConfigured,
		SequenceBoundsWouldExceed:    r.SequenceLedger.BoundsWouldBeExceeded,
		EvidenceActiveRefs:           r.FindingEvidence.ActiveRefs,
		EvidenceActiveBytes:          r.FindingEvidence.ActiveEstimatedBytes,
		EvidenceTerminalRefs:         r.FindingEvidence.TerminalRefs,
		EvidenceTerminalBytes:        r.FindingEvidence.TerminalEstimatedBytes,
		EvidenceTerminalRefCap:       r.FindingEvidence.TerminalRefCap,
		EvidenceRefsSaturated:        r.FindingEvidence.EvidenceRefsSaturated,
		EvidenceTerminalAtOrAboveCap: r.FindingEvidence.TerminalPoolAtOrAboveCap,
		FindingsWithPrunedSource:     r.FindingEvidence.FindingsWithPrunedSourceCount,
	}
}

// IngestionOutcomeSummary records the durability boundary outcomes of the local ingestion engine.
// Note: This is an Ingestion-Outcome Reconciliation, NOT an end-to-end reconciliation or proof of zero loss.
type IngestionOutcomeSummary struct {
	IngestedTotal           uint64 `json:"ingested_total"`
	CommittedTotal          uint64 `json:"committed_total"`
	FailedBeforeCommitTotal uint64 `json:"failed_before_commit_total"`
	RecoveredDLQTotal       uint64 `json:"recovered_dlq_total"`
	SpilledDiskTotal        uint64 `json:"spilled_disk_total"`
	DroppedTotal            uint64 `json:"dropped_total"`
	ReconciliationValid     bool   `json:"reconciliation_valid"`
}

// ForwarderAccountingSummary summarizes upstream forwarding and local deletion outcomes.
//
// HTTP Accepted Accounting Contract:
// HTTPAcceptedTotal records total accepted HTTP responses (HTTP 202) received from the upstream
// ingest server, including any repeats/retries. It represents accepted HTTP responses, NOT a claim
// of unique-event delivery.
type ForwarderAccountingSummary struct {
	AttemptsTotal           uint64 `json:"attempts_total"`
	HTTPAcceptedTotal       uint64 `json:"http_accepted_total"`
	DLQTotal                uint64 `json:"dlq_total"`
	RetryTotal              uint64 `json:"retry_total"`
	LocalRemovedTotal       uint64 `json:"local_removed_total"`
	LocalRemovalErrorsTotal uint64 `json:"local_removal_errors_total"`
}

// QueueAccountingSummary summarizes in-memory queue metrics.
//
// Backpressure Accounting Scoping:
// AdapterBlockedEnqueueAttemptsTotal (and its backward-compatibility alias BlockedEnqueueAttemptsTotal)
// counts discrete enqueue attempts where the input adapter (inPump) or direct caller was blocked
// waiting for downstream queue capacity. When collectors submit via the channel adapter In(),
// this metric counts the adapter's blocked waits, rather than an exact count of all concurrent OS
// collectors waiting on the Go channel rendezvous.
type QueueAccountingSummary struct {
	AdapterBlockedEnqueueAttemptsTotal uint64  `json:"adapter_blocked_enqueue_attempts_total"`
	BlockedEnqueueAttemptsTotal        uint64  `json:"blocked_enqueue_attempts_total"`
	PressureEpisodesTotal              uint64  `json:"pressure_episodes_total"`
	TimeSpentFullSeconds               float64 `json:"time_spent_full_seconds"`
	QueueWaitAvgMS                     float64 `json:"queue_wait_avg_ms"`
	QueueWaitMaxMS                     float64 `json:"queue_wait_max_ms"`
}

// EventAccountingSummary aggregates all verified accounting boundaries into the final report.
// Note: Ingestion-outcome reconciliation verifies that all events accepted by the local ingestion loop
// reached an explicit, observable terminal or durable outcome. It is not an end-to-end reconciliation
// and does not prove zero loss across upstream network tiers.
type EventAccountingSummary struct {
	IngestionOutcome IngestionOutcomeSummary    `json:"ingestion_outcome"`
	Forwarder        ForwarderAccountingSummary `json:"forwarder"`
	Queue            QueueAccountingSummary     `json:"queue"`
	Storage          DurableStorageSnapshot     `json:"storage"`

	// Flat compatibility fields for existing consumers
	IngestedTotal           uint64 `json:"ingested_total"`
	CommittedTotal          uint64 `json:"committed_total"`
	ForwardedTotal          uint64 `json:"forwarded_total"`
	FailedBeforeCommitTotal uint64 `json:"failed_before_commit_total"`
	RecoveredDLQTotal       uint64 `json:"recovered_dlq_total"`
	SpilledDiskTotal        uint64 `json:"spilled_disk_total"`
	DroppedTotal            uint64 `json:"dropped_total"`
	BackpressureEventsTotal uint64 `json:"backpressure_events_total"`
	ReconciliationValid     bool   `json:"reconciliation_valid"`
}

// Summary records high-level statistics and the explicit completion notice.
type Summary struct {
	TotalSamples    int                     `json:"total_samples"`
	DegradedSamples int                     `json:"degraded_samples"`
	ReportingErrors int                     `json:"reporting_errors"`
	ShutdownOutcome string                  `json:"shutdown_outcome"`
	EventAccounting *EventAccountingSummary `json:"event_accounting,omitempty"`
	Notice          string                  `json:"notice"`
}

// Report is the root document of a bounded machine-readable measurement report.
type Report struct {
	Manifest Manifest `json:"manifest"`
	Samples  []Sample `json:"samples"`
	Summary  Summary  `json:"summary"`
}

// InspectDurableStorage inspects the open SQLite database to capture exact durable row counts.
func InspectDurableStorage(db *sql.DB, initialBacklog *uint64) DurableStorageSnapshot {
	snap := DurableStorageSnapshot{
		InitialBacklogPendingEvents: initialBacklog,
		PrunedEventsTotal:           nil, // explicitly null in Phase 4
	}

	if db == nil {
		return snap
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var pendingCount uint64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE state = 'PENDING'").Scan(&pendingCount); err == nil {
		snap.DurablePendingEvents = &pendingCount
	} else {
		log.Printf("ERROR: [Storage Inspection] failed to query pending events: %v", err)
	}

	var dlqCount uint64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dead_letter_queue").Scan(&dlqCount); err == nil {
		snap.DurableDLQEvents = &dlqCount
	} else {
		log.Printf("ERROR: [Storage Inspection] failed to query DLQ events: %v", err)
	}

	var totalCount uint64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&totalCount); err == nil {
		snap.DurableTotalEvents = &totalCount
	} else {
		log.Printf("ERROR: [Storage Inspection] failed to query total events: %v", err)
	}

	var findingsCount uint64
	queryFindings := "SELECT COUNT(*) FROM events WHERE payload LIKE '%\"category\":\"detection/finding\"%'"
	if err := db.QueryRowContext(ctx, queryFindings).Scan(&findingsCount); err == nil {
		snap.DerivedFindingsEvents = &findingsCount
	} else {
		log.Printf("ERROR: [Storage Inspection] failed to query derived findings: %v", err)
	}

	var sourceCount uint64
	querySource := "SELECT COUNT(*) FROM events WHERE payload NOT LIKE '%\"category\":\"detection/finding\"%'"
	if err := db.QueryRowContext(ctx, querySource).Scan(&sourceCount); err == nil {
		snap.SourceTelemetryEvents = &sourceCount
	} else {
		log.Printf("ERROR: [Storage Inspection] failed to query source telemetry: %v", err)
	}

	var ledgerTableCount int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'table' AND name IN ('detection_sequence_states', 'detection_sequence_gaps', 'detection_status_watermarks')
	`).Scan(&ledgerTableCount); err == nil && ledgerTableCount == 3 {
		var totalRows, pendingRows, unresolvedRows, outOfPrefixBlocked, legacyGapSeqs uint64
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_sequence_states").Scan(&totalRows); err == nil {
			snap.SequenceLedgerRows = &totalRows
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_sequence_states WHERE disposition = 'PENDING_SCAN'").Scan(&pendingRows); err == nil {
			snap.SequencePendingScanRows = &pendingRows
		}
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_sequence_states WHERE disposition = 'LEGACY_UNRESOLVED'").Scan(&unresolvedRows); err == nil {
			snap.SequenceLegacyUnresolvedRows = &unresolvedRows
		}
		if err := db.QueryRowContext(ctx, "SELECT COALESCE(SUM(seq_end - seq_start + 1), 0) FROM detection_sequence_gaps").Scan(&legacyGapSeqs); err == nil {
			snap.SequenceLegacyGapSequences = &legacyGapSeqs
		}
		if err := db.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM detection_sequence_states s
			JOIN detection_status_watermarks w
			  ON w.device_id = s.device_id AND w.stream_generation_id = s.stream_generation_id
			WHERE s.seq_no > w.contiguous_prefix_seq
			  AND s.disposition IN ('SCANNED', 'PRUNED_UNSCANNED', 'NON_SCANNABLE')
		`).Scan(&outOfPrefixBlocked); err == nil {
			snap.SequenceOutOfPrefixBlocked = &outOfPrefixBlocked
		}
		blocked := (snap.SequenceOutOfPrefixBlocked != nil && *snap.SequenceOutOfPrefixBlocked > 0) ||
			(snap.SequenceLegacyUnresolvedRows != nil && *snap.SequenceLegacyUnresolvedRows > 0) ||
			(snap.SequenceLegacyGapSequences != nil && *snap.SequenceLegacyGapSequences > 0)
		snap.SequenceWatermarkBlocked = &blocked
	}

	return snap
}
