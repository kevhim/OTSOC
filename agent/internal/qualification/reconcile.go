package qualification

import (
	"context"
	"database/sql"
	"errors"
)

// SQLiteStateCounters captures durable agent_state loss and retention-adjacent counters prior to DB close.
type SQLiteStateCounters struct {
	DeviceID                     string  `json:"device_id"`
	StreamGenerationID           string  `json:"stream_generation_id"`
	NextSeqNo                    int64   `json:"next_seq_no"`
	DroppedTotal                 int64   `json:"dropped_total"`
	DroppedDebug                 int64   `json:"dropped_debug"`
	DroppedInfo                  int64   `json:"dropped_info"`
	DroppedWarning               int64   `json:"dropped_warning"`
	RejectedBeforeCommitTotal    int64   `json:"rejected_before_commit_total"`
	ExternalQueueDroppedTotal    int64   `json:"external_queue_dropped_total"`
	CollectorThrottledTotal      int64   `json:"collector_throttled_total"`
	SaturatedOverflowTotal       int64   `json:"saturated_overflow_total"`
	CriticalEmergencyWritesTotal int64   `json:"critical_emergency_writes_total"`
	EvidenceLossTotal            int64   `json:"evidence_loss_total"`
	PendingSourceEventsCount     int64   `json:"pending_source_events_count"`
	PendingFindingsCount         int64   `json:"pending_findings_count"`
	DLQEventsCount               int64   `json:"dlq_events_count"`
	ScanStatusRowsCount          int64   `json:"scan_status_rows_count"`
	ScanStatusAckedRowsCount     int64   `json:"scan_status_acked_rows_count"`
	OldestPendingStatusAgeSec    float64 `json:"oldest_pending_status_age_sec"`
	SequenceLedgerRowsCount      int64   `json:"sequence_ledger_rows_count"`
	SequenceGapsRowsCount        int64   `json:"sequence_gaps_rows_count"`
	WatermarkContiguousPrefixSum int64   `json:"watermark_contiguous_prefix_sum"`
	LossRangeRowsCount           int64   `json:"loss_range_rows_count"`
	StoragePressureState         string  `json:"storage_pressure_state"`
}

// InspectSQLiteCounters reads authoritative SQLite persistence and loss counters before storage.Close().
func InspectSQLiteCounters(ctx context.Context, db *sql.DB) (*SQLiteStateCounters, error) {
	if db == nil {
		return nil, errors.New("sqlite db is nil")
	}
	out := &SQLiteStateCounters{}
	var pressure sql.NullString
	err := db.QueryRowContext(ctx, `
		SELECT device_id, stream_generation_id, next_seq_no,
		       dropped_total, dropped_debug, dropped_info, dropped_warning,
		       rejected_before_commit_total, external_queue_dropped_total,
		       collector_throttled_total, saturated_overflow_total,
		       critical_emergency_writes_total, evidence_loss_total,
		       storage_pressure_state
		FROM agent_state WHERE id = 1`).Scan(
		&out.DeviceID, &out.StreamGenerationID, &out.NextSeqNo,
		&out.DroppedTotal, &out.DroppedDebug, &out.DroppedInfo, &out.DroppedWarning,
		&out.RejectedBeforeCommitTotal, &out.ExternalQueueDroppedTotal,
		&out.CollectorThrottledTotal, &out.SaturatedOverflowTotal,
		&out.CriticalEmergencyWritesTotal, &out.EvidenceLossTotal,
		&pressure,
	)
	if err != nil {
		return nil, err
	}
	if pressure.Valid {
		out.StoragePressureState = pressure.String
	}
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE state = 'PENDING' AND payload NOT LIKE '%"category":"detection/finding"%'`).Scan(&out.PendingSourceEventsCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE state = 'PENDING' AND payload LIKE '%"category":"detection/finding"%'`).Scan(&out.PendingFindingsCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM dead_letter_queue`).Scan(&out.DLQEventsCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(CASE WHEN status_acked = 1 THEN 1 ELSE 0 END), 0) FROM detection_scan_status`).Scan(&out.ScanStatusRowsCount, &out.ScanStatusAckedRowsCount)
	_ = db.QueryRowContext(ctx, `SELECT COALESCE(MAX(MAX(0.0, (julianday('now') - julianday(created_at)) * 86400.0)), 0.0) FROM detection_scan_status WHERE status_acked = 0`).Scan(&out.OldestPendingStatusAgeSec)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_sequence_states`).Scan(&out.SequenceLedgerRowsCount)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_sequence_gaps`).Scan(&out.SequenceGapsRowsCount)
	_ = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(contiguous_prefix_seq), 0) FROM detection_status_watermarks`).Scan(&out.WatermarkContiguousPrefixSum)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_ranges`).Scan(&out.LossRangeRowsCount)
	return out, nil
}

// EventReconciliation verifies full accounting conservation across generator, queue, ingestion, SQLite, and forwarder boundaries.
type EventReconciliation struct {
	EventSourceClassification    string               `json:"event_source_classification"`
	CentralReceiverMode          string               `json:"central_receiver_mode"`
	PGDurabilityVerified         bool                 `json:"pg_durability_verified"`
	RequestedTargetEvents        uint64               `json:"requested_target_events"`
	GeneratedEvents              uint64               `json:"generated_events"`
	QueueSubmitAttempts          uint64               `json:"queue_submit_attempts"`
	QueueSubmitErrors            uint64               `json:"queue_submit_errors"`
	QueueAdmittedEvents          uint64               `json:"queue_admitted_events"`
	IngestedTotal                uint64               `json:"ingested_total"`
	CommittedTotal               uint64               `json:"committed_total"`
	FailedBeforeCommitTotal      uint64               `json:"failed_before_commit_total"`
	RecoveredDLQTotal            uint64               `json:"recovered_dlq_total"`
	SpilledDiskTotal             uint64               `json:"spilled_disk_total"`
	IngestionDroppedTotal        uint64               `json:"ingestion_dropped_total"`
	IngestionReconciliationValid bool                 `json:"ingestion_reconciliation_valid"`
	ForwarderAttemptsTotal       uint64               `json:"forwarder_attempts_total"`
	ForwarderHTTPAcceptedTotal   uint64               `json:"forwarder_http_accepted_total"`
	ForwarderLocalRemovedTotal   uint64               `json:"forwarder_local_removed_total"`
	ForwarderLocalRemoveErrTotal uint64               `json:"forwarder_local_removal_errors_total"`
	ForwarderDLQTotal            uint64               `json:"forwarder_dlq_total"`
	ForwarderRetryTotal          uint64               `json:"forwarder_retry_total"`
	ForwarderStatusAttemptsTotal uint64               `json:"forwarder_status_attempts_total"`
	ForwarderStatusDBAckedTotal  uint64               `json:"forwarder_status_db_acked_total"`
	ForwarderStatusLocalAcked    uint64               `json:"forwarder_status_local_acked_total"`
	ForwarderStatusRetryTotal    uint64               `json:"forwarder_status_retry_total"`
	ForwarderStatusConflictTotal uint64               `json:"forwarder_status_conflict_total"`
	ForwarderStatusPermFailTotal uint64               `json:"forwarder_status_perm_fail_total"`
	ForwarderStatus202NoCommit   uint64               `json:"forwarder_status_http202_uncommitted_total"`
	MockServerUniqueAccepted     uint64               `json:"mock_server_unique_accepted"`
	SQLiteCounters               *SQLiteStateCounters `json:"sqlite_counters,omitempty"`
	PipelineConservationValid    bool                 `json:"pipeline_conservation_valid"`
	ConservationDiscrepancyNote  string               `json:"conservation_discrepancy_note,omitempty"`
}

// EvaluateConservation checks exact event conservation across all local pipeline stages.
func (r *EventReconciliation) EvaluateConservation() {
	if r.SQLiteCounters == nil {
		r.PipelineConservationValid = false
		r.ConservationDiscrepancyNote = "missing pre-close SQLite counters"
		return
	}
	queueMatchesIngest := r.QueueAdmittedEvents == r.IngestedTotal
	accountedFromCommit := uint64(r.SQLiteCounters.PendingSourceEventsCount) +
		r.ForwarderLocalRemovedTotal +
		uint64(r.SQLiteCounters.DLQEventsCount) +
		uint64(r.SQLiteCounters.DroppedTotal)
	commitMatchesDurableAndRemoved := r.CommittedTotal == accountedFromCommit

	r.PipelineConservationValid = queueMatchesIngest && r.IngestionReconciliationValid && commitMatchesDurableAndRemoved
	if !r.PipelineConservationValid {
		r.ConservationDiscrepancyNote = "unreconciled difference between admitted, committed, or SQLite/forwarder disposition counts"
	}
}
