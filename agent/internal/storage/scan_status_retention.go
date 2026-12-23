package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

const (
	// RetentionOptionNone keeps protected scan-status compaction disabled.
	RetentionOptionNone = ""
	// RetentionOptionA retains a recent clean window alongside protected rows.
	RetentionOptionA = "OPTION_A"
	// RetentionOptionB rolls up all clean rows while retaining protected rows.
	RetentionOptionB = "OPTION_B"
	// RetentionOptionC is the hybrid policy recommended in PHASE4_STORAGE_AND_MEMORY_POLICY.md §5.1 (unapproved §15.3).
	RetentionOptionC = "OPTION_C"
	// RetentionOptionD is the superseded draft in §13.3 (corrected in §14.2; supported for read-only dry-run preview only).
	RetentionOptionD = "OPTION_D"
)

// ProtectedStatusRetentionConfig holds owner-controlled Slice 4 retention limits.
// Zero values keep protected scan-status compaction disabled pending formal owner approval.
type ProtectedStatusRetentionConfig struct {
	RetentionOption               string `json:"retention_option"`
	RecentProtectedStatusWindow   int    `json:"recent_protected_status_window"`
	CleanStatusHotWindow          int    `json:"clean_status_hot_window,omitempty"`
	MaxProtectedStatusBytes       int64  `json:"max_protected_status_bytes"`
	MaxCompactedStatusRefs        int    `json:"max_compacted_status_refs"`
	MaxPendingPrefixWindow        int    `json:"max_pending_prefix_window"`
	MaxExceptionalSequenceRecords int    `json:"max_exceptional_sequence_records"`
	MaxErrorSignatureRollups      int    `json:"max_error_signature_rollups"`
}

func (c ProtectedStatusRetentionConfig) normalized() ProtectedStatusRetentionConfig {
	out := c
	out.RetentionOption = strings.ToUpper(strings.TrimSpace(out.RetentionOption))
	return out
}

// Validate checks owner-controlled retention bounds without activating or mutating live storage.
func (c ProtectedStatusRetentionConfig) Validate() error {
	n := c.normalized()
	switch n.RetentionOption {
	case RetentionOptionNone, RetentionOptionA, RetentionOptionB, RetentionOptionC, RetentionOptionD:
	default:
		return fmt.Errorf("unsupported retention_option %q (valid: OPTION_A, OPTION_B, OPTION_C, OPTION_D)", c.RetentionOption)
	}
	if n.RecentProtectedStatusWindow < 0 ||
		n.CleanStatusHotWindow < 0 ||
		n.MaxProtectedStatusBytes < 0 ||
		n.MaxCompactedStatusRefs < 0 ||
		n.MaxPendingPrefixWindow < 0 ||
		n.MaxExceptionalSequenceRecords < 0 ||
		n.MaxErrorSignatureRollups < 0 {
		return fmt.Errorf("retention configuration bounds must not be negative")
	}
	return nil
}

// IsCompactionEnabled reports whether an owner-approved protected-status compaction policy
// has been explicitly configured. Remains false by default to prevent silent eviction.
func (c ProtectedStatusRetentionConfig) IsCompactionEnabled() bool {
	n := c.normalized()
	return n.Validate() == nil &&
		n.RetentionOption != RetentionOptionNone &&
		n.RecentProtectedStatusWindow > 0 &&
		n.MaxProtectedStatusBytes > 0 &&
		n.MaxCompactedStatusRefs > 0
}

// ProtectedStatusRetentionSummary provides read-only observability over scan-status ACK
// readiness, stream identity coverage, byte footprint, and gated compaction state.
type ProtectedStatusRetentionSummary struct {
	PolicyConfigured           bool                           `json:"policy_configured"`
	Policy                     ProtectedStatusRetentionConfig `json:"policy"`
	CompactionActive           bool                           `json:"compaction_active"`
	TotalRows                  int64                          `json:"total_rows"`
	TotalEstimatedBytes        int64                          `json:"total_estimated_bytes"`
	AckedRows                  int64                          `json:"acked_rows"`
	AckedEstimatedBytes        int64                          `json:"acked_estimated_bytes"`
	UnackedRows                int64                          `json:"unacked_rows"`
	UnackedEstimatedBytes      int64                          `json:"unacked_estimated_bytes"`
	CompleteNoFindingsRows     int64                          `json:"complete_no_findings_rows"`
	CompleteWithFindingsRows   int64                          `json:"complete_with_findings_rows"`
	PartialRows                int64                          `json:"partial_rows"`
	FailedRows                 int64                          `json:"failed_rows"`
	ProtectedRows              int64                          `json:"protected_rows"`
	ProtectedEstimatedBytes    int64                          `json:"protected_estimated_bytes"`
	UnattributedStreamRows     int64                          `json:"unattributed_stream_rows"`
	CompactableAckedRows       int64                          `json:"compactable_acked_rows"`
	LiveCompactionEligibleRows int64                          `json:"live_compaction_eligible_rows"`
	ProtectedCapacitySaturated bool                           `json:"protected_capacity_saturated"`
	PendingGatedDecisions      []string                       `json:"pending_gated_decisions"`
}

// ScanStatusLookupError preserves specific Slice 4 outcome sentinels while remaining
// compatible with callers checking ErrScanStatusNotFound on unscanned/non-compacted rows.
type ScanStatusLookupError struct {
	Outcome  string
	EventID  string
	TenantID string
	DeviceID string
	SeqNo    int64
	Targets  []error
}

func (e *ScanStatusLookupError) Error() string {
	switch e.Outcome {
	case interfaces.ScanStatusOutcomePendingScan:
		return fmt.Sprintf("scan status pending/interrupted for tenant=%s event=%s", e.TenantID, e.EventID)
	case interfaces.ScanStatusOutcomePrunedUnscanned:
		return fmt.Sprintf("scan status missing because source event was pruned before scan for tenant=%s event=%s", e.TenantID, e.EventID)
	case interfaces.ScanStatusOutcomeNonScannable:
		return fmt.Sprintf("scan status not applicable for non-scannable event tenant=%s event=%s", e.TenantID, e.EventID)
	case interfaces.ScanStatusOutcomeLegacyUnresolved:
		return fmt.Sprintf("scan status unavailable due to legacy unresolved sequence for tenant=%s event=%s", e.TenantID, e.EventID)
	case interfaces.ScanStatusOutcomeCompacted:
		return fmt.Sprintf("scan status compacted for tenant=%s event=%s", e.TenantID, e.EventID)
	case interfaces.ScanStatusOutcomeUnavailableOrCompacted:
		return fmt.Sprintf("scan status unavailable or compacted for tenant=%s event=%s", e.TenantID, e.EventID)
	default:
		return interfaces.ErrScanStatusNotFound.Error()
	}
}

func (e *ScanStatusLookupError) Unwrap() []error {
	return e.Targets
}

// ensureDetectionScanStatusSchemaLocked upgrades existing detection_scan_status tables to store
// stream identity and independent status transport ACK state, backfilling only proven matches.
func (s *SQLiteStorage) ensureDetectionScanStatusSchemaLocked(ctx context.Context) error {
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	alters := []struct {
		name string
		ddl  string
	}{
		{"device_id", `ALTER TABLE detection_scan_status ADD COLUMN device_id TEXT NOT NULL DEFAULT '';`},
		{"stream_generation_id", `ALTER TABLE detection_scan_status ADD COLUMN stream_generation_id TEXT NOT NULL DEFAULT '';`},
		{"source_seq_no", `ALTER TABLE detection_scan_status ADD COLUMN source_seq_no INTEGER NOT NULL DEFAULT 0 CHECK (source_seq_no >= 0);`},
		{"status_acked", `ALTER TABLE detection_scan_status ADD COLUMN status_acked INTEGER NOT NULL DEFAULT 0 CHECK (status_acked IN (0, 1));`},
		{"status_acked_at", `ALTER TABLE detection_scan_status ADD COLUMN status_acked_at DATETIME;`},
		{"transport_attempt_count", `ALTER TABLE detection_scan_status ADD COLUMN transport_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (transport_attempt_count >= 0);`},
		{"next_transport_attempt_at", `ALTER TABLE detection_scan_status ADD COLUMN next_transport_attempt_at DATETIME;`},
		{"last_transport_error", `ALTER TABLE detection_scan_status ADD COLUMN last_transport_error TEXT NOT NULL DEFAULT '';`},
		{"transport_conflict", `ALTER TABLE detection_scan_status ADD COLUMN transport_conflict INTEGER NOT NULL DEFAULT 0 CHECK (transport_conflict IN (0, 1));`},
		{"transport_conflict_reason", `ALTER TABLE detection_scan_status ADD COLUMN transport_conflict_reason TEXT NOT NULL DEFAULT '';`},
		{"transport_state", `ALTER TABLE detection_scan_status ADD COLUMN transport_state TEXT NOT NULL DEFAULT 'PENDING' CHECK (transport_state IN ('PENDING','RETRY_WAIT','RETRY_EXHAUSTED','CONFLICT','PERMANENT_OVERSIZED','PERMANENT_REJECTED','ACKED'));`},
	}
	for _, col := range alters {
		hasCol, err := s.tableHasColumnLocked(ctx, "detection_scan_status", col.name)
		if err != nil {
			return fmt.Errorf("inspect detection_scan_status.%s: %w", col.name, err)
		}
		if !hasCol {
			if _, err := s.db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add detection_scan_status.%s: %w", col.name, err)
			}
		}
	}

	if _, err := s.db.ExecContext(ctx, `
		UPDATE detection_scan_status
		SET transport_state = CASE
			WHEN status_acked = 1 THEN 'ACKED'
			WHEN COALESCE(transport_conflict, 0) != 0 THEN 'CONFLICT'
			WHEN COALESCE(transport_attempt_count, 0) >= ? THEN 'RETRY_EXHAUSTED'
			WHEN COALESCE(transport_attempt_count, 0) > 0 THEN 'RETRY_WAIT'
			ELSE 'PENDING'
		END
		WHERE transport_state = 'PENDING'
		  AND (status_acked = 1 OR COALESCE(transport_conflict, 0) != 0 OR COALESCE(transport_attempt_count, 0) > 0);
	`, maxScanStatusTransportAttempts); err != nil {
		return fmt.Errorf("backfill detection_scan_status transport_state: %w", err)
	}

	if _, err := s.db.ExecContext(ctx, `
		CREATE INDEX IF NOT EXISTS idx_detection_scan_status_stream_ack
		ON detection_scan_status(device_id, stream_generation_id, source_seq_no, status_acked);
	`); err != nil {
		return fmt.Errorf("create detection_scan_status stream ack index: %w", err)
	}

	if _, err := s.db.ExecContext(ctx, `
		CREATE INDEX IF NOT EXISTS idx_detection_scan_status_transport_state
		ON detection_scan_status(transport_state, next_transport_attempt_at, source_seq_no);
	`); err != nil {
		return fmt.Errorf("create detection_scan_status transport state index: %w", err)
	}

	return s.backfillScanStatusIdentityLocked(ctx)
}

func (s *SQLiteStorage) backfillScanStatusIdentityLocked(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("begin scan status backfill tx: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT status_id, tenant_id, source_event_id,
		       COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0)
		FROM detection_scan_status
		WHERE COALESCE(device_id, '') = ''
		   OR COALESCE(stream_generation_id, '') = ''
		   OR COALESCE(source_seq_no, 0) = 0
	`)
	if err != nil {
		return fmt.Errorf("query unattributed scan status rows: %w", err)
	}

	type missingIdentityRow struct {
		statusID      string
		tenantID      string
		sourceEventID string
		devID         string
		genID         string
		seqNo         int64
	}
	var candidates []missingIdentityRow
	for rows.Next() {
		var r missingIdentityRow
		if scanErr := rows.Scan(&r.statusID, &r.tenantID, &r.sourceEventID, &r.devID, &r.genID, &r.seqNo); scanErr != nil {
			rows.Close()
			return scanErr
		}
		candidates = append(candidates, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, c := range candidates {
		dev, gen, seq, ok, findErr := findProvenStreamIdentityTx(ctx, tx, c.tenantID, c.sourceEventID)
		if findErr != nil {
			return findErr
		}
		if !ok {
			continue
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE detection_scan_status
			SET device_id = CASE WHEN device_id = '' THEN ? ELSE device_id END,
			    stream_generation_id = CASE WHEN stream_generation_id = '' THEN ? ELSE stream_generation_id END,
			    source_seq_no = CASE WHEN source_seq_no = 0 THEN ? ELSE source_seq_no END
			WHERE status_id = ?
		`, dev, gen, seq, c.statusID); err != nil {
			return fmt.Errorf("backfill scan status stream identity (%s): %w", c.statusID, err)
		}
	}

	return tx.Commit()
}

func findProvenStreamIdentityTx(ctx context.Context, tx *sql.Tx, tenantID, sourceEventID string) (string, string, int64, bool, error) {
	if sourceEventID == "" {
		return "", "", 0, false, nil
	}

	var dev, gen string
	var seq int64
	err := tx.QueryRowContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no
		FROM detection_sequence_states
		WHERE source_event_id = ? AND (tenant_id = ? OR tenant_id = '')
		LIMIT 1
	`, sourceEventID, tenantID).Scan(&dev, &gen, &seq)
	if err == nil && dev != "" && gen != "" && seq >= 1 {
		return dev, gen, seq, true, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", "", 0, false, err
	}

	for _, tbl := range []string{"events", "dead_letter_queue"} {
		var rowPayload string
		q := fmt.Sprintf(`
			SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload
			FROM %s WHERE event_id = ? LIMIT 1
		`, tbl)
		rErr := tx.QueryRowContext(ctx, q, sourceEventID).Scan(&dev, &gen, &seq, &rowPayload)
		if rErr == nil {
			parsed := parsePayloadForLoss(rowPayload)
			if parsed.TenantID != "" && tenantID != "" && parsed.TenantID != tenantID {
				return "", "", 0, false, nil
			}
			if dev != "" && gen != "" && seq >= 1 {
				return dev, gen, seq, true, nil
			}
			return "", "", 0, false, nil
		}
		if !errors.Is(rErr, sql.ErrNoRows) {
			return "", "", 0, false, rErr
		}
	}
	return "", "", 0, false, nil
}

// AckScanStatus marks a scan status record acknowledged strictly by its own durable
// transport identity (status_id). Source event RemoveEvent MUST NEVER call or trigger this.
func (s *SQLiteStorage) AckScanStatus(ctx context.Context, statusID string) error {
	statusID = strings.TrimSpace(statusID)
	if statusID == "" {
		return interfaces.ErrScanStatusNotFound
	}
	if w := s.activeWriter(); w != nil {
		if err := w.ackScanStatusSingle(ctx, statusID); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.AckScanStatus(ctx, statusID)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("begin AckScanStatus tx: %w", err)
	}
	defer tx.Rollback()

	if err := s.ackScanStatusSingleInTx(ctx, tx, statusID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStorage) ackScanStatusSingleInTx(ctx context.Context, tx sqlQueryRunner, statusID string) error {
	var acked int
	err := tx.QueryRowContext(ctx, `
		SELECT status_acked
		FROM detection_scan_status
		WHERE status_id = ?
	`, statusID).Scan(&acked)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return interfaces.ErrScanStatusNotFound
		}
		return fmt.Errorf("lookup scan status %s for ACK: %w", statusID, err)
	}
	if acked == 1 {
		return nil
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE detection_scan_status
		SET status_acked = 1,
		    status_acked_at = COALESCE(status_acked_at, CURRENT_TIMESTAMP),
		    transport_state = 'ACKED',
		    next_transport_attempt_at = NULL,
		    last_transport_error = ''
		WHERE status_id = ? AND status_acked = 0
	`, statusID)
	if err != nil {
		return fmt.Errorf("mark scan status ACKed (%s): %w", statusID, err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		return fmt.Errorf("expected 1 scan status row marked ACKed for %s, affected=%d", statusID, aff)
	}

	if s.testFaultInjectAckStatusCommit != nil {
		if err := s.testFaultInjectAckStatusCommit(); err != nil {
			return fmt.Errorf("injected scan status ACK fault: %w", err)
		}
	}
	return nil
}

// IsScanStatusCompactable reports whether an existing scan status row has received explicit
// transport ACK on its own status_id (prerequisite for ACK-gated compaction).
func (s *SQLiteStorage) IsScanStatusCompactable(ctx context.Context, tenantID, sourceEventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return false, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	var acked int
	err := s.db.QueryRowContext(ctx, `
		SELECT status_acked
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`, tenantID, sourceEventID).Scan(&acked)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, interfaces.ErrScanStatusNotFound
		}
		return false, err
	}
	return acked == 1, nil
}

// InspectProtectedStatusRetention returns live read-only status-ACK metrics and confirms
// owner-gated compaction remains inactive until retention limits are approved.
func (s *SQLiteStorage) InspectProtectedStatusRetention(ctx context.Context) (*ProtectedStatusRetentionSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	readiness, err := s.inspectScanStatusReadinessLocked(ctx, "", s.statusRetention)
	if err != nil {
		return nil, err
	}

	return &ProtectedStatusRetentionSummary{
		PolicyConfigured:           s.statusRetention.IsCompactionEnabled(),
		Policy:                     s.statusRetention,
		CompactionActive:           s.statusRetention.IsCompactionEnabled(),
		TotalRows:                  readiness.TotalRows,
		TotalEstimatedBytes:        readiness.TotalEstimatedBytes,
		AckedRows:                  readiness.AckedRows,
		AckedEstimatedBytes:        readiness.AckedEstimatedBytes,
		UnackedRows:                readiness.UnackedRows,
		UnackedEstimatedBytes:      readiness.UnackedEstimatedBytes,
		CompleteNoFindingsRows:     readiness.ByClass.CompleteNoFindings.Rows,
		CompleteWithFindingsRows:   readiness.ByClass.CompleteWithFindings.Rows,
		PartialRows:                readiness.ByClass.Partial.Rows,
		FailedRows:                 readiness.ByClass.Failed.Rows,
		ProtectedRows:              readiness.ByClass.ProtectedTotal.Rows,
		ProtectedEstimatedBytes:    readiness.ByClass.ProtectedTotal.EstimatedBytes,
		UnattributedStreamRows:     readiness.UnattributedStreamRows,
		CompactableAckedRows:       readiness.AckedRows,
		LiveCompactionEligibleRows: 0,
		ProtectedCapacitySaturated: readiness.Pressure.Saturated,
		PendingGatedDecisions:      pendingGatedRetentionDecisions(),
	}, nil
}

// LookupScanStatus resolves the durable outcome for (tenantID, sourceEventID), explicitly
// separating existing rows, pending/interrupted scans, unscanned quota pruning, non-scannable
// events, legacy gaps, retired/compacted ambiguity, and truly never-recorded lookups.
func (s *SQLiteStorage) LookupScanStatus(ctx context.Context, tenantID, sourceEventID string) (*interfaces.ScanStatusLookup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	return s.lookupScanStatusLocked(ctx, tenantID, sourceEventID)
}

func (s *SQLiteStorage) lookupScanStatusLocked(ctx context.Context, tenantID, sourceEventID string) (*interfaces.ScanStatusLookup, error) {
	res := &interfaces.ScanStatusLookup{
		SourceEventID: sourceEventID,
		TenantID:      tenantID,
	}
	if sourceEventID == "" {
		res.Outcome = interfaces.ScanStatusOutcomeNotFound
		return res, nil
	}

	// 1. Live record in detection_scan_status.
	var statusID, devID, genID, statusStr, partialJSON, errsJSON string
	var seqNo, durMS int64
	var totalRules, evalRules, skipRules, toRules, findingsCount, ackedInt int
	var ackedAt sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT status_id, COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0),
		       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(status_acked, 0), status_acked_at
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`, tenantID, sourceEventID).Scan(
		&statusID, &devID, &genID, &seqNo,
		&statusStr, &totalRules, &evalRules, &skipRules, &toRules,
		&findingsCount, &partialJSON, &errsJSON, &durMS,
		&ackedInt, &ackedAt,
	)
	if err == nil {
		partialReasons := []string{}
		if partialJSON != "" {
			if jErr := json.Unmarshal([]byte(partialJSON), &partialReasons); jErr != nil {
				return nil, fmt.Errorf("failed to decode partial_reasons JSON: %w", jErr)
			}
		}
		errs := []string{}
		if errsJSON != "" {
			if jErr := json.Unmarshal([]byte(errsJSON), &errs); jErr != nil {
				return nil, fmt.Errorf("failed to decode errors JSON: %w", jErr)
			}
		}
		rec := &interfaces.ScanStatusRecord{
			StatusID:           statusID,
			Status:             statusStr,
			SourceEventID:      sourceEventID,
			TenantID:           tenantID,
			DeviceID:           devID,
			StreamGenerationID: genID,
			SeqNo:              seqNo,
			TotalRules:         totalRules,
			RulesEvaluated:     evalRules,
			RulesSkipped:       skipRules,
			RulesTimedOut:      toRules,
			FindingsCount:      findingsCount,
			PartialReasons:     partialReasons,
			DurationMS:         durMS,
			Errors:             errs,
			StatusAcked:        ackedInt == 1,
			StatusAckedAt:      ackedAt.String,
		}
		res.Outcome = interfaces.ScanStatusOutcomeFound
		res.Record = rec
		res.StatusID = statusID
		res.DeviceID = devID
		res.StreamGenerationID = genID
		res.SeqNo = seqNo
		res.StatusAcked = (ackedInt == 1)
		return res, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("failed to query scan status: %w", err)
	}

	// 2. Check active/out-of-prefix per-sequence disposition ledger (tenant-isolated).
	var ledgerDev, ledgerGen, ledgerDisp, ledgerScanStatus string
	var ledgerSeq int64
	lErr := s.db.QueryRowContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no, disposition, scan_status
		FROM detection_sequence_states
		WHERE source_event_id = ? AND (tenant_id = ? OR tenant_id = '')
		LIMIT 1
	`, sourceEventID, tenantID).Scan(&ledgerDev, &ledgerGen, &ledgerSeq, &ledgerDisp, &ledgerScanStatus)
	if lErr == nil {
		res.DeviceID = ledgerDev
		res.StreamGenerationID = ledgerGen
		res.SeqNo = ledgerSeq
		switch ledgerDisp {
		case SequenceDispositionPendingScan:
			res.Outcome = interfaces.ScanStatusOutcomePendingScan
		case SequenceDispositionPrunedUnscanned:
			res.Outcome = interfaces.ScanStatusOutcomePrunedUnscanned
		case SequenceDispositionNonScannable:
			res.Outcome = interfaces.ScanStatusOutcomeNonScannable
		case SequenceDispositionLegacyUnresolved:
			res.Outcome = interfaces.ScanStatusOutcomeLegacyUnresolved
		case SequenceDispositionScanned:
			if ledgerScanStatus != "" {
				res.Outcome = interfaces.ScanStatusOutcomeCompacted
				res.CompactedStatus = ledgerScanStatus
			} else {
				res.Outcome = interfaces.ScanStatusOutcomeUnavailableOrCompacted
			}
		default:
			res.Outcome = interfaces.ScanStatusOutcomeUnavailableOrCompacted
		}
		return res, nil
	}
	if !errors.Is(lErr, sql.ErrNoRows) {
		return nil, fmt.Errorf("query sequence ledger during scan status lookup: %w", lErr)
	}

	// 3. Check raw committed events or DLQ rows (covers pre-ledger or post-watermark retained events).
	for _, tbl := range []string{"events", "dead_letter_queue"} {
		var rowDev, rowGen, rowPayload string
		var rowSeq int64
		q := fmt.Sprintf(`
			SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload
			FROM %s WHERE event_id = ? LIMIT 1
		`, tbl)
		rErr := s.db.QueryRowContext(ctx, q, sourceEventID).Scan(&rowDev, &rowGen, &rowSeq, &rowPayload)
		if rErr == nil {
			parsed := parsePayloadForLoss(rowPayload)
			if parsed.TenantID != "" && parsed.TenantID != tenantID {
				// Do not leak cross-tenant event existence.
				break
			}
			res.DeviceID = rowDev
			res.StreamGenerationID = rowGen
			res.SeqNo = rowSeq
			if parsed.Category != "" && !events.IsLocallyScannableCategory(parsed.Category) {
				res.Outcome = interfaces.ScanStatusOutcomeNonScannable
				return res, nil
			}
			res.Outcome = interfaces.ScanStatusOutcomePendingScan
			return res, nil
		}
		if !errors.Is(rErr, sql.ErrNoRows) {
			return nil, fmt.Errorf("query %s during scan status lookup: %w", tbl, rErr)
		}
	}

	// 4. Absent locally: distinguish true NOT_FOUND (zero prior retirement/gaps) vs indeterminate
	//    UNAVAILABLE_OR_COMPACTED whenever sequence retirement or gaps occurred without retained row history.
	var prunedTotal, nonScannableTotal, gapCount int64
	if err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(pruned_unscanned_total), 0),
		       COALESCE(SUM(non_scannable_total), 0)
		FROM detection_status_watermarks
	`).Scan(&prunedTotal, &nonScannableTotal); err != nil {
		return nil, fmt.Errorf("query watermark totals during scan status lookup: %w", err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_sequence_gaps`).Scan(&gapCount); err != nil {
		return nil, fmt.Errorf("query sequence gaps during scan status lookup: %w", err)
	}
	if prunedTotal > 0 || nonScannableTotal > 0 || gapCount > 0 {
		res.Outcome = interfaces.ScanStatusOutcomeUnavailableOrCompacted
		return res, nil
	}

	res.Outcome = interfaces.ScanStatusOutcomeNotFound
	return res, nil
}

func scanStatusErrorFromLookup(lookup *interfaces.ScanStatusLookup) error {
	if lookup == nil {
		return interfaces.ErrScanStatusNotFound
	}
	switch lookup.Outcome {
	case interfaces.ScanStatusOutcomePendingScan:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets: []error{
				interfaces.ErrScanStatusMissingOrInterrupted,
				interfaces.ErrScanStatusPendingScan,
				interfaces.ErrScanStatusNotFound,
			},
		}
	case interfaces.ScanStatusOutcomePrunedUnscanned:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets: []error{
				interfaces.ErrScanStatusMissingOrInterrupted,
				interfaces.ErrScanStatusPrunedUnscanned,
				interfaces.ErrScanStatusNotFound,
			},
		}
	case interfaces.ScanStatusOutcomeNonScannable:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets: []error{
				interfaces.ErrScanStatusNonScannable,
				interfaces.ErrScanStatusNotFound,
			},
		}
	case interfaces.ScanStatusOutcomeLegacyUnresolved:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets: []error{
				interfaces.ErrScanStatusMissingOrInterrupted,
				interfaces.ErrScanStatusLegacyUnresolved,
				interfaces.ErrScanStatusNotFound,
			},
		}
	case interfaces.ScanStatusOutcomeCompacted:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets:  []error{interfaces.ErrScanStatusCompacted},
		}
	case interfaces.ScanStatusOutcomeUnavailableOrCompacted:
		return &ScanStatusLookupError{
			Outcome:  lookup.Outcome,
			EventID:  lookup.SourceEventID,
			TenantID: lookup.TenantID,
			DeviceID: lookup.DeviceID,
			SeqNo:    lookup.SeqNo,
			Targets:  []error{interfaces.ErrScanStatusUnavailableOrCompacted},
		}
	default:
		return interfaces.ErrScanStatusNotFound
	}
}

const (
	// maxScanStatusTransportAttempts bounds repeated transient retries before halting automatic
	// polling into RETRY_EXHAUSTED without deleting durable evidence (~11.4h across 19 exponential
	// waits without Retry-After, or up to 19 * maxRetryAfterSeconds (86,400s/attempt) if HTTP 429 Retry-After overrides).
	maxScanStatusTransportAttempts = 20
	// maxOversizedQuarantinePasses bounds how many consecutive all-oversized LIMIT pages one
	// GetPendingScanStatuses call will quarantine to PERMANENT_OVERSIZED in a single poll tick.
	maxOversizedQuarantinePasses = 1000
)

// GetPendingScanStatuses retrieves a bounded batch of unacknowledged, non-terminal
// stream-attributed scan statuses whose retry deadline has elapsed. Existing DB rows that exceed
// canonical payload bounds are transitioned to PERMANENT_OVERSIZED rather than retried endlessly.
func (s *SQLiteStorage) GetPendingScanStatuses(ctx context.Context, limit int) ([]*events.DurableScanStatus, error) {
	if limit <= 0 {
		limit = 50
	} else if limit > 100 {
		limit = 100
	}

	type oversizedRow struct {
		statusID string
		tenantID string
		reason   string
	}

	var out []*events.DurableScanStatus
	for pass := 0; pass < maxOversizedQuarantinePasses; pass++ {
		out = nil
		var oversized []oversizedRow

		s.mu.Lock()
		if s.db == nil {
			s.mu.Unlock()
			return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
		}
		nowStr := s.getClock().UTC().Format("2006-01-02 15:04:05")

		rows, err := s.db.QueryContext(ctx, `
			SELECT status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
			       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			       findings_count, partial_reasons, errors, duration_ms
			FROM detection_scan_status
			WHERE status_acked = 0
			  AND transport_conflict = 0
			  AND transport_state IN ('PENDING', 'RETRY_WAIT')
			  AND device_id != ''
			  AND stream_generation_id != ''
			  AND source_seq_no >= 1
			  AND (next_transport_attempt_at IS NULL OR datetime(next_transport_attempt_at) <= datetime(?))
			ORDER BY source_seq_no ASC, created_at ASC, status_id ASC
			LIMIT ?
		`, nowStr, limit)
		if err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("query pending scan statuses: %w", err)
		}

		for rows.Next() {
			var st events.DurableScanStatus
			var partialJSON, errsJSON string
			if scanErr := rows.Scan(
				&st.StatusID, &st.TenantID, &st.DeviceID, &st.StreamGenerationID, &st.SourceEventID, &st.SourceSeqNo,
				&st.ScanStatus, &st.TotalRules, &st.RulesEvaluated, &st.RulesSkipped, &st.RulesTimedOut,
				&st.FindingsCount, &partialJSON, &errsJSON, &st.DurationMS,
			); scanErr != nil {
				rows.Close()
				s.mu.Unlock()
				return nil, fmt.Errorf("scan pending scan status: %w", scanErr)
			}
			if partialJSON != "" {
				if jErr := json.Unmarshal([]byte(partialJSON), &st.PartialReasons); jErr != nil {
					rows.Close()
					s.mu.Unlock()
					return nil, fmt.Errorf("decode scan status partial_reasons: %w", jErr)
				}
			}
			if errsJSON != "" {
				if jErr := json.Unmarshal([]byte(errsJSON), &st.Errors); jErr != nil {
					rows.Close()
					s.mu.Unlock()
					return nil, fmt.Errorf("decode scan status errors: %w", jErr)
				}
			}
			st.Normalize()
			if bErr := st.CheckBounds(); bErr != nil {
				oversized = append(oversized, oversizedRow{
					statusID: st.StatusID,
					tenantID: st.TenantID,
					reason:   clampErrorString("PERMANENT_OVERSIZED: " + bErr.Error()),
				})
				continue
			}
			out = append(out, &st)
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			s.mu.Unlock()
			return nil, rErr
		}
		rows.Close()

		if len(oversized) > 0 {
			if w := s.activeWriter(); w != nil {
				// Release s.mu before dispatching writes to writerLoop so writerLoop never contends with s.mu.
				s.mu.Unlock()
				for _, ov := range oversized {
					if qErr := w.markScanStatusTransportPermanentFailure(ctx, ov.tenantID, ov.statusID, "", interfaces.ScanStatusTransportStatePermanentOversized, ov.reason); qErr != nil {
						return nil, fmt.Errorf("mark oversized scan status %s: %w", ov.statusID, qErr)
					}
				}
			} else {
				tx, txErr := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
				if txErr != nil {
					s.mu.Unlock()
					return nil, fmt.Errorf("begin oversized quarantine tx: %w", txErr)
				}
				for _, ov := range oversized {
					if _, upErr := tx.ExecContext(ctx, `
						UPDATE detection_scan_status
						SET transport_state = 'PERMANENT_OVERSIZED',
						    next_transport_attempt_at = NULL,
						    last_transport_error = ?
						WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
					`, ov.reason, ov.statusID, ov.tenantID); upErr != nil {
						_ = tx.Rollback()
						s.mu.Unlock()
						return nil, fmt.Errorf("mark oversized scan status %s: %w", ov.statusID, upErr)
					}
				}
				if cErr := tx.Commit(); cErr != nil {
					s.mu.Unlock()
					return nil, fmt.Errorf("commit oversized quarantine tx: %w", cErr)
				}
				s.mu.Unlock()
			}
		} else {
			s.mu.Unlock()
		}

		if len(out) > 0 || len(oversized) == 0 {
			break
		}
	}
	return out, nil
}

func clampErrorString(msg string) string {
	if len(msg) > 512 {
		return msg[:512]
	}
	return msg
}

type scanStatusTransportState struct {
	payloadSHA     string
	acked          bool
	conflicted     bool
	attemptCount   int
	transportState string
}

// loadScanStatusTransportStateTx inspects the current durable row inside a serializable tx
// and recomputes its canonical PayloadSHA256 so stale in-flight HTTP outcomes never overwrite newer mutations.
func loadScanStatusTransportStateTx(ctx context.Context, tx sqlQueryRunner, statusID, tenantID, deviceID string) (*scanStatusTransportState, bool, error) {
	return loadScanStatusTransportStateWithStmt(ctx, tx, statusID, tenantID, deviceID, nil)
}

func loadScanStatusTransportStateWithStmt(ctx context.Context, tx sqlQueryRunner, statusID, tenantID, deviceID string, stmt *sql.Stmt) (*scanStatusTransportState, bool, error) {
	var row *sql.Row
	if stmt != nil {
		if deviceID != "" {
			row = stmt.QueryRowContext(ctx, statusID, tenantID, deviceID)
		} else {
			row = stmt.QueryRowContext(ctx, statusID, tenantID)
		}
	} else {
		query := `
			SELECT status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
			       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			       findings_count, partial_reasons, errors, duration_ms,
			       COALESCE(status_acked, 0), COALESCE(transport_conflict, 0), COALESCE(transport_attempt_count, 0),
			       COALESCE(transport_state, 'PENDING')
			FROM detection_scan_status
			WHERE status_id = ? AND tenant_id = ?`
		args := []interface{}{statusID, tenantID}
		if deviceID != "" {
			query += ` AND device_id = ?`
			args = append(args, deviceID)
		}
		row = tx.QueryRowContext(ctx, query, args...)
	}

	var cur events.DurableScanStatus
	var partialJSON, errsJSON string
	var ackedInt, conflictInt, attemptCount int
	var transportState string
	err := row.Scan(
		&cur.StatusID, &cur.TenantID, &cur.DeviceID, &cur.StreamGenerationID, &cur.SourceEventID, &cur.SourceSeqNo,
		&cur.ScanStatus, &cur.TotalRules, &cur.RulesEvaluated, &cur.RulesSkipped, &cur.RulesTimedOut,
		&cur.FindingsCount, &partialJSON, &errsJSON, &cur.DurationMS,
		&ackedInt, &conflictInt, &attemptCount, &transportState,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect scan status %s: %w", statusID, err)
	}
	if partialJSON != "" {
		if jErr := json.Unmarshal([]byte(partialJSON), &cur.PartialReasons); jErr != nil {
			return nil, false, fmt.Errorf("decode scan status partial_reasons (%s): %w", statusID, jErr)
		}
	}
	if errsJSON != "" {
		if jErr := json.Unmarshal([]byte(errsJSON), &cur.Errors); jErr != nil {
			return nil, false, fmt.Errorf("decode scan status errors (%s): %w", statusID, jErr)
		}
	}
	curSHA, shaErr := cur.PayloadSHA256()
	if shaErr != nil {
		return nil, false, shaErr
	}
	return &scanStatusTransportState{
		payloadSHA:     curSHA,
		acked:          ackedInt == 1,
		conflicted:     conflictInt != 0,
		attemptCount:   attemptCount,
		transportState: transportState,
	}, true, nil
}

func isTerminalTransportState(state string) bool {
	switch state {
	case interfaces.ScanStatusTransportStateAcked,
		interfaces.ScanStatusTransportStateConflict,
		interfaces.ScanStatusTransportStateRetryExhausted,
		interfaces.ScanStatusTransportStatePermanentOversized,
		interfaces.ScanStatusTransportStatePermanentRejected:
		return true
	default:
		return false
	}
}

// AckScanStatusBatch atomically marks verified scan statuses as ACKed ONLY when tenant_id,
// device_id, status_id, and canonical PayloadSHA256 still match the current stored record.
func (s *SQLiteStorage) AckScanStatusBatch(ctx context.Context, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget) error {
	if len(acked) == 0 {
		return nil
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return fmt.Errorf("tenant_id and device_id are required for ACK batch")
	}
	if w := s.activeWriter(); w != nil {
		if err := w.ackScanStatusBatch(ctx, tenantID, deviceID, acked); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.AckScanStatusBatch(ctx, tenantID, deviceID, acked)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("begin AckScanStatusBatch tx: %w", err)
	}
	defer tx.Rollback()

	if err := s.ackScanStatusBatchInTx(ctx, tx, tenantID, deviceID, acked); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStorage) ackScanStatusBatchInTx(ctx context.Context, tx sqlQueryRunner, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget) error {
	return s.ackScanStatusBatchFastOn(ctx, tx, tenantID, deviceID, acked, nil, nil)
}

func (s *SQLiteStorage) ackScanStatusBatchFastOn(ctx context.Context, tx sqlQueryRunner, tenantID, deviceID string, acked []interfaces.ScanStatusAckTarget, loadStmt, ackStmt *sql.Stmt) error {
	if len(acked) == 0 {
		return nil
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return fmt.Errorf("tenant_id and device_id are required for ACK batch")
	}
	for _, target := range acked {
		sid := strings.TrimSpace(target.StatusID)
		if sid == "" {
			continue
		}

		// Strict isolation: never ACK unknown IDs, cross-tenant/device rows, or mutated payloads.
		state, found, qErr := loadScanStatusTransportStateWithStmt(ctx, tx, sid, tenantID, deviceID, loadStmt)
		if qErr != nil {
			return qErr
		}
		if !found || state.conflicted || state.acked || state.transportState == interfaces.ScanStatusTransportStateConflict {
			continue
		}
		if target.PayloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, target.PayloadSHA256) {
			// Concurrent mutation occurred after sending: never ACK mutated payload from stale receipt.
			continue
		}

		var err error
		if ackStmt != nil {
			_, err = ackStmt.ExecContext(ctx, sid, tenantID, deviceID)
		} else {
			_, err = tx.ExecContext(ctx, `
				UPDATE detection_scan_status
				SET status_acked = 1,
				    status_acked_at = COALESCE(status_acked_at, CURRENT_TIMESTAMP),
				    transport_state = 'ACKED',
				    next_transport_attempt_at = NULL,
				    last_transport_error = ''
				WHERE status_id = ? AND tenant_id = ? AND device_id = ? AND status_acked = 0
			`, sid, tenantID, deviceID)
		}
		if err != nil {
			return fmt.Errorf("mark scan status ACKed (%s): %w", sid, err)
		}
	}

	if s.testFaultInjectAckStatusCommit != nil {
		if err := s.testFaultInjectAckStatusCommit(); err != nil {
			return fmt.Errorf("injected scan status ACK fault: %w", err)
		}
	}
	return nil
}

// MarkScanStatusTransportFailed persists bounded exponential retry state on transient delivery
// failure only when current payload digest still matches the transmitted payload, halting auto-retries
// at maxScanStatusTransportAttempts via RETRY_EXHAUSTED without deleting durable evidence.
func (s *SQLiteStorage) MarkScanStatusTransportFailed(ctx context.Context, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) error {
	if len(targets) == 0 {
		return nil
	}
	if w := s.activeWriter(); w != nil {
		if err := w.markScanStatusTransportFailed(ctx, tenantID, targets, retryAfter, sendErr); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.MarkScanStatusTransportFailed(ctx, tenantID, targets, retryAfter, sendErr)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := s.markScanStatusTransportFailedInTx(ctx, tx, s.getClock().UTC(), tenantID, targets, retryAfter, sendErr); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStorage) markScanStatusTransportFailedInTx(ctx context.Context, tx sqlQueryRunner, now time.Time, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error) error {
	return s.markScanStatusTransportFailedFastOn(ctx, tx, now, tenantID, targets, retryAfter, sendErr, nil, nil)
}

func (s *SQLiteStorage) markScanStatusTransportFailedFastOn(ctx context.Context, tx sqlQueryRunner, now time.Time, tenantID string, targets []interfaces.ScanStatusAckTarget, retryAfter int, sendErr error, loadStmt, failStmt *sql.Stmt) error {
	errMsg := ""
	if sendErr != nil {
		errMsg = clampErrorString(sendErr.Error())
	}

	for _, target := range targets {
		sid := strings.TrimSpace(target.StatusID)
		if sid == "" {
			continue
		}
		state, found, qErr := loadScanStatusTransportStateWithStmt(ctx, tx, sid, tenantID, "", loadStmt)
		if qErr != nil {
			return qErr
		}
		if !found || state.acked || state.conflicted || isTerminalTransportState(state.transportState) {
			continue
		}
		if target.PayloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, target.PayloadSHA256) {
			// Concurrent mutation superseded the failed transmission; preserve fresh retry state.
			continue
		}

		attemptCount := state.attemptCount + 1
		if attemptCount < 0 {
			attemptCount = 1
		}
		if attemptCount >= maxScanStatusTransportAttempts {
			exhaustMsg := clampErrorString(fmt.Sprintf("RETRY_EXHAUSTED after %d attempts: %s", attemptCount, errMsg))
			if _, err := tx.ExecContext(ctx, `
				UPDATE detection_scan_status
				SET transport_attempt_count = ?,
				    next_transport_attempt_at = NULL,
				    transport_state = 'RETRY_EXHAUSTED',
				    last_transport_error = ?
				WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
			`, attemptCount, exhaustMsg, sid, tenantID); err != nil {
				return err
			}
			continue
		}

		var backoff int64
		if retryAfter > 0 {
			if retryAfter > maxRetryAfterSeconds {
				retryAfter = maxRetryAfterSeconds
			}
			backoff = int64(retryAfter)
		} else if attemptCount >= 10 {
			backoff = maxBackoffSeconds
		} else {
			backoff = int64(5 * (1 << attemptCount))
			if backoff > maxBackoffSeconds {
				backoff = maxBackoffSeconds
			}
		}
		jitter := time.Duration(now.UnixNano()%10) * time.Second
		if retryAfter > 0 {
			jitter = 0
		}
		nextAt := now.Add(time.Duration(backoff)*time.Second + jitter).UTC().Format("2006-01-02 15:04:05")

		var err error
		if failStmt != nil {
			_, err = failStmt.ExecContext(ctx, attemptCount, nextAt, errMsg, sid, tenantID)
		} else {
			_, err = tx.ExecContext(ctx, `
				UPDATE detection_scan_status
				SET transport_attempt_count = ?,
				    next_transport_attempt_at = ?,
				    transport_state = 'RETRY_WAIT',
				    last_transport_error = ?
				WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
			`, attemptCount, nextAt, errMsg, sid, tenantID)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// MarkScanStatusTransportConflict records a permanent central conflict on status_id only when
// its current payload digest still matches the conflicted payload, keeping status_acked = 0 strictly intact.
func (s *SQLiteStorage) MarkScanStatusTransportConflict(ctx context.Context, tenantID, statusID, payloadSHA256, reason string) error {
	statusID = strings.TrimSpace(statusID)
	if statusID == "" {
		return nil
	}
	reason = clampErrorString(reason)
	if w := s.activeWriter(); w != nil {
		if err := w.markScanStatusTransportConflict(ctx, tenantID, statusID, payloadSHA256, reason); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.MarkScanStatusTransportConflict(ctx, tenantID, statusID, payloadSHA256, reason)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := s.markScanStatusTransportConflictInTx(ctx, tx, tenantID, statusID, payloadSHA256, reason); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStorage) markScanStatusTransportConflictInTx(ctx context.Context, tx sqlQueryRunner, tenantID, statusID, payloadSHA256, reason string) error {
	reason = clampErrorString(reason)
	state, found, qErr := loadScanStatusTransportStateTx(ctx, tx, statusID, tenantID, "")
	if qErr != nil {
		return qErr
	}
	if !found || state.acked {
		return nil
	}
	if payloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, payloadSHA256) {
		// Stale conflict response from prior payload version must not quarantine a newer local mutation.
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE detection_scan_status
		SET transport_conflict = 1,
		    transport_conflict_reason = ?,
		    transport_state = 'CONFLICT',
		    next_transport_attempt_at = NULL,
		    last_transport_error = ?
		WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
	`, reason, reason, statusID, tenantID); err != nil {
		return err
	}
	return nil
}

// MarkScanStatusTransportPermanentFailure moves an un-transportable local status row (such as
// PERMANENT_OVERSIZED or PERMANENT_REJECTED) out of the active retry loop without deleting or
// silently truncating durable local evidence, guarded by PayloadSHA256 against concurrent mutations.
func (s *SQLiteStorage) MarkScanStatusTransportPermanentFailure(ctx context.Context, tenantID, statusID, payloadSHA256, terminalState, reason string) error {
	statusID = strings.TrimSpace(statusID)
	if statusID == "" {
		return nil
	}
	if terminalState != interfaces.ScanStatusTransportStatePermanentOversized &&
		terminalState != interfaces.ScanStatusTransportStatePermanentRejected {
		return fmt.Errorf("invalid permanent failure transport_state %q", terminalState)
	}
	reason = clampErrorString(terminalState + ": " + reason)
	if w := s.activeWriter(); w != nil {
		if err := w.markScanStatusTransportPermanentFailure(ctx, tenantID, statusID, payloadSHA256, terminalState, reason); !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.MarkScanStatusTransportPermanentFailure(ctx, tenantID, statusID, payloadSHA256, terminalState, reason)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := s.markScanStatusTransportPermanentFailureInTx(ctx, tx, tenantID, statusID, payloadSHA256, terminalState, reason); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStorage) markScanStatusTransportPermanentFailureInTx(ctx context.Context, tx sqlQueryRunner, tenantID, statusID, payloadSHA256, terminalState, reason string) error {
	state, found, qErr := loadScanStatusTransportStateTx(ctx, tx, statusID, tenantID, "")
	if qErr != nil {
		return qErr
	}
	if !found || state.acked {
		return nil
	}
	if payloadSHA256 != "" && !strings.EqualFold(state.payloadSHA, payloadSHA256) {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE detection_scan_status
		SET transport_state = ?,
		    next_transport_attempt_at = NULL,
		    last_transport_error = ?
		WHERE status_id = ? AND tenant_id = ? AND status_acked = 0
	`, terminalState, reason, statusID, tenantID); err != nil {
		return err
	}
	return nil
}

// InspectScanStatusTransportLifecycle exposes read-only counts across every transport state plus
// recent blocked/retryable failure diagnostics for operator remediation visibility.
func (s *SQLiteStorage) InspectScanStatusTransportLifecycle(ctx context.Context, sampleLimit int) (*interfaces.ScanStatusTransportLifecycleSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	if sampleLimit <= 0 || sampleLimit > 100 {
		sampleLimit = 25
	}

	sum := &interfaces.ScanStatusTransportLifecycleSummary{
		MaxAutoRetryAttempts: maxScanStatusTransportAttempts,
	}

	countRows, err := s.db.QueryContext(ctx, `
		SELECT COALESCE(transport_state, 'PENDING'), COUNT(*)
		FROM detection_scan_status
		GROUP BY COALESCE(transport_state, 'PENDING')
	`)
	if err != nil {
		return nil, fmt.Errorf("inspect scan status transport state counts: %w", err)
	}
	for countRows.Next() {
		var st string
		var cnt int64
		if sErr := countRows.Scan(&st, &cnt); sErr != nil {
			countRows.Close()
			return nil, sErr
		}
		switch st {
		case interfaces.ScanStatusTransportStatePending:
			sum.PendingRows += cnt
		case interfaces.ScanStatusTransportStateRetryWait:
			sum.RetryWaitRows += cnt
		case interfaces.ScanStatusTransportStateRetryExhausted:
			sum.RetryExhaustedRows += cnt
		case interfaces.ScanStatusTransportStateConflict:
			sum.ConflictRows += cnt
		case interfaces.ScanStatusTransportStatePermanentOversized:
			sum.PermanentOversizedRows += cnt
		case interfaces.ScanStatusTransportStatePermanentRejected:
			sum.PermanentRejectedRows += cnt
		case interfaces.ScanStatusTransportStateAcked:
			sum.AckedRows += cnt
		}
	}
	if rErr := countRows.Err(); rErr != nil {
		countRows.Close()
		return nil, rErr
	}
	countRows.Close()

	sampleRows, err := s.db.QueryContext(ctx, `
		SELECT status_id, tenant_id, COALESCE(device_id, ''), source_event_id,
		       COALESCE(transport_state, 'PENDING'), COALESCE(transport_attempt_count, 0),
		       COALESCE(next_transport_attempt_at, ''), COALESCE(last_transport_error, ''),
		       COALESCE(transport_conflict_reason, '')
		FROM detection_scan_status
		WHERE status_acked = 0
		  AND COALESCE(transport_state, 'PENDING') != 'ACKED'
		ORDER BY source_seq_no ASC, status_id ASC
		LIMIT ?
	`, sampleLimit)
	if err != nil {
		return nil, fmt.Errorf("query scan status transport lifecycle samples: %w", err)
	}
	defer sampleRows.Close()

	for sampleRows.Next() {
		var item interfaces.ScanStatusTransportLifecycleItem
		if sErr := sampleRows.Scan(
			&item.StatusID, &item.TenantID, &item.DeviceID, &item.SourceEventID,
			&item.TransportState, &item.AttemptCount, &item.NextAttemptAt,
			&item.LastError, &item.ConflictReason,
		); sErr != nil {
			return nil, sErr
		}
		sum.Samples = append(sum.Samples, item)
	}
	return sum, sampleRows.Err()
}

// RecoverScanStatusesForRetry explicitly resets operator-selected failed or remediated statuses
// back to PENDING (zeroing retry backoff and conflict markers) while never modifying ACKed rows
// or deleting durable scan evidence. If targetStates is empty, defaults to [RETRY_EXHAUSTED].
func (s *SQLiteStorage) RecoverScanStatusesForRetry(ctx context.Context, tenantID string, targetStates, statusIDs []string) (int64, error) {
	if strings.TrimSpace(tenantID) == "" {
		return 0, fmt.Errorf("tenant_id is required for transport recovery")
	}
	if len(targetStates) == 0 {
		targetStates = []string{interfaces.ScanStatusTransportStateRetryExhausted}
	}
	for _, ts := range targetStates {
		switch ts {
		case interfaces.ScanStatusTransportStateRetryExhausted,
			interfaces.ScanStatusTransportStateRetryWait,
			interfaces.ScanStatusTransportStateConflict,
			interfaces.ScanStatusTransportStatePermanentOversized,
			interfaces.ScanStatusTransportStatePermanentRejected:
		default:
			return 0, fmt.Errorf("invalid recovery target state %q", ts)
		}
	}

	if w := s.activeWriter(); w != nil {
		n, err := w.recoverScanStatusesForRetry(ctx, tenantID, targetStates, statusIDs)
		if !w.shouldFallbackOnRollback(err) {
			return n, err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RecoverScanStatusesForRetry(ctx, tenantID, targetStates, statusIDs)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return 0, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	return recoverScanStatusesForRetryOn(ctx, s.db, tenantID, targetStates, statusIDs)
}

func recoverScanStatusesForRetryOn(ctx context.Context, execer interface {
	ExecContext(context.Context, string, ...interface{}) (sql.Result, error)
}, tenantID string, targetStates, statusIDs []string) (int64, error) {
	statePlaceholders := make([]string, len(targetStates))
	args := []interface{}{tenantID}
	for i, ts := range targetStates {
		statePlaceholders[i] = "?"
		args = append(args, ts)
	}
	query := fmt.Sprintf(`
		UPDATE detection_scan_status
		SET transport_state = 'PENDING',
		    transport_attempt_count = 0,
		    next_transport_attempt_at = NULL,
		    last_transport_error = '',
		    transport_conflict = 0,
		    transport_conflict_reason = ''
		WHERE tenant_id = ?
		  AND status_acked = 0
		  AND COALESCE(transport_state, 'PENDING') IN (%s)`, strings.Join(statePlaceholders, ","))

	if len(statusIDs) > 0 {
		idPlaceholders := make([]string, len(statusIDs))
		for i, sid := range statusIDs {
			idPlaceholders[i] = "?"
			args = append(args, strings.TrimSpace(sid))
		}
		query += fmt.Sprintf(` AND status_id IN (%s)`, strings.Join(idPlaceholders, ","))
	}

	res, err := execer.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("recover scan statuses for retry: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("recover scan statuses rows affected: %w", err)
	}
	log.Printf("[ScanStatus Recovery] tenant=%s target_states=%v status_ids=%v recovered_rows=%d",
		tenantID, targetStates, statusIDs, affected)
	return affected, nil
}

// CompactAckedCleanScanStatuses deletes strictly acknowledged, clean (COMPLETE_NO_FINDINGS)
// scan-status rows beyond keepRecent most-recent rows. It NEVER deletes unACKed, PENDING,
// RETRY_WAIT, CONFLICT, FAILED, PARTIAL, or COMPLETE_WITH_FINDINGS rows, and is a no-op
// unless keepRecent > 0 and maxDelete > 0.
func (s *SQLiteStorage) CompactAckedCleanScanStatuses(ctx context.Context, keepRecent, maxDelete int) (int64, error) {
	if keepRecent <= 0 || maxDelete <= 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return 0, errors.New("sqlite db is nil")
	}
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM detection_scan_status
		WHERE status_id IN (
			SELECT status_id FROM detection_scan_status
			WHERE status_acked = 1
			  AND transport_state = 'ACKED'
			  AND scan_status = 'COMPLETE_NO_FINDINGS'
			ORDER BY created_at DESC, status_id DESC
			LIMIT ? OFFSET ?
		)`, maxDelete, keepRecent)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
