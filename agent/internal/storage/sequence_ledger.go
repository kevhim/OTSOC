package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

const (
	SequenceDispositionPendingScan      = "PENDING_SCAN"
	SequenceDispositionScanned          = "SCANNED"
	SequenceDispositionPrunedUnscanned  = "PRUNED_UNSCANNED"
	SequenceDispositionNonScannable     = "NON_SCANNABLE"
	SequenceDispositionLegacyUnresolved = "LEGACY_UNRESOLVED"
)

const sequenceLedgerSchemaSQL = `
CREATE TABLE IF NOT EXISTS detection_status_watermarks (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
    contiguous_prefix_seq INTEGER NOT NULL DEFAULT 0 CHECK (contiguous_prefix_seq >= 0),
    scanned_total INTEGER NOT NULL DEFAULT 0 CHECK (scanned_total >= 0),
    pruned_unscanned_total INTEGER NOT NULL DEFAULT 0 CHECK (pruned_unscanned_total >= 0),
    non_scannable_total INTEGER NOT NULL DEFAULT 0 CHECK (non_scannable_total >= 0),
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, stream_generation_id)
);

CREATE TABLE IF NOT EXISTS detection_sequence_states (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
    seq_no INTEGER NOT NULL CHECK (seq_no >= 1),
    tenant_id TEXT NOT NULL,
    source_event_id TEXT NOT NULL CHECK (
        disposition = 'LEGACY_UNRESOLVED' OR source_event_id != ''
    ),
    disposition TEXT NOT NULL CHECK (disposition IN (
        'PENDING_SCAN',
        'SCANNED',
        'PRUNED_UNSCANNED',
        'NON_SCANNABLE',
        'LEGACY_UNRESOLVED'
    )),
    scan_status TEXT NOT NULL DEFAULT '' CHECK (
        scan_status = '' OR scan_status IN (
            'COMPLETE_NO_FINDINGS',
            'COMPLETE_WITH_FINDINGS',
            'PARTIAL_SCAN_BUDGET_EXCEEDED',
            'PARTIAL_SCAN_RULE_TIMEOUT',
            'FAILED'
        )
    ),
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (disposition != 'SCANNED' OR scan_status != ''),
    PRIMARY KEY (device_id, stream_generation_id, seq_no)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_detection_sequence_states_event
    ON detection_sequence_states(source_event_id);

CREATE TABLE IF NOT EXISTS detection_sequence_gaps (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
    seq_start INTEGER NOT NULL CHECK (seq_start >= 1),
    seq_end INTEGER NOT NULL CHECK (seq_end >= seq_start),
    disposition TEXT NOT NULL DEFAULT 'LEGACY_UNRESOLVED' CHECK (disposition = 'LEGACY_UNRESOLVED'),
    gap_reason TEXT NOT NULL DEFAULT 'migration_missing_historical_sequence',
    detected_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, stream_generation_id, seq_start)
);

CREATE TABLE IF NOT EXISTS detection_sequence_ranges (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
    start_seq INTEGER NOT NULL CHECK (start_seq >= 1),
    end_seq INTEGER NOT NULL CHECK (end_seq >= start_seq),
    tenant_id TEXT NOT NULL CHECK (tenant_id != ''),
    disposition TEXT NOT NULL CHECK (disposition IN (
        'PENDING_SCAN',
        'SCANNED',
        'PRUNED_UNSCANNED',
        'NON_SCANNABLE',
        'LEGACY_UNRESOLVED'
    )),
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, stream_generation_id, start_seq)
);

CREATE TABLE IF NOT EXISTS detection_sequence_identities (
    device_id TEXT NOT NULL CHECK (device_id != ''),
    stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
    seq_no INTEGER NOT NULL CHECK (seq_no >= 1),
    source_event_id TEXT NOT NULL CHECK (source_event_id != ''),
    PRIMARY KEY (device_id, stream_generation_id, seq_no)
) WITHOUT ROWID;
`

// SequenceLedgerBounds configures optional owner-controlled bounds for out-of-prefix
// ledger retention and exceptional records. Zero values remain unimplemented pending approval.
type SequenceLedgerBounds struct {
	MaxPendingPrefixWindow        int `json:"max_pending_prefix_window"`
	MaxExceptionalSequenceRecords int `json:"max_exceptional_sequence_records"`
}

// StreamWatermarkRecord summarizes the contiguous sequence watermark and rolled-up counts
// for one (device_id, stream_generation_id) stream.
type StreamWatermarkRecord struct {
	DeviceID                string `json:"device_id"`
	StreamGenerationID      string `json:"stream_generation_id"`
	ContiguousPrefixSeq     int64  `json:"contiguous_prefix_seq"`
	ScannedTotal            int64  `json:"scanned_total"`
	PrunedUnscannedTotal    int64  `json:"pruned_unscanned_total"`
	NonScannableTotal       int64  `json:"non_scannable_total"`
	UpdatedAt               string `json:"updated_at"`
	Blocked                 bool   `json:"blocked"`
	BlockedAtSeq            int64  `json:"blocked_at_seq,omitempty"`
	BlockReason             string `json:"block_reason,omitempty"`
	OutOfPrefixRows         int64  `json:"out_of_prefix_rows"`
	OutOfPrefixTerminalRows int64  `json:"out_of_prefix_terminal_rows"`
	PendingScanRows         int64  `json:"pending_scan_rows"`
	LegacyUnresolvedRows    int64  `json:"legacy_unresolved_rows"`
	LegacyGapSequences      int64  `json:"legacy_gap_sequences"`
}

// SequenceStateRecord represents one active out-of-prefix or unresolved ledger entry.
type SequenceStateRecord struct {
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	SeqNo              int64  `json:"seq_no"`
	TenantID           string `json:"tenant_id"`
	SourceEventID      string `json:"source_event_id"`
	Disposition        string `json:"disposition"`
	ScanStatus         string `json:"scan_status,omitempty"`
	CreatedAt          string `json:"created_at"`
	UpdatedAt          string `json:"updated_at"`
}

// SequenceGapRecord represents a bounded contiguous range of unresolved historical sequences.
type SequenceGapRecord struct {
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	SeqStart           int64  `json:"seq_start"`
	SeqEnd             int64  `json:"seq_end"`
	Disposition        string `json:"disposition"`
	GapReason          string `json:"gap_reason"`
	DetectedAt         string `json:"detected_at"`
}

// SequenceLedgerSummary provides full durable observability over watermarks, active ledger entries,
// unresolved legacy gaps, and prefix blockage without fabricating completion or arbitrary caps.
type SequenceLedgerSummary struct {
	DeviceID                 string                  `json:"device_id"`
	StreamGenerationID       string                  `json:"stream_generation_id"`
	SequenceLedgerMigrated   bool                    `json:"sequence_ledger_migrated"`
	Bounds                   SequenceLedgerBounds    `json:"bounds"`
	LedgerHardBounded        bool                    `json:"ledger_hard_bounded"`
	Watermarks               []StreamWatermarkRecord `json:"watermarks"`
	States                   []SequenceStateRecord   `json:"states,omitempty"`
	Gaps                     []SequenceGapRecord     `json:"gaps,omitempty"`
	TotalPendingScan         int64                   `json:"total_pending_scan"`
	TotalOutOfPrefixTerminal int64                   `json:"total_out_of_prefix_terminal"`
	TotalLegacyUnresolved    int64                   `json:"total_legacy_unresolved"`
	TotalLegacyGapSequences  int64                   `json:"total_legacy_gap_sequences"`
	Blocked                  bool                    `json:"blocked"`
	BlockReason              string                  `json:"block_reason,omitempty"`
}

func isValidScanStatusValue(status string) bool {
	switch status {
	case "COMPLETE_NO_FINDINGS",
		"COMPLETE_WITH_FINDINGS",
		"PARTIAL_SCAN_BUDGET_EXCEEDED",
		"PARTIAL_SCAN_RULE_TIMEOUT",
		"FAILED":
		return true
	default:
		return false
	}
}

func isTerminalSequenceDisposition(disposition string) bool {
	switch disposition {
	case SequenceDispositionScanned, SequenceDispositionPrunedUnscanned, SequenceDispositionNonScannable:
		return true
	default:
		return false
	}
}

func parseLegacyPayload(payload string) (parsedLossPayload, bool) {
	if strings.TrimSpace(payload) == "" {
		return parsedLossPayload{}, false
	}
	var parsed parsedLossPayload
	if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
		return parsedLossPayload{}, false
	}
	if parsed.Metadata != nil {
		parsed.EvidenceEventID = extractStringSlice(parsed.Metadata["evidence_event_ids"])
	}
	return parsed, true
}

func initialDispositionForEvent(ev *events.CanonicalEvent) string {
	if ev != nil && !events.IsLocallyScannableCategory(ev.Category) {
		return SequenceDispositionNonScannable
	}
	return SequenceDispositionPendingScan
}

type seqGapInterval struct {
	start int64
	end   int64
}

func seqCoveredByGap(gaps []seqGapInterval, seq int64) bool {
	for _, g := range gaps {
		if seq < g.start {
			return false
		}
		if seq >= g.start && seq <= g.end {
			return true
		}
	}
	return false
}

// recordStoredSequenceStateTx allocates the sequence ledger entry for a newly persisted event
// inside the same transaction as events INSERT and agent_state.next_seq_no advancement.
func (s *SQLiteStorage) recordStoredSequenceStateTx(ctx context.Context, tx *sql.Tx, deviceID, streamGenID string, ev *events.CanonicalEvent) error {
	nonScannable, err := s.recordStoredSequenceStateCoreTx(ctx, tx, deviceID, streamGenID, ev, false)
	if err != nil {
		return err
	}
	if nonScannable {
		if _, _, err := s.advanceWatermarkTx(ctx, tx, deviceID, streamGenID); err != nil {
			return err
		}
	}
	return nil
}

func (s *SQLiteStorage) recordStoredSequenceStateCoreTx(ctx context.Context, tx sqlQueryRunner, deviceID, streamGenID string, ev *events.CanonicalEvent, watermarkEnsured bool) (bool, error) {
	if deviceID == "" || streamGenID == "" || ev == nil || ev.SeqNo < 1 || ev.EventID == "" {
		return false, fmt.Errorf("%w: invalid stream sequence identity for ledger allocation", ErrStoreFailedBeforeCommit)
	}
	disposition := initialDispositionForEvent(ev)

	if !watermarkEnsured {
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
			VALUES (?, ?)
		`, deviceID, streamGenID); err != nil {
			return false, fmt.Errorf("%w: initialize watermark row: %w", ErrStoreFailedBeforeCommit, err)
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO detection_sequence_states (
			device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status
		) VALUES (?, ?, ?, ?, ?, ?, '')
	`, deviceID, streamGenID, ev.SeqNo, ev.TenantID, ev.EventID, disposition); err != nil {
		return false, fmt.Errorf("%w: insert sequence disposition state: %w", ErrStoreFailedBeforeCommit, err)
	}

	return disposition == SequenceDispositionNonScannable, nil
}

type resolvedScanStatusTarget struct {
	hasStream   bool
	deviceID    string
	streamGenID string
	seqNo       int64
	tenantID    string
}

func validatePartialScanStatusIdentity(rec *interfaces.ScanStatusRecord) error {
	if rec == nil || rec.SourceEventID == "" {
		return fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
	}
	if !isValidScanStatusValue(rec.Status) {
		return fmt.Errorf("%w: invalid scan_status %q", ErrStoreFailedBeforeCommit, rec.Status)
	}
	hasDev := rec.DeviceID != ""
	hasGen := rec.StreamGenerationID != ""
	hasSeq := rec.SeqNo != 0
	if hasDev != hasGen {
		return fmt.Errorf("%w: device_id and stream_generation_id must both be provided or both omitted", ErrStoreFailedBeforeCommit)
	}
	if rec.SeqNo < 0 {
		return fmt.Errorf("%w: seq_no cannot be negative", ErrStoreFailedBeforeCommit)
	}
	if hasDev && rec.SeqNo < 1 {
		return fmt.Errorf("%w: seq_no must be >= 1 when stream identity is specified", ErrStoreFailedBeforeCommit)
	}
	if hasSeq && !hasDev {
		return fmt.Errorf("%w: seq_no requires device_id and stream_generation_id", ErrStoreFailedBeforeCommit)
	}
	if hasDev {
		if strings.TrimSpace(rec.DeviceID) == "" {
			return fmt.Errorf("%w: device_id must not be blank", ErrStoreFailedBeforeCommit)
		}
		parsedGen, err := uuid.Parse(rec.StreamGenerationID)
		if err != nil || parsedGen == uuid.Nil {
			return fmt.Errorf("%w: invalid stream_generation_id %q", ErrStoreFailedBeforeCommit, rec.StreamGenerationID)
		}
	}
	return nil
}

// resolveScanStatusTargetLocked verifies source event, tenant, device, stream generation,
// sequence number, and scannability associations before allowing StoreScanStatus to proceed.
func (s *SQLiteStorage) resolveScanStatusTargetLocked(ctx context.Context, rec *interfaces.ScanStatusRecord) (resolvedScanStatusTarget, error) {
	return s.resolveScanStatusTargetOn(ctx, s.db, rec)
}

func (s *SQLiteStorage) resolveScanStatusTargetOn(ctx context.Context, q sqlQueryRunner, rec *interfaces.ScanStatusRecord) (resolvedScanStatusTarget, error) {
	return s.resolveScanStatusTargetWithStmts(ctx, q, rec, nil, nil, nil)
}

func (s *SQLiteStorage) resolveScanStatusTargetWithStmts(
	ctx context.Context,
	q sqlQueryRunner,
	rec *interfaces.ScanStatusRecord,
	seqStmt, evStmt, dlqStmt *sql.Stmt,
) (resolvedScanStatusTarget, error) {
	if err := validatePartialScanStatusIdentity(rec); err != nil {
		return resolvedScanStatusTarget{}, err
	}

	var target resolvedScanStatusTarget
	var foundSource bool
	var authDev, authGen, authTenant, authCategory, authDisposition string
	var authSeq int64

	// 1. Check active/out-of-prefix ledger row first.
	var row *sql.Row
	if seqStmt != nil {
		row = seqStmt.QueryRowContext(ctx, rec.SourceEventID)
	} else {
		row = q.QueryRowContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no, tenant_id, disposition
		FROM detection_sequence_states
		WHERE source_event_id = ?
		LIMIT 1
	`, rec.SourceEventID)
	}
	err := row.Scan(&authDev, &authGen, &authSeq, &authTenant, &authDisposition)
	if err == nil {
		foundSource = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return target, fmt.Errorf("%w: query sequence ledger for scan status: %w", ErrStoreFailedBeforeCommit, err)
	}

	// 2. Check events and dead_letter_queue (covers both in-queue rows and already-watermarked <= W rows).
	for idx, tbl := range []string{"events", "dead_letter_queue"} {
		var rowDev, rowGen, rowPayload string
		var rowSeq int64
		var tblRow *sql.Row
		if idx == 0 && evStmt != nil {
			tblRow = evStmt.QueryRowContext(ctx, rec.SourceEventID)
		} else if idx == 1 && dlqStmt != nil {
			tblRow = dlqStmt.QueryRowContext(ctx, rec.SourceEventID)
		} else {
			qSQL := fmt.Sprintf("SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM %s WHERE event_id = ? LIMIT 1", tbl)
			tblRow = q.QueryRowContext(ctx, qSQL, rec.SourceEventID)
		}
		rowErr := tblRow.Scan(&rowDev, &rowGen, &rowSeq, &rowPayload)
		if rowErr == nil {
			parsed := parsePayloadForLoss(rowPayload)
			if !foundSource {
				foundSource = true
				authDev = rowDev
				authGen = rowGen
				authSeq = rowSeq
				authTenant = parsed.TenantID
				authCategory = parsed.Category
			} else {
				if authDev != "" && rowDev != "" && authDev != rowDev {
					return target, fmt.Errorf("%w: device_id mismatch between ledger and %s for event %s", ErrStoreFailedBeforeCommit, tbl, rec.SourceEventID)
				}
				if authGen != "" && rowGen != "" && authGen != rowGen {
					return target, fmt.Errorf("%w: stream_generation_id mismatch between ledger and %s for event %s", ErrStoreFailedBeforeCommit, tbl, rec.SourceEventID)
				}
				if authSeq > 0 && rowSeq > 0 && authSeq != rowSeq {
					return target, fmt.Errorf("%w: seq_no mismatch between ledger and %s for event %s", ErrStoreFailedBeforeCommit, tbl, rec.SourceEventID)
				}
				if authTenant == "" {
					authTenant = parsed.TenantID
				}
				if authCategory == "" {
					authCategory = parsed.Category
				}
			}
			break
		} else if !errors.Is(rowErr, sql.ErrNoRows) {
			return target, fmt.Errorf("%w: query %s for scan status: %w", ErrStoreFailedBeforeCommit, tbl, rowErr)
		}
	}

	if foundSource {
		if authTenant != "" && rec.TenantID != authTenant {
			return target, fmt.Errorf("%w: scan status tenant_id %q does not match event tenant_id %q",
				ErrStoreFailedBeforeCommit, rec.TenantID, authTenant)
		}
		if rec.DeviceID != "" && authDev != "" && rec.DeviceID != authDev {
			return target, fmt.Errorf("%w: scan status device_id %q does not match event device_id %q",
				ErrStoreFailedBeforeCommit, rec.DeviceID, authDev)
		}
		if rec.StreamGenerationID != "" && authGen != "" && !strings.EqualFold(rec.StreamGenerationID, authGen) {
			return target, fmt.Errorf("%w: scan status stream_generation_id %q does not match event stream_generation_id %q",
				ErrStoreFailedBeforeCommit, rec.StreamGenerationID, authGen)
		}
		if rec.SeqNo > 0 && authSeq > 0 && rec.SeqNo != authSeq {
			return target, fmt.Errorf("%w: scan status seq_no %d does not match event seq_no %d",
				ErrStoreFailedBeforeCommit, rec.SeqNo, authSeq)
		}
		if authDisposition == SequenceDispositionNonScannable || (authCategory != "" && !events.IsLocallyScannableCategory(authCategory)) {
			return target, fmt.Errorf("%w: non-scannable event %s cannot record detection scan status",
				ErrStoreFailedBeforeCommit, rec.SourceEventID)
		}
		if authDev != "" && authGen != "" && authSeq >= 1 {
			target.hasStream = true
			target.deviceID = authDev
			target.streamGenID = authGen
			target.seqNo = authSeq
			target.tenantID = rec.TenantID
		}
		return target, nil
	}

	// 3. No source row was found by event_id.
	// If explicit stream coordinates were supplied, verify they do not collide with a different sequence owner
	// and do not fabricate a transition for an uncommitted sequence.
	if rec.DeviceID != "" && rec.StreamGenerationID != "" && rec.SeqNo > 0 {
		var rowEventID, rowTenant, rowDisp string
		lErr := q.QueryRowContext(ctx, `
			SELECT source_event_id, tenant_id, disposition
			FROM detection_sequence_states
			WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
		`, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo).Scan(&rowEventID, &rowTenant, &rowDisp)
		if lErr == nil {
			if rowEventID != rec.SourceEventID || (rowTenant != "" && rowTenant != rec.TenantID) {
				return target, fmt.Errorf("%w: sequence (%s, %s, %d) belongs to different event/tenant",
					ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo)
			}
			if rowDisp == SequenceDispositionNonScannable {
				return target, fmt.Errorf("%w: sequence (%s, %s, %d) is NON_SCANNABLE",
					ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo)
			}
			target.hasStream = true
			target.deviceID = rec.DeviceID
			target.streamGenID = rec.StreamGenerationID
			target.seqNo = rec.SeqNo
			target.tenantID = rec.TenantID
			return target, nil
		}
		if !errors.Is(lErr, sql.ErrNoRows) {
			return target, fmt.Errorf("%w: check explicit sequence ledger target: %w", ErrStoreFailedBeforeCommit, lErr)
		}

		// When compact sequence ranges are enabled, check detection_sequence_ranges
		// for an authoritative, non-overlapping inclusive [start_seq, end_seq] match.
		rows, rErr := q.QueryContext(ctx, `
			SELECT tenant_id, disposition
			FROM detection_sequence_ranges
			WHERE device_id = ? AND stream_generation_id = ? AND start_seq <= ? AND end_seq >= ?
		`, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo, rec.SeqNo)
		if rErr == nil {
			var matchCount int
			var rangeTenantID, rangeDisp string
			for rows.Next() {
				var tID, disp string
				if scanErr := rows.Scan(&tID, &disp); scanErr != nil {
					_ = rows.Close()
					return target, fmt.Errorf("%w: scan detection_sequence_ranges: %w", ErrStoreFailedBeforeCommit, scanErr)
				}
				matchCount++
				rangeTenantID = tID
				rangeDisp = disp
			}
			_ = rows.Close()
			if matchCount > 1 {
				return target, fmt.Errorf("%w: overlapping detection_sequence_ranges (%d matches) for (%s, %s, %d)",
					ErrStoreFailedBeforeCommit, matchCount, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo)
			}
			if matchCount == 1 {
				if rec.TenantID != "" && rangeTenantID != rec.TenantID {
					return target, fmt.Errorf("%w: tenant mismatch for sequence (%s, %s, %d): got %q, want %q",
						ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo, rec.TenantID, rangeTenantID)
				}
				if rangeDisp == SequenceDispositionNonScannable {
					return target, fmt.Errorf("%w: sequence (%s, %s, %d) is NON_SCANNABLE",
						ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo)
				}
				var identSourceEventID string
				idErr := q.QueryRowContext(ctx, `
					SELECT source_event_id
					FROM detection_sequence_identities
					WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
				`, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo).Scan(&identSourceEventID)
				if idErr != nil {
					return target, fmt.Errorf("%w: missing durable source_event_id for sequence (%s, %s, %d): %w",
						ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo, idErr)
				}
				if identSourceEventID != rec.SourceEventID {
					return target, fmt.Errorf("%w: source_event_id mismatch for sequence (%s, %s, %d): got %q, want %q",
						ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo, rec.SourceEventID, identSourceEventID)
				}
				target.hasStream = true
				target.deviceID = rec.DeviceID
				target.streamGenID = rec.StreamGenerationID
				target.seqNo = rec.SeqNo
				target.tenantID = rangeTenantID
				return target, nil
			}
		}

		// Allow idempotent re-update only if sequence was already resolved by watermark AND scan status already exists.
		var prefixSeq int64
		var existsStatus int
		wErr := q.QueryRowContext(ctx, `
			SELECT contiguous_prefix_seq
			FROM detection_status_watermarks
			WHERE device_id = ? AND stream_generation_id = ?
		`, rec.DeviceID, rec.StreamGenerationID).Scan(&prefixSeq)
		_ = q.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM detection_scan_status WHERE tenant_id = ? AND source_event_id = ?
		`, rec.TenantID, rec.SourceEventID).Scan(&existsStatus)
		if wErr == nil && rec.SeqNo <= prefixSeq {
			target.hasStream = true
			target.deviceID = rec.DeviceID
			target.streamGenID = rec.StreamGenerationID
			target.seqNo = rec.SeqNo
			target.tenantID = rec.TenantID
			return target, nil
		}
		return target, fmt.Errorf("%w: unknown sequence (%s, %s, %d) for scan status event %s",
			ErrStoreFailedBeforeCommit, rec.DeviceID, rec.StreamGenerationID, rec.SeqNo, rec.SourceEventID)
	}

	// Synthetic status-only callers (no events/DLQ/ledger row and no explicit stream coordinates):
	// preserve existing quota-testing compatibility without inventing sequence-ledger entries.
	return target, nil
}

func (s *SQLiteStorage) markSequenceScannedTx(ctx context.Context, tx *sql.Tx, target resolvedScanStatusTarget, sourceEventID, tenantID, scanStatus string) error {
	if !target.hasStream {
		return nil
	}
	if err := s.markSequenceScannedCoreTx(ctx, tx, target, sourceEventID, tenantID, scanStatus); err != nil {
		return err
	}
	_, _, err := s.advanceWatermarkTx(ctx, tx, target.deviceID, target.streamGenID)
	return err
}

func (s *SQLiteStorage) markSequenceScannedCoreTx(ctx context.Context, tx sqlQueryRunner, target resolvedScanStatusTarget, sourceEventID, tenantID, scanStatus string) error {
	if !target.hasStream {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE detection_sequence_states
		SET disposition = 'SCANNED',
		    scan_status = ?,
		    updated_at = CURRENT_TIMESTAMP
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
		  AND source_event_id = ? AND (tenant_id = ? OR ? = '')
		  AND disposition IN ('PENDING_SCAN', 'SCANNED', 'PRUNED_UNSCANNED', 'LEGACY_UNRESOLVED')
	`, scanStatus, target.deviceID, target.streamGenID, target.seqNo, sourceEventID, tenantID, tenantID); err != nil {
		return fmt.Errorf("update sequence disposition to SCANNED: %w", err)
	}
	return nil
}

type quotaPrunedCandidate struct {
	eventID     string
	deviceID    string
	streamGenID string
	seqNo       int64
	tenantID    string
	category    string
}

// applyQuotaPrunedDispositionsTx records PRUNED_UNSCANNED inside the quota pruning transaction
// ONLY for genuinely unscanned, scannable events, never overwriting existing scan status or NON_SCANNABLE.
func (s *SQLiteStorage) applyQuotaPrunedDispositionsTx(ctx context.Context, tx *sql.Tx, candidates []quotaPrunedCandidate) error {
	type streamKey struct {
		dev string
		gen string
	}
	touchedStreams := make(map[streamKey]bool)

	for _, c := range candidates {
		if c.deviceID == "" || c.streamGenID == "" || c.seqNo < 1 {
			continue
		}
		if !events.IsLocallyScannableCategory(c.category) {
			continue
		}

		// Check if detection_scan_status already exists for this event; if so, NEVER convert to PRUNED_UNSCANNED.
		var existingScanStatus string
		scanErr := tx.QueryRowContext(ctx, `
			SELECT scan_status
			FROM detection_scan_status
			WHERE source_event_id = ? AND (tenant_id = ? OR ? = '')
			LIMIT 1
		`, c.eventID, c.tenantID, c.tenantID).Scan(&existingScanStatus)
		if scanErr == nil && isValidScanStatusValue(existingScanStatus) {
			if _, uErr := tx.ExecContext(ctx, `
				UPDATE detection_sequence_states
				SET disposition = 'SCANNED',
				    scan_status = ?,
				    updated_at = CURRENT_TIMESTAMP
				WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
				  AND source_event_id = ? AND disposition = 'PENDING_SCAN'
			`, existingScanStatus, c.deviceID, c.streamGenID, c.seqNo, c.eventID); uErr != nil {
				return uErr
			}
			touchedStreams[streamKey{dev: c.deviceID, gen: c.streamGenID}] = true
			continue
		} else if scanErr != nil && !errors.Is(scanErr, sql.ErrNoRows) {
			return scanErr
		}

		res, uErr := tx.ExecContext(ctx, `
			UPDATE detection_sequence_states
			SET disposition = 'PRUNED_UNSCANNED',
			    updated_at = CURRENT_TIMESTAMP
			WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
			  AND source_event_id = ? AND disposition = 'PENDING_SCAN'
		`, c.deviceID, c.streamGenID, c.seqNo, c.eventID)
		if uErr != nil {
			return uErr
		}
		if aff, _ := res.RowsAffected(); aff > 0 {
			touchedStreams[streamKey{dev: c.deviceID, gen: c.streamGenID}] = true
		}
	}

	keys := make([]streamKey, 0, len(touchedStreams))
	for k := range touchedStreams {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].dev != keys[j].dev {
			return keys[i].dev < keys[j].dev
		}
		return keys[i].gen < keys[j].gen
	})
	for _, k := range keys {
		if _, _, err := s.advanceWatermarkTx(ctx, tx, k.dev, k.gen); err != nil {
			return err
		}
	}
	return nil
}

// advanceWatermarkTx advances contiguous_prefix_seq strictly step-by-step from W to W+1
// while each next sequence has a terminal disposition (SCANNED, PRUNED_UNSCANNED, NON_SCANNABLE)
// and is not covered by any unresolved gap, folds counts into detection_status_watermarks,
// and deletes only the represented <= newW ledger rows inside the same transaction.
func (s *SQLiteStorage) advanceWatermarkTx(ctx context.Context, tx sqlQueryRunner, deviceID, streamGenID string) (int64, int64, error) {
	if deviceID == "" || streamGenID == "" {
		return 0, 0, nil
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
		VALUES (?, ?)
	`, deviceID, streamGenID); err != nil {
		return 0, 0, fmt.Errorf("ensure watermark row: %w", err)
	}

	var oldW int64
	if err := tx.QueryRowContext(ctx, `
		SELECT contiguous_prefix_seq
		FROM detection_status_watermarks
		WHERE device_id = ? AND stream_generation_id = ?
	`, deviceID, streamGenID).Scan(&oldW); err != nil {
		return 0, 0, fmt.Errorf("read current contiguous_prefix_seq: %w", err)
	}

	gapRows, err := tx.QueryContext(ctx, `
		SELECT seq_start, seq_end
		FROM detection_sequence_gaps
		WHERE device_id = ? AND stream_generation_id = ? AND seq_end > ?
		ORDER BY seq_start ASC
	`, deviceID, streamGenID, oldW)
	if err != nil {
		return oldW, oldW, fmt.Errorf("query unresolved sequence gaps: %w", err)
	}
	var gaps []seqGapInterval
	for gapRows.Next() {
		var g seqGapInterval
		if scanErr := gapRows.Scan(&g.start, &g.end); scanErr != nil {
			gapRows.Close()
			return oldW, oldW, scanErr
		}
		gaps = append(gaps, g)
	}
	if rowsErr := gapRows.Err(); rowsErr != nil {
		gapRows.Close()
		return oldW, oldW, rowsErr
	}
	gapRows.Close()

	stateRows, err := tx.QueryContext(ctx, `
		SELECT seq_no, disposition
		FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no > ?
		ORDER BY seq_no ASC
	`, deviceID, streamGenID, oldW)
	if err != nil {
		return oldW, oldW, fmt.Errorf("query sequence states above watermark: %w", err)
	}

	curW := oldW
	var deltaScanned, deltaPruned, deltaNonScannable int64
	for stateRows.Next() {
		var seqNo int64
		var disposition string
		if scanErr := stateRows.Scan(&seqNo, &disposition); scanErr != nil {
			stateRows.Close()
			return oldW, oldW, scanErr
		}
		expected := curW + 1
		if seqNo != expected {
			break
		}
		if seqCoveredByGap(gaps, expected) {
			break
		}
		if !isTerminalSequenceDisposition(disposition) {
			break
		}
		switch disposition {
		case SequenceDispositionScanned:
			deltaScanned++
		case SequenceDispositionPrunedUnscanned:
			deltaPruned++
		case SequenceDispositionNonScannable:
			deltaNonScannable++
		}
		curW = expected
	}
	if rowsErr := stateRows.Err(); rowsErr != nil {
		stateRows.Close()
		return oldW, oldW, rowsErr
	}
	stateRows.Close()

	if curW == oldW {
		return oldW, curW, nil
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE detection_status_watermarks
		SET contiguous_prefix_seq = ?,
		    scanned_total = scanned_total + ?,
		    pruned_unscanned_total = pruned_unscanned_total + ?,
		    non_scannable_total = non_scannable_total + ?,
		    updated_at = CURRENT_TIMESTAMP
		WHERE device_id = ? AND stream_generation_id = ? AND contiguous_prefix_seq = ?
	`, curW, deltaScanned, deltaPruned, deltaNonScannable, deviceID, streamGenID, oldW)
	if err != nil {
		return oldW, oldW, fmt.Errorf("update sequence watermark: %w", err)
	}
	if aff, affErr := res.RowsAffected(); affErr != nil || aff != 1 {
		return oldW, oldW, fmt.Errorf("watermark optimistic update expected 1 row, affected=%d err=%v", aff, affErr)
	}

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no > ? AND seq_no <= ?
	`, deviceID, streamGenID, oldW, curW); err != nil {
		return oldW, oldW, fmt.Errorf("retire watermark-represented sequence states: %w", err)
	}

	if s.testFaultInjectWatermarkCommit != nil {
		if err := s.testFaultInjectWatermarkCommit(); err != nil {
			return oldW, oldW, fmt.Errorf("injected watermark fault: %w", err)
		}
	}
	return oldW, curW, nil
}

type legacyRowCandidate struct {
	eventID     string
	seqNo       int64
	payload     string
	sourceTable string // "events" or "dead_letter_queue"
}

// migrateSequenceLedgerLocked transactionally backfills detection_sequence_states, bounded
// detection_sequence_gaps ranges, and detection_status_watermarks once for pre-Slice-2 DBs.
// It never infers missing sequences from aggregate drop counters and remains restart-safe.
func (s *SQLiteStorage) migrateCompactSequenceIdentitiesTx(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(detection_sequence_identities)`)
	if err != nil {
		return fmt.Errorf("inspect detection_sequence_identities schema: %w", err)
	}
	cols := make(map[string]int, 5)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan detection_sequence_identities pragma: %w", err)
		}
		cols[name] = pk
	}
	_ = rows.Close()
	if len(cols) == 0 {
		return fmt.Errorf("detection_sequence_identities table is missing")
	}

	_, hasTenantCol := cols["tenant_id"]
	if !hasTenantCol {
		// Verify exact 4-column WITHOUT ROWID schema and composite PK order (device_id, stream_generation_id, seq_no).
		if len(cols) != 4 || cols["device_id"] != 1 || cols["stream_generation_id"] != 2 || cols["seq_no"] != 3 || cols["source_event_id"] != 0 {
			return fmt.Errorf("malformed detection_sequence_identities schema: unexpected columns/pk %v", cols)
		}
		var ddl string
		if err := tx.QueryRowContext(ctx, `
			SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'detection_sequence_identities'
		`).Scan(&ddl); err != nil {
			return fmt.Errorf("inspect detection_sequence_identities DDL: %w", err)
		}
		if !strings.Contains(strings.ToUpper(ddl), "WITHOUT ROWID") {
			return fmt.Errorf("detection_sequence_identities is missing WITHOUT ROWID")
		}
		return nil
	}

	if len(cols) != 5 || cols["device_id"] == 0 || cols["stream_generation_id"] == 0 || cols["seq_no"] == 0 || cols["source_event_id"] != 0 {
		return fmt.Errorf("malformed legacy detection_sequence_identities schema: unexpected columns %v", cols)
	}

	var invalidCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM detection_sequence_identities d
		WHERE d.source_event_id = ''
		   OR (
			SELECT COUNT(*)
			FROM detection_sequence_ranges r
			WHERE r.device_id = d.device_id
			  AND r.stream_generation_id = d.stream_generation_id
			  AND r.start_seq <= d.seq_no
			  AND r.end_seq >= d.seq_no
			  AND r.tenant_id = d.tenant_id
			  AND r.disposition = 'PENDING_SCAN'
		) != 1
	`).Scan(&invalidCount); err != nil {
		return fmt.Errorf("validate detection_sequence_identities against ranges: %w", err)
	}
	if invalidCount > 0 {
		return fmt.Errorf("cannot migrate detection_sequence_identities: %d rows lack unique matching range/tenant", invalidCount)
	}

	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE detection_sequence_identities_new (
			device_id TEXT NOT NULL CHECK (device_id != ''),
			stream_generation_id TEXT NOT NULL CHECK (stream_generation_id != ''),
			seq_no INTEGER NOT NULL CHECK (seq_no >= 1),
			source_event_id TEXT NOT NULL CHECK (source_event_id != ''),
			PRIMARY KEY (device_id, stream_generation_id, seq_no)
		) WITHOUT ROWID
	`); err != nil {
		return fmt.Errorf("create detection_sequence_identities_new: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO detection_sequence_identities_new (device_id, stream_generation_id, seq_no, source_event_id)
		SELECT device_id, stream_generation_id, seq_no, source_event_id
		FROM detection_sequence_identities
	`); err != nil {
		return fmt.Errorf("copy detection_sequence_identities: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE detection_sequence_identities`); err != nil {
		return fmt.Errorf("drop legacy detection_sequence_identities: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE detection_sequence_identities_new RENAME TO detection_sequence_identities`); err != nil {
		return fmt.Errorf("rename detection_sequence_identities_new: %w", err)
	}
	return nil
}

func (s *SQLiteStorage) migrateSequenceLedgerLocked(ctx context.Context) error {
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	var migrated int
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(sequence_ledger_migrated, 0) FROM agent_state WHERE id = 1`).Scan(&migrated); err != nil {
		return fmt.Errorf("check sequence_ledger_migrated: %w", err)
	}
	if migrated == 1 {
		// Fast path on subsequent startups: ensure active generation row exists cleanly without re-scanning history.
		if s.deviceID != "" && s.streamGenerationID != "" {
			if _, err := s.db.ExecContext(ctx, `
				INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
				VALUES (?, ?)
			`, s.deviceID, s.streamGenerationID); err != nil {
				return fmt.Errorf("ensure active watermark on restart: %w", err)
			}
		}
		return nil
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(sequence_ledger_migrated, 0) FROM agent_state WHERE id = 1`).Scan(&migrated); err != nil {
		return err
	}
	if migrated == 1 {
		return nil
	}

	var activeDev, activeGen string
	var nextSeqNo int64
	if err := tx.QueryRowContext(ctx, `
		SELECT device_id, COALESCE(stream_generation_id, ''), next_seq_no
		FROM agent_state WHERE id = 1
	`).Scan(&activeDev, &activeGen, &nextSeqNo); err != nil {
		return fmt.Errorf("read active identity during sequence migration: %w", err)
	}

	type streamID struct {
		dev string
		gen string
	}
	streamSet := make(map[streamID]bool)
	if activeDev != "" && activeGen != "" {
		streamSet[streamID{dev: activeDev, gen: activeGen}] = true
	}

	sRows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT device_id, stream_generation_id FROM (
			SELECT device_id, COALESCE(stream_generation_id, '') AS stream_generation_id FROM events
			UNION
			SELECT device_id, COALESCE(stream_generation_id, '') AS stream_generation_id FROM dead_letter_queue
		) WHERE device_id != '' AND stream_generation_id != ''
	`)
	if err != nil {
		return fmt.Errorf("discover streams for sequence migration: %w", err)
	}
	for sRows.Next() {
		var dev, gen string
		if scanErr := sRows.Scan(&dev, &gen); scanErr != nil {
			sRows.Close()
			return scanErr
		}
		streamSet[streamID{dev: dev, gen: gen}] = true
	}
	if rowsErr := sRows.Err(); rowsErr != nil {
		sRows.Close()
		return rowsErr
	}
	sRows.Close()

	streams := make([]streamID, 0, len(streamSet))
	for st := range streamSet {
		streams = append(streams, st)
	}
	sort.Slice(streams, func(i, j int) bool {
		if streams[i].dev != streams[j].dev {
			return streams[i].dev < streams[j].dev
		}
		return streams[i].gen < streams[j].gen
	})

	for _, st := range streams {
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
			VALUES (?, ?)
		`, st.dev, st.gen); err != nil {
			return err
		}

		// Collect authoritative rows across events and dead_letter_queue for this stream.
		bySeq := make(map[int64][]legacyRowCandidate)
		for _, srcTable := range []string{"events", "dead_letter_queue"} {
			q := fmt.Sprintf(`
				SELECT event_id, seq_no, payload
				FROM %s
				WHERE device_id = ? AND stream_generation_id = ? AND seq_no >= 1
				ORDER BY seq_no ASC
			`, srcTable)
			r, qErr := tx.QueryContext(ctx, q, st.dev, st.gen)
			if qErr != nil {
				return qErr
			}
			for r.Next() {
				var cand legacyRowCandidate
				cand.sourceTable = srcTable
				if scanErr := r.Scan(&cand.eventID, &cand.seqNo, &cand.payload); scanErr != nil {
					r.Close()
					return scanErr
				}
				bySeq[cand.seqNo] = append(bySeq[cand.seqNo], cand)
			}
			if rErr := r.Err(); rErr != nil {
				r.Close()
				return rErr
			}
			r.Close()
		}

		seqs := make([]int64, 0, len(bySeq))
		var maxPresentSeq int64
		for seq := range bySeq {
			seqs = append(seqs, seq)
			if seq > maxPresentSeq {
				maxPresentSeq = seq
			}
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })

		for _, seq := range seqs {
			cands := bySeq[seq]
			chosen := cands[0]
			disposition := SequenceDispositionLegacyUnresolved
			scanStatus := ""
			tenantID := ""
			sourceEventID := chosen.eventID

			if len(cands) == 1 {
				parsed, validJSON := parseLegacyPayload(chosen.payload)
				if validJSON {
					tenantID = parsed.TenantID
					if parsed.Category != "" && !events.IsLocallyScannableCategory(parsed.Category) {
						disposition = SequenceDispositionNonScannable
					} else {
						var stVal string
						stErr := tx.QueryRowContext(ctx, `
							SELECT scan_status
							FROM detection_scan_status
							WHERE source_event_id = ? AND (tenant_id = ? OR ? = '')
							LIMIT 1
						`, chosen.eventID, parsed.TenantID, parsed.TenantID).Scan(&stVal)
						if stErr == nil && isValidScanStatusValue(stVal) {
							disposition = SequenceDispositionScanned
							scanStatus = stVal
						} else if stErr != nil && !errors.Is(stErr, sql.ErrNoRows) {
							return stErr
						} else if chosen.sourceTable == "events" && parsed.Category != "" {
							disposition = SequenceDispositionPendingScan
						} else {
							disposition = SequenceDispositionLegacyUnresolved
						}
					}
				}
			}

			if _, err := tx.ExecContext(ctx, `
				INSERT INTO detection_sequence_states (
					device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status
				) VALUES (?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(device_id, stream_generation_id, seq_no) DO NOTHING
			`, st.dev, st.gen, seq, tenantID, sourceEventID, disposition, scanStatus); err != nil {
				return fmt.Errorf("backfill sequence state (%s,%s,%d): %w", st.dev, st.gen, seq, err)
			}
		}

		maxExpectedSeq := maxPresentSeq
		if st.dev == activeDev && st.gen == activeGen && nextSeqNo-1 > maxExpectedSeq {
			maxExpectedSeq = nextSeqNo - 1
		}

		// Record any missing historical sequences as compact bounded interval ranges [seq_start, seq_end],
		// never materializing one placeholder row per missing sequence.
		var cursor int64 = 1
		for _, seq := range seqs {
			if seq > cursor {
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO detection_sequence_gaps (
						device_id, stream_generation_id, seq_start, seq_end, disposition, gap_reason
					) VALUES (?, ?, ?, ?, 'LEGACY_UNRESOLVED', 'migration_missing_historical_sequence')
					ON CONFLICT(device_id, stream_generation_id, seq_start) DO NOTHING
				`, st.dev, st.gen, cursor, seq-1); err != nil {
					return fmt.Errorf("record legacy gap [%d..%d]: %w", cursor, seq-1, err)
				}
			}
			cursor = seq + 1
		}
		if cursor <= maxExpectedSeq {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO detection_sequence_gaps (
					device_id, stream_generation_id, seq_start, seq_end, disposition, gap_reason
				) VALUES (?, ?, ?, ?, 'LEGACY_UNRESOLVED', 'migration_missing_historical_sequence')
				ON CONFLICT(device_id, stream_generation_id, seq_start) DO NOTHING
			`, st.dev, st.gen, cursor, maxExpectedSeq); err != nil {
				return fmt.Errorf("record trailing legacy gap [%d..%d]: %w", cursor, maxExpectedSeq, err)
			}
		}

		if _, _, err := s.advanceWatermarkTx(ctx, tx, st.dev, st.gen); err != nil {
			return fmt.Errorf("initial watermark reconciliation during migration: %w", err)
		}
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE agent_state
		SET sequence_ledger_migrated = 1,
		    sequence_ledger_migrated_at = CURRENT_TIMESTAMP
		WHERE id = 1
	`); err != nil {
		return fmt.Errorf("mark sequence_ledger_migrated: %w", err)
	}

	if s.testFaultInjectSequenceMigrationCommit != nil {
		if err := s.testFaultInjectSequenceMigrationCommit(); err != nil {
			return fmt.Errorf("injected sequence migration fault: %w", err)
		}
	}

	if err := s.migrateCompactSequenceIdentitiesTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// InspectSequenceLedger returns durable watermarks, active sequence states, unresolved gaps,
// and exact threshold-free prefix blockage observability across all tracked streams.
func (s *SQLiteStorage) InspectSequenceLedger(ctx context.Context) (*SequenceLedgerSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	return s.inspectSequenceLedgerLocked(ctx)
}

func (s *SQLiteStorage) inspectSequenceLedgerLocked(ctx context.Context) (*SequenceLedgerSummary, error) {
	return s.inspectSequenceLedgerOn(ctx, s.db)
}

func (s *SQLiteStorage) inspectSequenceLedgerOn(ctx context.Context, q sqlQueryRunner) (*SequenceLedgerSummary, error) {
	curGenID := s.currentStreamGenerationID()
	summary := &SequenceLedgerSummary{
		DeviceID:           s.deviceID,
		StreamGenerationID: curGenID,
		Bounds:             s.sequenceBounds,
		LedgerHardBounded:  s.sequenceBounds.MaxPendingPrefixWindow > 0 && s.sequenceBounds.MaxExceptionalSequenceRecords > 0,
	}

	var migInt int
	var activeNextSeq int64
	if err := q.QueryRowContext(ctx, `
		SELECT COALESCE(sequence_ledger_migrated, 0), next_seq_no
		FROM agent_state WHERE id = 1
	`).Scan(&migInt, &activeNextSeq); err == nil {
		summary.SequenceLedgerMigrated = (migInt != 0)
	}

	wRows, err := q.QueryContext(ctx, `
		SELECT device_id, stream_generation_id, contiguous_prefix_seq,
		       scanned_total, pruned_unscanned_total, non_scannable_total, updated_at
		FROM detection_status_watermarks
		ORDER BY device_id ASC, stream_generation_id ASC
	`)
	if err != nil {
		return nil, err
	}
	for wRows.Next() {
		if err := ctx.Err(); err != nil {
			wRows.Close()
			return nil, err
		}
		var w StreamWatermarkRecord
		if err := wRows.Scan(&w.DeviceID, &w.StreamGenerationID, &w.ContiguousPrefixSeq,
			&w.ScannedTotal, &w.PrunedUnscannedTotal, &w.NonScannableTotal, &w.UpdatedAt); err != nil {
			wRows.Close()
			return nil, err
		}
		summary.Watermarks = append(summary.Watermarks, w)
	}
	if err := wRows.Err(); err != nil {
		wRows.Close()
		return nil, err
	}
	wRows.Close()

	stRows, err := q.QueryContext(ctx, `
		SELECT device_id, stream_generation_id, seq_no, tenant_id, source_event_id,
		       disposition, scan_status, created_at, updated_at
		FROM detection_sequence_states
		ORDER BY device_id ASC, stream_generation_id ASC, seq_no ASC
	`)
	if err != nil {
		return nil, err
	}
	for stRows.Next() {
		if err := ctx.Err(); err != nil {
			stRows.Close()
			return nil, err
		}
		var st SequenceStateRecord
		if err := stRows.Scan(&st.DeviceID, &st.StreamGenerationID, &st.SeqNo, &st.TenantID, &st.SourceEventID,
			&st.Disposition, &st.ScanStatus, &st.CreatedAt, &st.UpdatedAt); err != nil {
			stRows.Close()
			return nil, err
		}
		summary.States = append(summary.States, st)
	}
	if err := stRows.Err(); err != nil {
		stRows.Close()
		return nil, err
	}
	stRows.Close()

	gRows, err := q.QueryContext(ctx, `
		SELECT device_id, stream_generation_id, seq_start, seq_end, disposition, gap_reason, detected_at
		FROM detection_sequence_gaps
		ORDER BY device_id ASC, stream_generation_id ASC, seq_start ASC
	`)
	if err != nil {
		return nil, err
	}
	for gRows.Next() {
		if err := ctx.Err(); err != nil {
			gRows.Close()
			return nil, err
		}
		var g SequenceGapRecord
		if err := gRows.Scan(&g.DeviceID, &g.StreamGenerationID, &g.SeqStart, &g.SeqEnd, &g.Disposition, &g.GapReason, &g.DetectedAt); err != nil {
			gRows.Close()
			return nil, err
		}
		summary.Gaps = append(summary.Gaps, g)
	}
	if err := gRows.Err(); err != nil {
		gRows.Close()
		return nil, err
	}
	gRows.Close()

	// Derive exact per-stream blockage without inventing arbitrary numerical thresholds.
	type streamKey struct{ dev, gen string }
	statesByStream := make(map[streamKey][]SequenceStateRecord)
	for _, st := range summary.States {
		k := streamKey{st.DeviceID, st.StreamGenerationID}
		statesByStream[k] = append(statesByStream[k], st)
	}
	gapsByStream := make(map[streamKey][]SequenceGapRecord)
	for _, g := range summary.Gaps {
		k := streamKey{g.DeviceID, g.StreamGenerationID}
		gapsByStream[k] = append(gapsByStream[k], g)
	}

	for i := range summary.Watermarks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		w := &summary.Watermarks[i]
		k := streamKey{w.DeviceID, w.StreamGenerationID}
		sList := statesByStream[k]
		gList := gapsByStream[k]

		w.OutOfPrefixRows = int64(len(sList))
		var firstState *SequenceStateRecord
		for j := range sList {
			st := &sList[j]
			if firstState == nil && st.SeqNo > w.ContiguousPrefixSeq {
				firstState = st
			}
			switch st.Disposition {
			case SequenceDispositionPendingScan:
				w.PendingScanRows++
				summary.TotalPendingScan++
			case SequenceDispositionLegacyUnresolved:
				w.LegacyUnresolvedRows++
				summary.TotalLegacyUnresolved++
			default:
				if isTerminalSequenceDisposition(st.Disposition) && st.SeqNo > w.ContiguousPrefixSeq {
					w.OutOfPrefixTerminalRows++
					summary.TotalOutOfPrefixTerminal++
				}
			}
		}

		expectedNext := w.ContiguousPrefixSeq + 1
		gapCoversExpected := false
		for _, g := range gList {
			span := g.SeqEnd - g.SeqStart + 1
			if span > 0 {
				w.LegacyGapSequences += span
				summary.TotalLegacyGapSequences += span
			}
			if expectedNext >= g.SeqStart && expectedNext <= g.SeqEnd {
				gapCoversExpected = true
			}
		}

		hasBlockerAtExpected := false
		if gapCoversExpected {
			w.BlockedAtSeq = expectedNext
			w.BlockReason = "LEGACY_UNRESOLVED_GAP"
			hasBlockerAtExpected = true
		} else if firstState != nil && firstState.SeqNo == expectedNext && !isTerminalSequenceDisposition(firstState.Disposition) {
			w.BlockedAtSeq = expectedNext
			w.BlockReason = firstState.Disposition
			hasBlockerAtExpected = true
		} else if firstState != nil && firstState.SeqNo > expectedNext {
			w.BlockedAtSeq = expectedNext
			w.BlockReason = "SEQUENCE_GAP"
			hasBlockerAtExpected = true
		} else if w.DeviceID == s.deviceID && w.StreamGenerationID == curGenID && activeNextSeq > expectedNext && len(gList) > 0 {
			w.BlockedAtSeq = expectedNext
			w.BlockReason = "LEGACY_UNRESOLVED_GAP"
			hasBlockerAtExpected = true
		}

		// Expose prefix blockage strictly when out-of-prefix terminal work cannot retire behind a blocker
		// OR when historical LEGACY_UNRESOLVED / gap sequences stall the prefix.
		if w.OutOfPrefixTerminalRows > 0 || w.LegacyUnresolvedRows > 0 || w.LegacyGapSequences > 0 {
			w.Blocked = true
			if !hasBlockerAtExpected {
				w.BlockedAtSeq = expectedNext
				if w.LegacyGapSequences > 0 {
					w.BlockReason = "LEGACY_UNRESOLVED_GAP"
				} else if w.LegacyUnresolvedRows > 0 {
					w.BlockReason = SequenceDispositionLegacyUnresolved
				} else {
					w.BlockReason = SequenceDispositionPendingScan
				}
			}
			summary.Blocked = true
			if summary.BlockReason == "" {
				summary.BlockReason = w.BlockReason
			}
		}
	}

	return summary, nil
}

// GetSequenceDisposition returns the current state of (deviceID, streamGenID, seqNo) from
// either active detection_sequence_states, unresolved detection_sequence_gaps, or retired watermark.
func (s *SQLiteStorage) GetSequenceDisposition(ctx context.Context, deviceID, streamGenID string, seqNo int64) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return "", "", errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	var disp, scanSt string
	err := s.db.QueryRowContext(ctx, `
		SELECT disposition, scan_status
		FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
	`, deviceID, streamGenID, seqNo).Scan(&disp, &scanSt)
	if err == nil {
		return disp, scanSt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", "", err
	}

	var gapDisp string
	gErr := s.db.QueryRowContext(ctx, `
		SELECT disposition
		FROM detection_sequence_gaps
		WHERE device_id = ? AND stream_generation_id = ? AND seq_start <= ? AND seq_end >= ?
		LIMIT 1
	`, deviceID, streamGenID, seqNo, seqNo).Scan(&gapDisp)
	if gErr == nil {
		return gapDisp, "", nil
	}
	if !errors.Is(gErr, sql.ErrNoRows) {
		return "", "", gErr
	}

	var prefixSeq int64
	wErr := s.db.QueryRowContext(ctx, `
		SELECT contiguous_prefix_seq
		FROM detection_status_watermarks
		WHERE device_id = ? AND stream_generation_id = ?
	`, deviceID, streamGenID).Scan(&prefixSeq)
	if wErr == nil && seqNo >= 1 && seqNo <= prefixSeq {
		return "WATERMARK_RETIRED", "", nil
	}

	return "", "", sql.ErrNoRows
}

// evaluatePrefixBlockageSignalLocked computes the threshold-free prefix blockage signal outside locks.
func (s *SQLiteStorage) evaluatePrefixBlockageSignalLocked(ctx context.Context, trigger string) (*health.Signal, error) {
	return s.evaluatePrefixBlockageSignalOn(ctx, s.db, trigger)
}

func (s *SQLiteStorage) evaluatePrefixBlockageSignalOn(ctx context.Context, q sqlQueryRunner, trigger string) (*health.Signal, error) {
	sum, err := s.inspectSequenceLedgerOn(ctx, q)
	if err != nil {
		return nil, err
	}
	if sum.Blocked {
		return &health.Signal{
			Type:    health.SignalTypeStoragePrefixBlocked,
			State:   health.StorageStatePrefixBlocked,
			Message: fmt.Sprintf("sequence prefix advancement blocked (%s): out_of_prefix_terminal=%d legacy_unresolved=%d legacy_gap_seqs=%d", sum.BlockReason, sum.TotalOutOfPrefixTerminal, sum.TotalLegacyUnresolved, sum.TotalLegacyGapSequences),
			Metadata: map[string]interface{}{
				"trigger":                     trigger,
				"block_reason":                sum.BlockReason,
				"out_of_prefix_terminal_rows": sum.TotalOutOfPrefixTerminal,
				"pending_scan_rows":           sum.TotalPendingScan,
				"legacy_unresolved_rows":      sum.TotalLegacyUnresolved,
				"legacy_gap_sequences":        sum.TotalLegacyGapSequences,
			},
		}, nil
	}
	return &health.Signal{
		Type:    health.SignalTypeStoragePrefixRecovered,
		State:   health.StorageStatePrefixRecovered,
		Message: "sequence prefix advancement unblocked",
		Metadata: map[string]interface{}{
			"trigger": trigger,
		},
	}, nil
}
