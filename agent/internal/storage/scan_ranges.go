package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

func (w *SQLiteGroupWriter) submitCustomTx(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	op := &writeOp{
		kind:       opCustomTx,
		ctx:        ctx,
		customFn:   fn,
		enqueuedAt: time.Now(),
		done:       make(chan writeOpResult, 1),
	}
	res := w.submit(ctx, op, true)
	return res.err
}

func retryScanRangeOnBusy(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 0; attempt < 8; attempt++ {
		err = fn()
		if err == nil {
			return nil
		}
		msg := strings.ToLower(err.Error())
		if !strings.Contains(msg, "busy") && !strings.Contains(msg, "locked") {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
		}
	}
	return err
}

// ScanRangeRecord represents an experimental Candidate B contiguous clean scan-status range.
type ScanRangeRecord struct {
	RangeID            string `json:"range_id"`
	TenantID           string `json:"tenant_id"`
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	StartSeq           uint64 `json:"start_seq"`
	EndSeq             uint64 `json:"end_seq"`
	StatusAcked        bool   `json:"status_acked"`
}

// InitExperimentalScanRanges creates the isolated Candidate B detection_scan_ranges table.
// It is opt-in only and never called unless ExperimentalV2Ranges is explicitly enabled.
func (s *SQLiteStorage) InitExperimentalScanRanges(ctx context.Context) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("storage not initialized")
	}
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS detection_scan_ranges (
			tenant_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL,
			start_seq INTEGER NOT NULL,
			end_seq INTEGER NOT NULL,
			status_acked INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (tenant_id, device_id, stream_generation_id, start_seq)
		);
		CREATE INDEX IF NOT EXISTS idx_scan_ranges_pending
		ON detection_scan_ranges(status_acked, tenant_id, device_id, stream_generation_id, start_seq)
		WHERE status_acked = 0;
	`)
	return err
}

// StoreScanRange durably persists a contiguous clean sequence range [startSeq, endSeq].
func (s *SQLiteStorage) StoreScanRange(ctx context.Context, tenantID, deviceID, genID string, startSeq, endSeq uint64) error {
	if endSeq < startSeq {
		return fmt.Errorf("invalid scan range [%d..%d]", startSeq, endSeq)
	}
	if w := s.activeWriter(); w != nil && w.experimentalGroupScanRangeWrites.Load() {
		return w.submitCustomTx(ctx, func(txCtx context.Context, conn *sql.Conn) error {
			if startSeq > 0 {
				res, uErr := conn.ExecContext(txCtx, `
					UPDATE detection_scan_ranges
					SET end_seq = MAX(end_seq, ?)
					WHERE tenant_id = ? AND device_id = ? AND stream_generation_id = ? AND status_acked = 0 AND end_seq = ?
				`, endSeq, tenantID, deviceID, genID, startSeq-1)
				if uErr == nil {
					if n, _ := res.RowsAffected(); n > 0 {
						return nil
					}
				}
			}
			_, err := conn.ExecContext(txCtx, `
				INSERT INTO detection_scan_ranges (tenant_id, device_id, stream_generation_id, start_seq, end_seq, status_acked)
				VALUES (?, ?, ?, ?, ?, 0)
				ON CONFLICT(tenant_id, device_id, stream_generation_id, start_seq) DO UPDATE SET
					end_seq = MAX(detection_scan_ranges.end_seq, excluded.end_seq)
			`, tenantID, deviceID, genID, startSeq, endSeq)
			return err
		})
	}
	return retryScanRangeOnBusy(ctx, func() error {
		_, err := s.db.ExecContext(ctx, `
			INSERT INTO detection_scan_ranges (tenant_id, device_id, stream_generation_id, start_seq, end_seq, status_acked)
			VALUES (?, ?, ?, ?, ?, 0)
			ON CONFLICT(tenant_id, device_id, stream_generation_id, start_seq) DO UPDATE SET
				end_seq = MAX(detection_scan_ranges.end_seq, excluded.end_seq)
		`, tenantID, deviceID, genID, startSeq, endSeq)
		return err
	})
}

// StoreScanRanges durably persists a slice of contiguous clean sequence ranges in a single transaction.
func (s *SQLiteStorage) StoreScanRanges(ctx context.Context, ranges []ScanRangeRecord) error {
	if len(ranges) == 0 {
		return nil
	}
	for _, r := range ranges {
		if r.EndSeq < r.StartSeq {
			return fmt.Errorf("invalid scan range [%d..%d]", r.StartSeq, r.EndSeq)
		}
	}
	return retryScanRangeOnBusy(ctx, func() error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO detection_scan_ranges (tenant_id, device_id, stream_generation_id, start_seq, end_seq, status_acked)
			VALUES (?, ?, ?, ?, ?, 0)
			ON CONFLICT(tenant_id, device_id, stream_generation_id, start_seq) DO UPDATE SET
				end_seq = MAX(detection_scan_ranges.end_seq, excluded.end_seq)
		`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for _, r := range ranges {
			if _, err := stmt.ExecContext(ctx, r.TenantID, r.DeviceID, r.StreamGenerationID, r.StartSeq, r.EndSeq); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}

// GetPendingScanRanges returns unacknowledged clean scan ranges ordered by start_seq.
func (s *SQLiteStorage) GetPendingScanRanges(ctx context.Context, limit int) ([]ScanRangeRecord, error) {
	if limit <= 0 {
		limit = 64
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT tenant_id, device_id, stream_generation_id, start_seq, end_seq
		FROM detection_scan_ranges
		WHERE status_acked = 0
		ORDER BY start_seq ASC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ScanRangeRecord
	for rows.Next() {
		var r ScanRangeRecord
		if err := rows.Scan(&r.TenantID, &r.DeviceID, &r.StreamGenerationID, &r.StartSeq, &r.EndSeq); err != nil {
			return nil, err
		}
		r.RangeID = fmt.Sprintf("%s:%s:%s:%d-%d", r.TenantID, r.DeviceID, r.StreamGenerationID, r.StartSeq, r.EndSeq)
		out = append(out, r)
	}
	return out, rows.Err()
}

// AckScanRangeInterval marks [accStart, accEnd] within [origStart, origEnd] as acknowledged,
// splitting any unacknowledged prefix or suffix into separate pending ranges.
func (s *SQLiteStorage) AckScanRangeInterval(ctx context.Context, tenantID, deviceID, genID string, origStart, accStart, accEnd uint64) error {
	return retryScanRangeOnBusy(ctx, func() error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var origEnd uint64
		if err := tx.QueryRowContext(ctx, `
			SELECT end_seq FROM detection_scan_ranges
			WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq=? AND status_acked=0
		`, tenantID, deviceID, genID, origStart).Scan(&origEnd); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM detection_scan_ranges
			WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq=?
		`, tenantID, deviceID, genID, origStart); err != nil {
			return err
		}
		if accStart > origStart {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO detection_scan_ranges VALUES (?,?,?,?,?,0)
			`, tenantID, deviceID, genID, origStart, accStart-1); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO detection_scan_ranges VALUES (?,?,?,?,?,1)
		`, tenantID, deviceID, genID, accStart, accEnd); err != nil {
			return err
		}
		if accEnd < origEnd {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO detection_scan_ranges VALUES (?,?,?,?,?,0)
			`, tenantID, deviceID, genID, accEnd+1, origEnd); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}

// InspectExperimentalScanRangeCoverage returns (range_rows, total_covered_sequences) from detection_scan_ranges.
func (s *SQLiteStorage) InspectExperimentalScanRangeCoverage(ctx context.Context) (int64, int64, error) {
	var rows, seqs int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(SUM(end_seq - start_seq + 1), 0)
		FROM detection_scan_ranges
	`).Scan(&rows, &seqs)
	return rows, seqs, err
}

// SetExperimentalCompactSeqRanges enables or disables opt-in compact sequence-range persistence.
func (s *SQLiteStorage) SetExperimentalCompactSeqRanges(enabled bool) {
	if w := s.activeWriter(); w != nil {
		w.experimentalCompactSeqRanges.Store(enabled)
	}
}

// SetExperimentalGroupScanRangeWrites enables or disables opt-in group-writer routing for scan ranges.
func (s *SQLiteStorage) SetExperimentalGroupScanRangeWrites(enabled bool) {
	if w := s.activeWriter(); w != nil {
		w.experimentalGroupScanRangeWrites.Store(enabled)
	}
}
