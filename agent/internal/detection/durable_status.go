package detection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

var (
	// ErrScanStatusNotFound indicates no terminal scan status has been recorded for the requested event.
	ErrScanStatusNotFound               = errors.New("scan status not found")
	ErrScanStatusCompacted              = interfaces.ErrScanStatusCompacted
	ErrScanStatusMissingOrInterrupted   = interfaces.ErrScanStatusMissingOrInterrupted
	ErrScanStatusPendingScan            = interfaces.ErrScanStatusPendingScan
	ErrScanStatusPrunedUnscanned        = interfaces.ErrScanStatusPrunedUnscanned
	ErrScanStatusNonScannable           = interfaces.ErrScanStatusNonScannable
	ErrScanStatusLegacyUnresolved       = interfaces.ErrScanStatusLegacyUnresolved
	ErrScanStatusUnavailableOrCompacted = interfaces.ErrScanStatusUnavailableOrCompacted

	schemaMu       sync.RWMutex
	initializedDBs = make(map[*sql.DB]bool)
)

// ScanStatusRecorder is an optional interface that storage implementations can satisfy
// to support specialized in-memory or custom scan status recording.
type ScanStatusRecorder interface {
	RecordScanStatus(ctx context.Context, res *ScanResult) error
}

// ScanStatusReader is an optional interface that storage implementations can satisfy
// to support specialized in-memory or custom scan status reading.
type ScanStatusReader interface {
	GetScanStatus(ctx context.Context, tenantID, sourceEventID string) (*ScanResult, error)
}

// sqlDBProvider exposes the underlying *sql.DB handle for SQLite storage.
type sqlDBProvider interface {
	GetDB() *sql.DB
}

// EnsureScanStatusSchema creates the detection_scan_status table and index if they do not exist.
// Thread-safe and cached per *sql.DB instance to prevent redundant DDL execution on every event.
func EnsureScanStatusSchema(ctx context.Context, sqlDB *sql.DB) error {
	schemaMu.RLock()
	if initializedDBs[sqlDB] {
		schemaMu.RUnlock()
		return nil
	}
	schemaMu.RUnlock()

	schemaMu.Lock()
	defer schemaMu.Unlock()

	if initializedDBs[sqlDB] {
		return nil
	}

	schema := `
CREATE TABLE IF NOT EXISTS detection_scan_status (
    status_id TEXT PRIMARY KEY,
    source_event_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    scan_status TEXT NOT NULL,
    total_rules INTEGER NOT NULL,
    rules_evaluated INTEGER NOT NULL,
    rules_skipped INTEGER NOT NULL,
    rules_timed_out INTEGER NOT NULL,
    findings_count INTEGER NOT NULL,
    partial_reasons TEXT NOT NULL,
    errors TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tenant_id, source_event_id)
);

-- Redundant index cleanup: UNIQUE(tenant_id, source_event_id) already creates the lookup index.
DROP INDEX IF EXISTS idx_detection_scan_status_lookup;
`
	_, err := sqlDB.ExecContext(ctx, schema)
	if err != nil {
		return fmt.Errorf("failed to ensure detection_scan_status schema: %w", err)
	}

	initializedDBs[sqlDB] = true
	return nil
}

// StoreScanStatusSQL writes a terminal ScanResult into the SQLite detection_scan_status table.
// Idempotency: Repeated evaluations of the same event update the terminal record safely.
func StoreScanStatusSQL(ctx context.Context, sqlDB *sql.DB, res *ScanResult) error {
	if err := EnsureScanStatusSchema(ctx, sqlDB); err != nil {
		return err
	}

	partialReasons := res.PartialReasons
	if partialReasons == nil {
		partialReasons = []string{}
	}
	partialReasonsBytes, err := json.Marshal(partialReasons)
	if err != nil {
		return fmt.Errorf("failed to marshal partial_reasons: %w", err)
	}

	errs := res.Errors
	if errs == nil {
		errs = []string{}
	}
	errorsBytes, err := json.Marshal(errs)
	if err != nil {
		return fmt.Errorf("failed to marshal errors: %w", err)
	}

	statusID := DeterministicScanStatusID(res.TenantID, res.SourceEventID)

	boundsCandidate := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           res.TenantID,
		DeviceID:           res.DeviceID,
		StreamGenerationID: res.StreamGenerationID,
		SourceEventID:      res.SourceEventID,
		SourceSeqNo:        res.SeqNo,
		ScanStatus:         string(res.Status),
		TotalRules:         res.TotalRules,
		RulesEvaluated:     res.RulesEvaluated,
		RulesSkipped:       res.RulesSkipped,
		RulesTimedOut:      res.RulesTimedOut,
		FindingsCount:      res.FindingsCount,
		PartialReasons:     partialReasons,
		Errors:             errs,
		DurationMS:         res.ScanDuration.Milliseconds(),
	}
	if bErr := boundsCandidate.CheckBounds(); bErr != nil {
		return bErr
	}

	query := `
INSERT INTO detection_scan_status (
    status_id, source_event_id, tenant_id, scan_status,
    total_rules, rules_evaluated, rules_skipped, rules_timed_out,
    findings_count, partial_reasons, errors, duration_ms, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
ON CONFLICT(tenant_id, source_event_id) DO UPDATE SET
    scan_status = excluded.scan_status,
    total_rules = excluded.total_rules,
    rules_evaluated = excluded.rules_evaluated,
    rules_skipped = excluded.rules_skipped,
    rules_timed_out = excluded.rules_timed_out,
    findings_count = excluded.findings_count,
    partial_reasons = excluded.partial_reasons,
    errors = excluded.errors,
    duration_ms = excluded.duration_ms,
    created_at = CURRENT_TIMESTAMP;
`
	_, err = sqlDB.ExecContext(ctx, query,
		statusID,
		res.SourceEventID,
		res.TenantID,
		string(res.Status),
		res.TotalRules,
		res.RulesEvaluated,
		res.RulesSkipped,
		res.RulesTimedOut,
		res.FindingsCount,
		string(partialReasonsBytes),
		string(errorsBytes),
		res.ScanDuration.Milliseconds(),
	)
	if err != nil {
		return fmt.Errorf("failed to store detection scan status: %w", err)
	}
	return nil
}

// QueryScanStatusSQL retrieves the ScanResult for a source event from the SQLite detection_scan_status table.
func QueryScanStatusSQL(ctx context.Context, sqlDB *sql.DB, tenantID, sourceEventID string) (*ScanResult, error) {
	row := sqlDB.QueryRowContext(ctx, `
SELECT status_id, source_event_id, tenant_id, scan_status,
       total_rules, rules_evaluated, rules_skipped, rules_timed_out,
       findings_count, partial_reasons, errors, duration_ms
FROM detection_scan_status
WHERE tenant_id = ? AND source_event_id = ?
`, tenantID, sourceEventID)

	var statusID, srcEvID, tID, statusStr string
	var totalRules, evaluated, skipped, timedOut, findingsCount int
	var partialReasonsJSON, errorsJSON string
	var durationMS int64

	err := row.Scan(
		&statusID, &srcEvID, &tID, &statusStr,
		&totalRules, &evaluated, &skipped, &timedOut,
		&findingsCount, &partialReasonsJSON, &errorsJSON, &durationMS,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrScanStatusNotFound
		}
		return nil, fmt.Errorf("failed to query scan status: %w", err)
	}

	var partialReasons []string
	if partialReasonsJSON != "" {
		if err := json.Unmarshal([]byte(partialReasonsJSON), &partialReasons); err != nil {
			return nil, fmt.Errorf("failed to decode partial_reasons JSON: %w", err)
		}
	}
	if partialReasons == nil {
		partialReasons = make([]string, 0)
	}

	var errs []string
	if errorsJSON != "" {
		if err := json.Unmarshal([]byte(errorsJSON), &errs); err != nil {
			return nil, fmt.Errorf("failed to decode errors JSON: %w", err)
		}
	}
	if errs == nil {
		errs = make([]string, 0)
	}

	return &ScanResult{
		Status:         ScanStatus(statusStr),
		SourceEventID:  srcEvID,
		TenantID:       tID,
		TotalRules:     totalRules,
		RulesEvaluated: evaluated,
		RulesSkipped:   skipped,
		RulesTimedOut:  timedOut,
		FindingsCount:  findingsCount,
		PartialReasons: partialReasons,
		ScanDuration:   time.Duration(durationMS) * time.Millisecond,
		Errors:         errs,
	}, nil
}

func scanStatusRecordFromResult(res *ScanResult) *interfaces.ScanStatusRecord {
	if res == nil {
		return nil
	}
	return &interfaces.ScanStatusRecord{
		Status:             string(res.Status),
		SourceEventID:      res.SourceEventID,
		TenantID:           res.TenantID,
		DeviceID:           res.DeviceID,
		StreamGenerationID: res.StreamGenerationID,
		SeqNo:              res.SeqNo,
		TotalRules:         res.TotalRules,
		RulesEvaluated:     res.RulesEvaluated,
		RulesSkipped:       res.RulesSkipped,
		RulesTimedOut:      res.RulesTimedOut,
		FindingsCount:      res.FindingsCount,
		PartialReasons:     res.PartialReasons,
		DurationMS:         res.ScanDuration.Milliseconds(),
		Errors:             res.Errors,
	}
}

// RecordDurableScanStatus persists the ScanResult using the provided storage interface.
// Production storage implementations satisfying interfaces.ScanStatusStore serialize status
// persistence under storage locks and enforce unified disk quota accounting.
func RecordDurableScanStatus(ctx context.Context, db interfaces.Storage, res *ScanResult) error {
	if recorder, ok := db.(ScanStatusRecorder); ok {
		return recorder.RecordScanStatus(ctx, res)
	}

	if statusStore, ok := db.(interfaces.ScanStatusStore); ok && res != nil {
		return statusStore.StoreScanStatus(ctx, scanStatusRecordFromResult(res))
	}

	provider, ok := db.(sqlDBProvider)
	if ok && provider.GetDB() != nil {
		return StoreScanStatusSQL(ctx, provider.GetDB(), res)
	}

	return fmt.Errorf("storage does not provide sql.DB or ScanStatusRecorder")
}

// GetDurableScanStatus retrieves the terminal ScanResult for a source event from storage.
// Downstream visibility: GetDurableScanStatus provides authoritative, tenant-scoped
// programmatic retrieval of detection scan outcomes from local storage. In Phase 4,
// this status is consumed locally by agent diagnostics and qualification harnesses;
// it is not yet forwarded to the server API or web dashboard. If no scan status was
// recorded for the event, ErrScanStatusNotFound is returned, preserving explicit
// separation from a complete evaluation with zero findings (StatusCompleteNoFindings).
func GetDurableScanStatus(ctx context.Context, db interfaces.Storage, tenantID, sourceEventID string) (*ScanResult, error) {
	if reader, ok := db.(ScanStatusReader); ok {
		return reader.GetScanStatus(ctx, tenantID, sourceEventID)
	}

	if statusStore, ok := db.(interfaces.ScanStatusStore); ok {
		rec, err := statusStore.GetScanStatusRecord(ctx, tenantID, sourceEventID)
		if err != nil {
			if errors.Is(err, interfaces.ErrScanStatusNotFound) {
				if errors.Is(err, interfaces.ErrScanStatusMissingOrInterrupted) ||
					errors.Is(err, interfaces.ErrScanStatusPendingScan) ||
					errors.Is(err, interfaces.ErrScanStatusPrunedUnscanned) ||
					errors.Is(err, interfaces.ErrScanStatusNonScannable) ||
					errors.Is(err, interfaces.ErrScanStatusLegacyUnresolved) {
					return nil, fmt.Errorf("%w: %w", ErrScanStatusNotFound, err)
				}
				return nil, ErrScanStatusNotFound
			}
			return nil, err
		}
		return &ScanResult{
			Status:             ScanStatus(rec.Status),
			SourceEventID:      rec.SourceEventID,
			TenantID:           rec.TenantID,
			DeviceID:           rec.DeviceID,
			StreamGenerationID: rec.StreamGenerationID,
			SeqNo:              rec.SeqNo,
			TotalRules:         rec.TotalRules,
			RulesEvaluated:     rec.RulesEvaluated,
			RulesSkipped:       rec.RulesSkipped,
			RulesTimedOut:      rec.RulesTimedOut,
			FindingsCount:      rec.FindingsCount,
			PartialReasons:     rec.PartialReasons,
			ScanDuration:       time.Duration(rec.DurationMS) * time.Millisecond,
			Errors:             rec.Errors,
		}, nil
	}

	provider, ok := db.(sqlDBProvider)
	if ok && provider.GetDB() != nil {
		return QueryScanStatusSQL(ctx, provider.GetDB(), tenantID, sourceEventID)
	}

	return nil, fmt.Errorf("storage does not provide sql.DB or ScanStatusReader")
}

// LookupDurableScanStatus retrieves structured Slice 4 scan-status outcome semantics
// when backed by a storage engine implementing interfaces.ScanStatusLookupProvider.
func LookupDurableScanStatus(ctx context.Context, db interfaces.Storage, tenantID, sourceEventID string) (*interfaces.ScanStatusLookup, error) {
	if lookupStore, ok := db.(interfaces.ScanStatusLookupProvider); ok {
		return lookupStore.LookupScanStatus(ctx, tenantID, sourceEventID)
	}
	res, err := GetDurableScanStatus(ctx, db, tenantID, sourceEventID)
	if err != nil {
		if errors.Is(err, ErrScanStatusCompacted) {
			return &interfaces.ScanStatusLookup{
				Outcome:       interfaces.ScanStatusOutcomeCompacted,
				SourceEventID: sourceEventID,
				TenantID:      tenantID,
			}, nil
		}
		if errors.Is(err, ErrScanStatusUnavailableOrCompacted) {
			return &interfaces.ScanStatusLookup{
				Outcome:       interfaces.ScanStatusOutcomeUnavailableOrCompacted,
				SourceEventID: sourceEventID,
				TenantID:      tenantID,
			}, nil
		}
		if errors.Is(err, ErrScanStatusNotFound) {
			return &interfaces.ScanStatusLookup{
				Outcome:       interfaces.ScanStatusOutcomeNotFound,
				SourceEventID: sourceEventID,
				TenantID:      tenantID,
			}, nil
		}
		return nil, err
	}
	return &interfaces.ScanStatusLookup{
		Outcome:            interfaces.ScanStatusOutcomeFound,
		SourceEventID:      res.SourceEventID,
		TenantID:           res.TenantID,
		DeviceID:           res.DeviceID,
		StreamGenerationID: res.StreamGenerationID,
		SeqNo:              res.SeqNo,
		Record: &interfaces.ScanStatusRecord{
			StatusID:           DeterministicScanStatusID(res.TenantID, res.SourceEventID),
			Status:             string(res.Status),
			SourceEventID:      res.SourceEventID,
			TenantID:           res.TenantID,
			DeviceID:           res.DeviceID,
			StreamGenerationID: res.StreamGenerationID,
			SeqNo:              res.SeqNo,
			TotalRules:         res.TotalRules,
			RulesEvaluated:     res.RulesEvaluated,
			RulesSkipped:       res.RulesSkipped,
			RulesTimedOut:      res.RulesTimedOut,
			FindingsCount:      res.FindingsCount,
			PartialReasons:     res.PartialReasons,
			DurationMS:         res.ScanDuration.Milliseconds(),
			Errors:             res.Errors,
		},
	}, nil
}
