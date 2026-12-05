package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"redcyberfox/pkg/events"
)

var (
	ErrInvalidScanStatus   = errors.New("INVALID_SCAN_STATUS")
	ErrScanStatusConflict  = errors.New("SCAN_STATUS_CONFLICT")
	ErrScanStatusNotExists = errors.New("SCAN_STATUS_NOT_FOUND")
)

// ScanStatusCommitOutcome describes PostgreSQL durability outcome for a single status item.
type ScanStatusCommitOutcome struct {
	Committed  []string
	Conflicted []events.ScanStatusRejectedItem
	Rejected   []events.ScanStatusRejectedItem
}

// StoredScanStatus represents a committed scan-status record fetched from PostgreSQL.
type StoredScanStatus struct {
	events.DurableScanStatus
	PayloadSHA256 string    `json:"payload_sha256"`
	CommittedAt   time.Time `json:"committed_at"`
}

// ScanStatusConflictRecord exposes sanitized conflict diagnostics for a tenant.
type ScanStatusConflictRecord struct {
	ConflictID            string    `json:"conflict_id"`
	StatusID              string    `json:"status_id"`
	TenantID              string    `json:"tenant_id"`
	DeviceID              string    `json:"device_id"`
	StreamGenerationID    string    `json:"stream_generation_id"`
	SourceEventID         string    `json:"source_event_id"`
	SourceSeqNo           int64     `json:"source_seq_no"`
	ExistingDeviceID      string    `json:"existing_device_id,omitempty"`
	ExistingPayloadSHA256 string    `json:"existing_payload_sha256,omitempty"`
	IncomingPayloadSHA256 string    `json:"incoming_payload_sha256"`
	IncomingScanStatus    string    `json:"incoming_scan_status"`
	ConflictReason        string    `json:"conflict_reason"`
	DetectedAt            time.Time `json:"detected_at"`
}

// PersistScanStatusBatch persists a device-scoped batch of scan statuses atomically into PostgreSQL.
// Only status_ids whose payloads committed (or were already durably committed identically) in
// detection_scan_statuses AFTER tx.Commit() succeeds are returned in Committed.
func (r *Repository) PersistScanStatusBatch(ctx context.Context, tenantID, deviceID string, statuses []events.DurableScanStatus) (*ScanStatusCommitOutcome, error) {
	if r == nil || r.pool == nil {
		return nil, fmt.Errorf("repository database pool unavailable")
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return nil, fmt.Errorf("%w: tenant_id and device_id are required", ErrInvalidScanStatus)
	}

	out := &ScanStatusCommitOutcome{
		Committed:  []string{},
		Conflicted: []events.ScanStatusRejectedItem{},
		Rejected:   []events.ScanStatusRejectedItem{},
	}
	if len(statuses) == 0 {
		return out, nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin scan status tx: %w", err)
	}
	defer tx.Rollback(ctx)

	seenCommitted := make(map[string]bool)

	for i := range statuses {
		item := statuses[i]
		if item.TenantID != tenantID || item.DeviceID != deviceID {
			out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{
				StatusID: item.StatusID,
				Reason:   "TENANT_OR_DEVICE_SCOPE_MISMATCH",
			})
			continue
		}
		if err := item.Validate(); err != nil {
			out.Rejected = append(out.Rejected, events.ScanStatusRejectedItem{
				StatusID: item.StatusID,
				Reason:   err.Error(),
			})
			continue
		}
		payloadSHA, err := item.PayloadSHA256()
		if err != nil {
			out.Rejected = append(out.Rejected, events.ScanStatusRejectedItem{
				StatusID: item.StatusID,
				Reason:   err.Error(),
			})
			continue
		}

		partialJSON, err := json.Marshal(item.PartialReasons)
		if err != nil {
			return nil, fmt.Errorf("marshal partial_reasons: %w", err)
		}
		errorsJSON, err := json.Marshal(item.Errors)
		if err != nil {
			return nil, fmt.Errorf("marshal errors: %w", err)
		}

		if _, err := tx.Exec(ctx, "SAVEPOINT sp_scan_status_item"); err != nil {
			return nil, fmt.Errorf("create scan status savepoint: %w", err)
		}

		res, insErr := tx.Exec(ctx, `
			INSERT INTO detection_scan_statuses (
				status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
				scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
				findings_count, partial_reasons, errors, duration_ms, payload_sha256
			) VALUES (
				$1::uuid, $2, $3, $4::uuid, $5::uuid, $6,
				$7, $8, $9, $10, $11,
				$12, $13::jsonb, $14::jsonb, $15, $16
			)
			ON CONFLICT (status_id) DO NOTHING
		`,
			item.StatusID, item.TenantID, item.DeviceID, item.StreamGenerationID, item.SourceEventID, item.SourceSeqNo,
			item.ScanStatus, item.TotalRules, item.RulesEvaluated, item.RulesSkipped, item.RulesTimedOut,
			item.FindingsCount, string(partialJSON), string(errorsJSON), item.DurationMS, payloadSHA,
		)

		if insErr != nil {
			var pgErr *pgconn.PgError
			if errors.As(insErr, &pgErr) && pgErr.Code == "23505" {
				if _, rbErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT sp_scan_status_item"); rbErr != nil {
					return nil, fmt.Errorf("rollback scan status savepoint: %w", rbErr)
				}
			} else {
				return nil, fmt.Errorf("insert scan status %s: %w", item.StatusID, insErr)
			}
		} else if _, relErr := tx.Exec(ctx, "RELEASE SAVEPOINT sp_scan_status_item"); relErr != nil {
			return nil, fmt.Errorf("release scan status savepoint: %w", relErr)
		}

		if insErr == nil && res.RowsAffected() == 1 {
			if !seenCommitted[item.StatusID] {
				seenCommitted[item.StatusID] = true
				out.Committed = append(out.Committed, item.StatusID)
			}
			continue
		}

		// Collision on status_id or (tenant_id, source_event_id): distinguish idempotent replay
		// from conflicting payload or tenant/device hijack.
		var exTenant, exDev, exSHA string
		lookupErr := tx.QueryRow(ctx, `
			SELECT tenant_id, device_id, payload_sha256
			FROM detection_scan_statuses
			WHERE status_id = $1::uuid
		`, item.StatusID).Scan(&exTenant, &exDev, &exSHA)
		if errors.Is(lookupErr, pgx.ErrNoRows) || errors.Is(lookupErr, sql.ErrNoRows) {
			lookupErr = tx.QueryRow(ctx, `
				SELECT tenant_id, device_id, payload_sha256
				FROM detection_scan_statuses
				WHERE tenant_id = $1 AND source_event_id = $2::uuid
			`, item.TenantID, item.SourceEventID).Scan(&exTenant, &exDev, &exSHA)
		}
		if lookupErr != nil {
			return nil, fmt.Errorf("lookup colliding scan status %s: %w", item.StatusID, lookupErr)
		}

		if exTenant == item.TenantID && exDev == item.DeviceID && exSHA == payloadSHA {
			if !seenCommitted[item.StatusID] {
				seenCommitted[item.StatusID] = true
				out.Committed = append(out.Committed, item.StatusID)
			}
			continue
		}

		reason := "STATUS_ID_PAYLOAD_CONFLICT"
		if exTenant != item.TenantID || exDev != item.DeviceID {
			reason = "STATUS_TENANT_OR_DEVICE_MISMATCH"
		}
		if err := recordScanStatusConflictTx(ctx, tx, &item, exTenant, exDev, exSHA, payloadSHA, reason); err != nil {
			return nil, err
		}
		out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{
			StatusID: item.StatusID,
			Reason:   reason,
		})
	}

	if err := r.invokeScanStatusBeforeCommitHook(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit scan status batch: %w", err)
	}
	return out, nil
}

func recordScanStatusConflictTx(
	ctx context.Context,
	tx pgx.Tx,
	item *events.DurableScanStatus,
	existingTenant, existingDevice, existingSHA, incomingSHA, reason string,
) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO scan_status_conflicts (
			conflict_id, status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
			existing_tenant_id, existing_device_id, existing_payload_sha256, incoming_payload_sha256,
			incoming_scan_status, conflict_reason
		) VALUES (
			$1::uuid, $2::uuid, $3, $4, $5::uuid, $6::uuid, $7,
			$8, $9, $10, $11,
			$12, $13
		)
		ON CONFLICT ON CONSTRAINT uq_scan_status_conflicts_tuple DO NOTHING
	`,
		uuid.New().String(),
		item.StatusID,
		item.TenantID,
		item.DeviceID,
		item.StreamGenerationID,
		item.SourceEventID,
		item.SourceSeqNo,
		existingTenant,
		existingDevice,
		existingSHA,
		incomingSHA,
		item.ScanStatus,
		reason,
	); err != nil {
		return fmt.Errorf("record scan status conflict %s: %w", item.StatusID, err)
	}
	return nil
}

// VerifyCommittedScanStatusReceipts queries committed PostgreSQL rows strictly scoped by
// (tenant_id, device_id, status_id) and returns only status_ids whose committed SHA-256 matches.
// Conflicting hashes are reported cleanly in Conflicted without leaking cross-tenant/device data.
func (r *Repository) VerifyCommittedScanStatusReceipts(
	ctx context.Context,
	tenantID, deviceID string,
	queries []events.ScanStatusReceiptQuery,
) (*ScanStatusCommitOutcome, error) {
	if r == nil || r.pool == nil {
		return nil, fmt.Errorf("repository database pool unavailable")
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(deviceID) == "" {
		return nil, fmt.Errorf("%w: tenant_id and device_id are required", ErrInvalidScanStatus)
	}

	out := &ScanStatusCommitOutcome{
		Committed:  []string{},
		Conflicted: []events.ScanStatusRejectedItem{},
		Rejected:   []events.ScanStatusRejectedItem{},
	}
	seenCommitted := make(map[string]bool)

	for _, q := range queries {
		parsedID, err := uuid.Parse(strings.TrimSpace(q.StatusID))
		if err != nil || parsedID == uuid.Nil || len(q.PayloadSHA256) != 64 {
			out.Rejected = append(out.Rejected, events.ScanStatusRejectedItem{
				StatusID: q.StatusID,
				Reason:   "invalid status_id or payload_sha256",
			})
			continue
		}
		canonID := strings.ToLower(parsedID.String())
		canonSHA := strings.ToLower(strings.TrimSpace(q.PayloadSHA256))

		var existingSHA string
		qErr := r.pool.QueryRow(ctx, `
			SELECT payload_sha256
			FROM detection_scan_statuses
			WHERE tenant_id = $1 AND device_id = $2 AND status_id = $3::uuid
		`, tenantID, deviceID, canonID).Scan(&existingSHA)
		if errors.Is(qErr, pgx.ErrNoRows) || errors.Is(qErr, sql.ErrNoRows) {
			continue
		}
		if qErr != nil {
			return nil, fmt.Errorf("verify scan status receipt %s: %w", canonID, qErr)
		}
		if existingSHA == canonSHA {
			if !seenCommitted[canonID] {
				seenCommitted[canonID] = true
				out.Committed = append(out.Committed, canonID)
			}
		} else {
			out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{
				StatusID: canonID,
				Reason:   "STATUS_ID_PAYLOAD_CONFLICT",
			})
		}
	}

	return out, nil
}

// GetCommittedScanStatus retrieves one durable scan status scoped strictly to (tenantID, deviceID, statusID).
func (r *Repository) GetCommittedScanStatus(ctx context.Context, tenantID, deviceID, statusID string) (*StoredScanStatus, error) {
	if tenantID == "" || deviceID == "" || statusID == "" {
		return nil, ErrScanStatusNotExists
	}
	if _, err := uuid.Parse(statusID); err != nil {
		return nil, ErrScanStatusNotExists
	}

	var st StoredScanStatus
	var partialJSON, errorsJSON []byte
	err := r.pool.QueryRow(ctx, `
		SELECT
			status_id::text, tenant_id, device_id, stream_generation_id::text, source_event_id::text, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, payload_sha256, committed_at
		FROM detection_scan_statuses
		WHERE tenant_id = $1 AND device_id = $2 AND status_id = $3::uuid
	`, tenantID, deviceID, statusID).Scan(
		&st.StatusID, &st.TenantID, &st.DeviceID, &st.StreamGenerationID, &st.SourceEventID, &st.SourceSeqNo,
		&st.ScanStatus, &st.TotalRules, &st.RulesEvaluated, &st.RulesSkipped, &st.RulesTimedOut,
		&st.FindingsCount, &partialJSON, &errorsJSON, &st.DurationMS, &st.PayloadSHA256, &st.CommittedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, sql.ErrNoRows) {
		return nil, ErrScanStatusNotExists
	}
	if err != nil {
		return nil, fmt.Errorf("query committed scan status: %w", err)
	}
	if err := json.Unmarshal(partialJSON, &st.PartialReasons); err != nil {
		return nil, fmt.Errorf("unmarshal partial_reasons: %w", err)
	}
	if err := json.Unmarshal(errorsJSON, &st.Errors); err != nil {
		return nil, fmt.Errorf("unmarshal errors: %w", err)
	}
	return &st, nil
}

// ListScanStatusConflicts lists conflict diagnostics strictly scoped to owning tenantID,
// hiding cross-tenant owner device/hash details when conflict involved cross-tenant hijack.
func (r *Repository) ListScanStatusConflicts(ctx context.Context, tenantID string, limit int) ([]ScanStatusConflictRecord, error) {
	if tenantID == "" {
		return nil, fmt.Errorf("%w: tenant_id is required", ErrInvalidScanStatus)
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := r.pool.Query(ctx, `
		SELECT
			conflict_id::text, status_id::text, tenant_id, device_id, stream_generation_id::text,
			source_event_id::text, source_seq_no, existing_tenant_id, existing_device_id,
			existing_payload_sha256, incoming_payload_sha256, incoming_scan_status, conflict_reason, detected_at
		FROM scan_status_conflicts
		WHERE tenant_id = $1
		ORDER BY detected_at DESC
		LIMIT $2
	`, tenantID, limit)
	if err != nil {
		return nil, fmt.Errorf("query scan status conflicts: %w", err)
	}
	defer rows.Close()

	var out []ScanStatusConflictRecord
	for rows.Next() {
		var rec ScanStatusConflictRecord
		var exTenant, exDev, exSHA string
		if err := rows.Scan(
			&rec.ConflictID, &rec.StatusID, &rec.TenantID, &rec.DeviceID, &rec.StreamGenerationID,
			&rec.SourceEventID, &rec.SourceSeqNo, &exTenant, &exDev,
			&exSHA, &rec.IncomingPayloadSHA256, &rec.IncomingScanStatus, &rec.ConflictReason, &rec.DetectedAt,
		); err != nil {
			return nil, err
		}
		if exTenant == tenantID {
			rec.ExistingDeviceID = exDev
			rec.ExistingPayloadSHA256 = exSHA
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}
