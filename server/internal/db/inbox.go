package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

type AdmitOutcome int

const (
	AdmitAccepted AdmitOutcome = iota
	AdmitDuplicate
	AdmitConflict
)

var ErrStaleLease = errors.New("stale or expired inbox lease")

// PGInboxAdmitter adapts *pgxpool.Pool to api.InboxAdmitter.
type PGInboxAdmitter struct {
	pool *pgxpool.Pool
}

func NewPGInboxAdmitter(pool *pgxpool.Pool) *PGInboxAdmitter {
	return &PGInboxAdmitter{pool: pool}
}

func (a *PGInboxAdmitter) AdmitInboxEvent(ctx context.Context, ev *events.CanonicalEvent) (AdmitOutcome, string, error) {
	return AdmitInboxEvent(ctx, a.pool, ev)
}

type InboxItem struct {
	ID          int64
	TenantID    string
	EventID     string
	DeviceID    string
	PayloadHash string
	PayloadJSON []byte
	Attempt     int
}

// CanonicalEventHash computes a deterministic SHA-256 hash over the canonical
// event fields (excluding server-assigned ReceivedAt).
func CanonicalEventHash(ev *events.CanonicalEvent) (string, []byte, error) {
	if ev == nil {
		return "", nil, errors.New("nil event")
	}
	clone := *ev
	clone.ReceivedAt = time.Time{}
	b, err := json.Marshal(clone)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), b, nil
}

// AdmitInboxEvent durably admits an event into ingestion_inbox before HTTP 202.
func AdmitInboxEvent(ctx context.Context, pool *pgxpool.Pool, ev *events.CanonicalEvent) (AdmitOutcome, string, error) {
	hash, payloadJSON, err := CanonicalEventHash(ev)
	if err != nil {
		return AdmitConflict, "", err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return AdmitConflict, "", err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO ingestion_inbox (tenant_id, event_id, device_id, payload_hash, payload_json, state)
		VALUES ($1, $2, $3, $4, $5::jsonb, 'pending')
		ON CONFLICT (tenant_id, event_id) DO NOTHING
	`, ev.TenantID, ev.EventID, ev.DeviceID, hash, string(payloadJSON))
	if err != nil {
		return AdmitConflict, "", err
	}

	if tag.RowsAffected() == 1 {
		if err := tx.Commit(ctx); err != nil {
			return AdmitConflict, "", err
		}
		return AdmitAccepted, hash, nil
	}

	var existingHash string
	err = tx.QueryRow(ctx, `
		SELECT payload_hash FROM ingestion_inbox WHERE tenant_id = $1 AND event_id = $2
	`, ev.TenantID, ev.EventID).Scan(&existingHash)
	if err != nil {
		return AdmitConflict, "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return AdmitConflict, "", err
	}
	if existingHash == hash {
		return AdmitDuplicate, hash, nil
	}
	return AdmitConflict, hash, nil
}

// ClaimPendingInboxEvents atomically claims pending or lease-expired inbox rows
// using FOR UPDATE SKIP LOCKED.
func ClaimPendingInboxEvents(ctx context.Context, pool *pgxpool.Pool, workerID string, leaseDuration time.Duration, limit int) ([]InboxItem, error) {
	if limit <= 0 {
		limit = 32
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		WITH cte AS (
			SELECT id
			FROM ingestion_inbox
			WHERE (state = 'pending' AND next_retry_at <= NOW())
			   OR (state = 'processing' AND lease_expires_at < NOW())
			ORDER BY id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE ingestion_inbox i
		SET state = 'processing',
			lease_owner = $2,
			lease_expires_at = NOW() + ($3 * INTERVAL '1 millisecond'),
			attempt_count = i.attempt_count + 1
		FROM cte
		WHERE i.id = cte.id
		RETURNING i.id, i.tenant_id, i.event_id, i.device_id, i.payload_hash, i.payload_json::text, i.attempt_count
	`, limit, workerID, leaseDuration.Milliseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []InboxItem
	for rows.Next() {
		var it InboxItem
		var payloadText string
		if err := rows.Scan(&it.ID, &it.TenantID, &it.EventID, &it.DeviceID, &it.PayloadHash, &payloadText, &it.Attempt); err != nil {
			return nil, err
		}
		it.PayloadJSON = []byte(payloadText)
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return items, nil
}

// RenewInboxLease extends an active processing lease if leaseOwner still owns it.
func RenewInboxLease(ctx context.Context, pool *pgxpool.Pool, tenantID, eventID, leaseOwner string, leaseDuration time.Duration) error {
	tag, err := pool.Exec(ctx, `
		UPDATE ingestion_inbox
		SET lease_expires_at = NOW() + ($4 * INTERVAL '1 millisecond')
		WHERE tenant_id = $1 AND event_id = $2 AND state = 'processing' AND lease_owner = $3 AND lease_expires_at > NOW()
	`, tenantID, eventID, leaseOwner, leaseDuration.Milliseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleLease
	}
	return nil
}

// CompleteInboxEvent marks an inbox row as completed after event persistence,
// enforcing lease_owner fencing so a stale worker cannot overwrite a newer claim.
func CompleteInboxEvent(ctx context.Context, pool *pgxpool.Pool, tenantID, eventID, leaseOwner string) error {
	tag, err := pool.Exec(ctx, `
		UPDATE ingestion_inbox
		SET state = 'completed',
			completed_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL
		WHERE tenant_id = $1 AND event_id = $2 AND state = 'processing' AND lease_owner = $3
	`, tenantID, eventID, leaseOwner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleLease
	}
	return nil
}

// DeadLetterInboxEvent atomically records a permanent poison-event in server_event_dlq
// and transitions the inbox row to dead_lettered, enforcing lease_owner fencing.
func DeadLetterInboxEvent(ctx context.Context, pool *pgxpool.Pool, item InboxItem, leaseOwner, category, reason string) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		UPDATE ingestion_inbox
		SET state = 'dead_lettered',
			failure_category = $4,
			failure_reason = $5,
			completed_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL
		WHERE tenant_id = $1 AND event_id = $2 AND state = 'processing' AND lease_owner = $3
	`, item.TenantID, item.EventID, leaseOwner, category, reason)
	if err != nil {
		return fmt.Errorf("update ingestion_inbox dead_lettered: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleLease
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO server_event_dlq (tenant_id, event_id, device_id, payload_hash, payload_json, failure_category, failure_reason)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)
		ON CONFLICT (tenant_id, event_id) DO NOTHING
	`, item.TenantID, item.EventID, item.DeviceID, item.PayloadHash, string(item.PayloadJSON), category, reason)
	if err != nil {
		return fmt.Errorf("insert server_event_dlq: %w", err)
	}

	return tx.Commit(ctx)
}

// RetryInboxEvent returns a transiently failed inbox item to pending with backoff,
// enforcing lease_owner fencing.
func RetryInboxEvent(ctx context.Context, pool *pgxpool.Pool, tenantID, eventID, leaseOwner, reason string, backoff time.Duration) error {
	tag, err := pool.Exec(ctx, `
		UPDATE ingestion_inbox
		SET state = 'pending',
			next_retry_at = NOW() + ($4 * INTERVAL '1 millisecond'),
			lease_owner = NULL,
			lease_expires_at = NULL,
			failure_reason = $5
		WHERE tenant_id = $1 AND event_id = $2 AND state = 'processing' AND lease_owner = $3
	`, tenantID, eventID, leaseOwner, backoff.Milliseconds(), reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStaleLease
	}
	return nil
}
