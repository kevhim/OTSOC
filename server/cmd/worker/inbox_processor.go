package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

// ProcessInboxItem processes a single claimed inbox item:
//  1. Validates JSON & event schema (permanent failures -> atomic server DLQ).
//  2. Atomically inserts into events AND marks ingestion_inbox completed
//     under lease_owner fencing.
//  3. Transient DB errors return the item to pending with bounded backoff.
func ProcessInboxItem(ctx context.Context, pool *pgxpool.Pool, item db.InboxItem, leaseOwner string) error {
	var ev events.CanonicalEvent
	if err := json.Unmarshal(item.PayloadJSON, &ev); err != nil {
		return db.DeadLetterInboxEvent(ctx, pool, item, leaseOwner, "permanent_json_error", err.Error())
	}
	if err := ev.Validate(); err != nil {
		return db.DeadLetterInboxEvent(ctx, pool, item, leaseOwner, "permanent_validation_error", err.Error())
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
		return err
	}
	defer tx.Rollback(ctx)

	metadataBytes, err := json.Marshal(ev.Metadata)
	if err != nil {
		metadataBytes = []byte("{}")
	}
	if ev.Metadata == nil {
		metadataBytes = []byte("{}")
	}

	identityStatus := "LEGACY_UNATTRIBUTED"
	var devID, genID interface{}
	if ev.DeviceID != "" && ev.StreamGenerationID != "" {
		identityStatus = "ATTESTED_STREAM"
		devID = ev.DeviceID
		genID = ev.StreamGenerationID
	}

	insertTag, err := tx.Exec(ctx, `
		INSERT INTO events (
			schema_version, event_id, tenant_id, site_id, device_id, stream_generation_id,
			seq_no, identity_status, occurred_at, received_at, source, category, action, severity, metadata
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10, NOW()), $11, $12, $13, $14, $15::jsonb)
		ON CONFLICT (tenant_id, event_id) DO NOTHING
	`, ev.SchemaVersion, ev.EventID, ev.TenantID, ev.SiteID, devID, genID,
		ev.SeqNo, identityStatus, ev.OccurredAt, ev.ReceivedAt, ev.Source, ev.Category, ev.Action, ev.Severity, string(metadataBytes))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "22P02" || pgErr.Code == "22021" || pgErr.Code == "23514") {
			_ = tx.Rollback(ctx)
			return db.DeadLetterInboxEvent(ctx, pool, item, leaseOwner, "permanent_pg_data_error", fmt.Sprintf("pg %s: %s", pgErr.Code, pgErr.Message))
		}
		_ = tx.Rollback(ctx)
		_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
		return err
	}

	if insertTag.RowsAffected() == 1 {
		if _, err := db.InsertPhase1AlertTx(ctx, tx, &ev); err != nil {
			_ = tx.Rollback(ctx)
			_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
			return err
		}
		if err := db.EnrichCanonicalEventOTContextTx(ctx, tx, &ev); err != nil {
			_ = tx.Rollback(ctx)
			_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
			return err
		}
		if err := db.EnrichModbusTransactionTx(ctx, tx, &ev); err != nil {
			_ = tx.Rollback(ctx)
			_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
			return err
		}
		if err := db.CorrelateAndAssessRiskTx(ctx, tx, &ev); err != nil {
			_ = tx.Rollback(ctx)
			_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
			return err
		}
		if err := db.EnrichIntelligenceTx(ctx, tx, &ev); err != nil {
			_ = tx.Rollback(ctx)
			_ = db.RetryInboxEvent(ctx, pool, item.TenantID, item.EventID, leaseOwner, err.Error(), 500*time.Millisecond)
			return err
		}
	}

	tag, err := tx.Exec(ctx, `
		UPDATE ingestion_inbox
		SET state = 'completed',
			completed_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL
		WHERE tenant_id = $1 AND event_id = $2 AND state = 'processing' AND lease_owner = $3
	`, item.TenantID, item.EventID, leaseOwner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return db.ErrStaleLease
	}

	return tx.Commit(ctx)
}

// RunInboxWorker polls PostgreSQL ingestion_inbox with bounded concurrency and
// processes claimed items until ctx is canceled.
func RunInboxWorker(ctx context.Context, pool *pgxpool.Pool, workerID string, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		items, err := db.ClaimPendingInboxEvents(ctx, pool, workerID, 30*time.Second, 16)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
		} else {
			for _, item := range items {
				if ctx.Err() != nil {
					return nil
				}
				_ = ProcessInboxItem(ctx, pool, item, workerID)
			}
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
