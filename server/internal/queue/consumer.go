package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

const (
	RecoveryInterval       = 1 * time.Minute
	MinIdleTime            = 1 * time.Minute
	RecoveryBatchSize      = 100
	maxRecoveryBatchesPass = 100
)

type Consumer struct {
	client           *redis.Client
	repo             *db.Repository
	stream           string
	group            string
	consumer         string
	recoveryInterval time.Duration
	minIdleTime      time.Duration
	testBeforeXAck   func(msgID string, ev *events.CanonicalEvent, conflictErr error)
}

func NewConsumer(client *redis.Client, repo *db.Repository, stream, group, consumer string) *Consumer {
	return &Consumer{
		client:           client,
		repo:             repo,
		stream:           stream,
		group:            group,
		consumer:         consumer,
		recoveryInterval: RecoveryInterval,
		minIdleTime:      MinIdleTime,
	}
}

// Start begins processing the Valkey stream using At-Least-Once delivery.
// ACK ONLY happens AFTER Postgres commit succeeds.
func (c *Consumer) Start(ctx context.Context) error {
	// Initialize group (ignore if exists)
	err := c.client.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}

	// Recover eligible unACKed messages immediately after a restart; don't
	// defer the first recovery until the minute-long ticker fires.
	if err := c.recoverPending(ctx); err != nil && ctx.Err() == nil {
		log.Printf("Initial pending recovery failed: %v", err)
	}
	if ctx.Err() != nil {
		return nil
	}

	recInterval := c.recoveryInterval
	if recInterval <= 0 {
		recInterval = RecoveryInterval
	}

	// 1. Recover pending messages continuously in background
	var recWG sync.WaitGroup
	defer recWG.Wait()
	recWG.Add(1)
	go func() {
		defer recWG.Done()
		ticker := time.NewTicker(recInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := c.recoverPending(ctx); err != nil && ctx.Err() == nil {
					log.Printf("Error recovering pending messages: %v", err)
				}
			}
		}
	}()

	// 2. Main processing loop
	log.Printf("Starting worker processing on stream %s", c.stream)
	for {
		select {
		case <-ctx.Done():
			log.Println("Context done, stopping consumer")
			return nil
		default:
		}

		// Read new messages from group
		streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: c.consumer,
			Streams:  []string{c.stream, ">"},
			Count:    10,
			Block:    2 * time.Second,
		}).Result()

		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, redis.Nil) { // No new messages
				continue
			}
			// Transient network failure
			log.Printf("XReadGroup error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				c.processMessage(ctx, msg, 0, 0)
			}
		}
	}
}

// recoverPending reclaims and reprocesses unACKed PEL entries whose idle time >= minIdle
// across both the active consumer (transient DB/quarantine failure recovery) and crashed
// peer consumers via Valkey XAUTOCLAIM.
func (c *Consumer) recoverPending(ctx context.Context) error {
	log.Println("Checking for pending (unACKed) messages...")

	minIdle := c.minIdleTime
	if minIdle <= 0 {
		minIdle = MinIdleTime
	}

	start := "0-0"
	for pass := 0; pass < maxRecoveryBatchesPass; pass++ {
		if ctx.Err() != nil {
			return nil
		}
		claimed, nextStart, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   c.stream,
			Group:    c.group,
			Consumer: c.consumer,
			MinIdle:  minIdle,
			Start:    start,
			Count:    RecoveryBatchSize,
		}).Result()
		if err != nil {
			return err
		}

		for _, msg := range claimed {
			if ctx.Err() != nil {
				return nil
			}
			// Reclaimed tombstone entries (already XDEL'd from stream) hold empty Values; ACK cleanly.
			if len(msg.Values) == 0 {
				_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
				continue
			}
			log.Printf("Reclaimed pending message %s via XAUTOCLAIM (consumer=%s)", msg.ID, c.consumer)
			c.processMessage(ctx, msg, 1, minIdle)
		}

		if nextStart == "" || nextStart == "0-0" || (nextStart == start && len(claimed) == 0) {
			break
		}
		start = nextStart
	}
	return nil
}

func (c *Consumer) sendToDLQ(ctx context.Context, msgID string, payload string, reason string, fType string, retryCount int64, idle time.Duration) error {
	now := time.Now().UTC()
	firstFailure := now.Add(-idle)

	err := c.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "ot_events_dlq",
		Values: map[string]interface{}{
			"original_stream":         c.stream,
			"original_message_id":     msgID,
			"original_payload":        payload,
			"failure_reason":          reason,
			"failure_type":            fType,
			"first_failure_timestamp": firstFailure.Format(time.RFC3339),
			"last_failure_timestamp":  now.Format(time.RFC3339),
			"retry_count":             retryCount,
		},
	}).Err()
	return err
}

func conflictDLQPayload(ev *events.CanonicalEvent, conflictID, conflictReason string) string {
	if ev == nil {
		return "{}"
	}
	m := map[string]interface{}{
		"event_id":             ev.EventID,
		"tenant_id":            ev.TenantID,
		"device_id":            ev.DeviceID,
		"stream_generation_id": ev.StreamGenerationID,
		"seq_no":               ev.SeqNo,
		"source":               ev.Source,
		"category":             ev.Category,
		"severity":             ev.Severity,
	}
	if conflictID != "" {
		m["conflict_id"] = conflictID
	}
	if conflictReason != "" {
		m["conflict_reason"] = conflictReason
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func (c *Consumer) processMessage(ctx context.Context, msg redis.XMessage, retryCount int64, idle time.Duration) {
	dataRaw, ok := msg.Values["payload"].(string)
	if !ok {
		log.Printf("Invalid payload type for message %s, ACKing as poison", msg.ID)
		if err := c.sendToDLQ(ctx, msg.ID, fmt.Sprintf("%v", msg.Values["payload"]), "payload not a string", "unmarshal", retryCount, idle); err == nil {
			c.client.XAck(ctx, c.stream, c.group, msg.ID)
		}
		return
	}

	ev, err := events.Deserialize([]byte(dataRaw))
	if err != nil {
		log.Printf("Failed to deserialize event %s, ACKing as poison: %v", msg.ID, err)
		if err := c.sendToDLQ(ctx, msg.ID, dataRaw, err.Error(), "unmarshal", retryCount, idle); err == nil {
			c.client.XAck(ctx, c.stream, c.group, msg.ID)
		}
		return
	}

	if err := ev.Validate(); err != nil {
		log.Printf("Failed to validate event %s, ACKing as poison: %v", msg.ID, err)
		if err := c.sendToDLQ(ctx, msg.ID, dataRaw, err.Error(), "validation", retryCount, idle); err == nil {
			c.client.XAck(ctx, c.stream, c.group, msg.ID)
		}
		return
	}

	// At-least-once delivery + Idempotent Persistence
	_, err = c.repo.PersistEvent(ctx, ev)
	if err != nil {
		if errors.Is(err, db.ErrStreamGenerationConflict) || errors.Is(err, db.ErrInvalidStreamIdentity) {
			var conflictErr *db.StreamGenerationConflictError
			var conflictID, reason string
			if errors.As(err, &conflictErr) {
				conflictID = conflictErr.ConflictID
				reason = conflictErr.Reason
			}
			log.Printf("Quarantining stream identity conflict for event %s (msg: %s, conflict_id=%s device=%s gen=%s seq=%d): %v",
				ev.EventID, msg.ID, conflictID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, err)
			summary := conflictDLQPayload(ev, conflictID, reason)
			failureType := "stream_generation_conflict"
			if errors.Is(err, db.ErrInvalidStreamIdentity) {
				failureType = "invalid_stream_identity"
			}
			if dlqErr := c.sendToDLQ(ctx, msg.ID, summary, err.Error(), failureType, retryCount, idle); dlqErr == nil {
				if c.testBeforeXAck != nil {
					c.testBeforeXAck(msg.ID, ev, err)
				}
				if ctx.Err() != nil {
					return
				}
				c.client.XAck(ctx, c.stream, c.group, msg.ID)
			}
			return
		}
		// Postgres persistence or conflict-quarantine failed! We MUST NOT DLQ and MUST NOT ACK.
		// Message remains un-ACKed in Valkey PEL for automatic redelivery.
		log.Printf("Persistence/quarantine failed for %s (msg: %s): %v. Will not ACK.", ev.EventID, msg.ID, err)
		return
	}

	// 3. ACK ONLY after successful persistence
	if err := c.client.XAck(ctx, c.stream, c.group, msg.ID).Err(); err != nil {
		log.Printf("Failed to ACK message %s: %v", msg.ID, err)
	} else {
		log.Printf("Successfully processed and ACKed msg %s (event %s)", msg.ID, ev.EventID)
	}
}
