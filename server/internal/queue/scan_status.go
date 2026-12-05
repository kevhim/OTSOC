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
	DefaultScanStatusStream        = "ot_scan_status_stream"
	DefaultScanStatusConsumerGroup = "worker_status_group"
)

// ScanStatusProducer queues device-scoped scan-status batches onto Valkey Streams.
// Publishing to Valkey does NOT constitute database durability or acknowledgement.
type ScanStatusProducer struct {
	client *redis.Client
	stream string
}

func NewScanStatusProducer(client *redis.Client, stream string) *ScanStatusProducer {
	if stream == "" {
		stream = DefaultScanStatusStream
	}
	return &ScanStatusProducer{
		client: client,
		stream: stream,
	}
}

func (p *ScanStatusProducer) PublishScanStatusBatch(ctx context.Context, tenantID string, req events.ScanStatusBatchRequest) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("valkey client unavailable")
	}
	env := struct {
		TenantID string                        `json:"tenant_id"`
		Request  events.ScanStatusBatchRequest `json:"request"`
	}{
		TenantID: tenantID,
		Request:  req,
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal scan status queue payload: %w", err)
	}
	if err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: p.stream,
		Values: map[string]interface{}{
			"payload": raw,
		},
	}).Err(); err != nil {
		return fmt.Errorf("publish scan status batch to valkey stream %s: %w", p.stream, err)
	}
	return nil
}

// ScanStatusConsumer processes scan-status batches from Valkey with XAUTOCLAIM PEL recovery,
// acknowledging Valkey stream entries ONLY AFTER PostgreSQL tx.Commit() succeeds.
type ScanStatusConsumer struct {
	client           *redis.Client
	repo             *db.Repository
	stream           string
	group            string
	consumer         string
	recoveryInterval time.Duration
	minIdleTime      time.Duration
	testBeforeXAck   func(msgID string, outcome *db.ScanStatusCommitOutcome)
}

func NewScanStatusConsumer(client *redis.Client, repo *db.Repository, stream, group, consumer string) *ScanStatusConsumer {
	if stream == "" {
		stream = DefaultScanStatusStream
	}
	if group == "" {
		group = DefaultScanStatusConsumerGroup
	}
	return &ScanStatusConsumer{
		client:           client,
		repo:             repo,
		stream:           stream,
		group:            group,
		consumer:         consumer,
		recoveryInterval: RecoveryInterval,
		minIdleTime:      MinIdleTime,
	}
}

func (c *ScanStatusConsumer) Start(ctx context.Context) error {
	err := c.client.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}

	if err := c.recoverPending(ctx); err != nil && ctx.Err() == nil {
		log.Printf("Initial scan-status pending recovery failed: %v", err)
	}
	if ctx.Err() != nil {
		return nil
	}

	recInterval := c.recoveryInterval
	if recInterval <= 0 {
		recInterval = RecoveryInterval
	}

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
					log.Printf("Scan-status PEL recovery error: %v", err)
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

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
			if errors.Is(err, redis.Nil) {
				continue
			}
			log.Printf("Scan-status XReadGroup error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}

		for _, s := range streams {
			for _, msg := range s.Messages {
				c.processMessage(ctx, msg)
			}
		}
	}
}

func (c *ScanStatusConsumer) recoverPending(ctx context.Context) error {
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
			if len(msg.Values) == 0 {
				_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
				continue
			}
			c.processMessage(ctx, msg)
		}

		if nextStart == "" || nextStart == "0-0" || (nextStart == start && len(claimed) == 0) {
			break
		}
		start = nextStart
	}
	return nil
}

func (c *ScanStatusConsumer) processMessage(ctx context.Context, msg redis.XMessage) {
	raw, ok := msg.Values["payload"].(string)
	if !ok {
		log.Printf("Invalid scan-status Valkey payload type for msg %s, ACKing poison", msg.ID)
		_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
		return
	}

	var env struct {
		TenantID string                        `json:"tenant_id"`
		Request  events.ScanStatusBatchRequest `json:"request"`
	}
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		log.Printf("Malformed scan-status Valkey message %s, ACKing poison: %v", msg.ID, err)
		_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
		return
	}

	out, err := c.repo.PersistScanStatusBatch(ctx, env.TenantID, env.Request.DeviceID, env.Request.Statuses)
	if err != nil {
		if errors.Is(err, db.ErrInvalidScanStatus) {
			log.Printf("Invalid scan-status batch metadata for msg %s, ACKing permanent rejection: %v", msg.ID, err)
			_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
			return
		}
		// Database persistence failed before commit; MUST NOT XAck so XAUTOCLAIM redelivers safely.
		log.Printf("Scan-status PostgreSQL persistence failed for msg %s: %v (leaving un-ACKed in PEL)", msg.ID, err)
		return
	}

	if c.testBeforeXAck != nil {
		c.testBeforeXAck(msg.ID, out)
	}
	if ctx.Err() != nil {
		return
	}
	_ = c.client.XAck(ctx, c.stream, c.group, msg.ID).Err()
}
