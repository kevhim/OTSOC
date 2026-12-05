package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
	"redcyberfox/server/internal/queue"
)

func main() {
	log.Println("Starting RedCyberFox Worker (Phase 1 Vertical Slice)")

	cfg := config.LoadConfig()

	// 1. Initialize Valkey
	ctxInit, cancelInit := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelInit()

	rdb, err := config.InitValkey(ctxInit, cfg.ValkeyAddr)
	if err != nil {
		log.Fatalf("Valkey Init Error: %v", err)
	}
	defer rdb.Close()

	// 2. Initialize PostgreSQL
	dbpool, err := config.InitDatabase(ctxInit, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Database Init Error: %v", err)
	}
	defer dbpool.Close()

	qKey, err := config.ParseQuarantineEncryptionKey(cfg.QuarantineEncryptionKey)
	if err != nil {
		log.Fatalf("Invalid Quarantine Encryption Configuration: %v", err)
	}
	repo, err := db.NewRepositoryWithQuarantineConfig(dbpool, qKey, cfg.RequireQuarantineEncrypt)
	if err != nil {
		log.Fatalf("Repository Init Error: %v", err)
	}

	// 3. Initialize Consumers (telemetry events + optional async scan-status stream)
	hostname, _ := os.Hostname()
	consumer := queue.NewConsumer(rdb, repo, "ot_events_stream", "worker_group", hostname)
	statusConsumer := queue.NewScanStatusConsumer(rdb, repo, queue.DefaultScanStatusStream, queue.DefaultScanStatusConsumerGroup, hostname)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle Graceful Shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-quit
		log.Println("Shutdown signal received, stopping consumers gracefully...")
		cancel() // This tells both consumer loops to stop accepting new work and exit
	}()

	// 4. Start processing both streams safely under graceful shutdown
	if err := runConsumers(ctx, cancel, consumer, statusConsumer); err != nil {
		rdb.Close()
		dbpool.Close()
		log.Fatalf("Consumer encountered fatal error: %v", err)
	}

	log.Println("Worker exited gracefully.")
}

func runConsumers(
	ctx context.Context,
	cancel context.CancelFunc,
	consumer *queue.Consumer,
	statusConsumer *queue.ScanStatusConsumer,
) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := consumer.Start(ctx); err != nil {
			errCh <- err
		}
	}()
	go func() {
		defer wg.Done()
		if err := statusConsumer.Start(ctx); err != nil {
			errCh <- err
		}
	}()

	go func() {
		wg.Wait()
		close(errCh)
	}()

	var firstErr error
	for err := range errCh {
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			cancel()
		}
	}
	return firstErr
}
