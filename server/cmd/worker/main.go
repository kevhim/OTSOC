package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
	"redcyberfox/server/internal/queue"
)

func main() {
	log.Println("Starting RedCyberFox Worker (Phase 1 Vertical Slice)")

	cfg := config.LoadConfig()

	// 1. Initialize Valkey (optional accelerator for scan-status stream; non-fatal for inbox polling)
	ctxInit, cancelInit := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelInit()

	rdb, err := config.InitValkey(ctxInit, cfg.ValkeyAddr)
	if err != nil {
		log.Printf("WARN: Valkey Init Error (continuing with PostgreSQL durable inbox polling): %v", err)
		rdb = nil
	} else {
		defer rdb.Close()
	}

	// 2. Initialize PostgreSQL
	if err := cfg.ValidateWorkerDatabaseConfig(); err != nil {
		log.Fatalf("invalid worker database configuration: %v", err)
	}
	dbpool, err := config.InitDatabase(ctxInit, cfg.WorkerDatabaseURL)
	if err != nil {
		log.Fatalf("Database Init Error: %v", err)
	}
	if err := config.VerifyDatabaseIdentity(ctxInit, dbpool, "otsoc_worker_role", cfg.DatabaseRoleSeparationRequired); err != nil {
		log.Fatalf("Database Identity Verification Error: %v", err)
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

	// 3. Initialize Authoritative Inbox Worker + optional scan-status stream consumer
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-default"
	}
	var statusConsumer *queue.ScanStatusConsumer
	if rdb != nil {
		statusConsumer = queue.NewScanStatusConsumer(rdb, repo, queue.DefaultScanStatusStream, queue.DefaultScanStatusConsumerGroup, hostname)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle Graceful Shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-quit
		log.Println("Shutdown signal received, stopping workers gracefully...")
		cancel()
	}()

	// 4. Start authoritative PostgreSQL inbox worker + optional scan-status consumer
	if err := runWorkers(ctx, cancel, dbpool, hostname, statusConsumer); err != nil {
		if rdb != nil {
			rdb.Close()
		}
		dbpool.Close()
		log.Fatalf("Worker encountered fatal error: %v", err)
	}

	log.Println("Worker exited gracefully.")
}

func runWorkers(
	ctx context.Context,
	cancel context.CancelFunc,
	dbpool *pgxpool.Pool,
	workerID string,
	statusConsumer *queue.ScanStatusConsumer,
) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := RunInboxWorker(ctx, dbpool, workerID, 250*time.Millisecond); err != nil {
			errCh <- err
		}
	}()
	if statusConsumer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := statusConsumer.Start(ctx); err != nil {
				errCh <- err
			}
		}()
	}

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
