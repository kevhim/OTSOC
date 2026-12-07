package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
	"redcyberfox/server/internal/queue"
)

func main() {
	log.Println("Starting RedCyberFox API Server (Phase 1 Vertical Slice)")

	cfg := config.LoadConfig()

	// 1. Initialize Valkey
	ctx, cancelInit := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelInit()

	rdb, err := config.InitValkey(ctx, cfg.ValkeyAddr)
	if err != nil {
		log.Fatalf("Valkey Init Error: %v", err)
	}
	defer rdb.Close()

	producer := queue.NewProducer(rdb, "ot_events_stream")

	// 2. Initialize PostgreSQL
	dbpool, err := config.InitDatabase(ctx, cfg.DatabaseURL)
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

	// 3. Initialize Handlers
	ingestHandler := api.NewIngestHandler(producer)
	readHandler := api.NewReadHandler(dbpool)
	scanStatusHandler := api.NewScanStatusHandler(repo)
	scanStatusReceiptHandler := api.NewScanStatusReceiptHandler(repo)
	retentionReadinessHandler := api.NewRetentionReadinessHandler(repo)

	mux := newServerMux(
		ingestHandler,
		scanStatusHandler,
		scanStatusReceiptHandler,
		retentionReadinessHandler,
		readHandler,
	)

	server := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// 4. Graceful Shutdown
	go func() {
		log.Printf("Server listening on %s\n", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ListenAndServe error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Finish in-flight requests
	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}

	rdb.Close()
	log.Println("Server exiting")
}

func newServerMux(
	ingestHandler http.Handler,
	scanStatusHandler http.Handler,
	scanStatusReceiptHandler http.Handler,
	retentionReadinessHandler http.Handler,
	readHandler *api.ReadHandler,
) *http.ServeMux {
	mux := http.NewServeMux()
	if ingestHandler != nil {
		mux.Handle("/v1/ingest", ingestHandler)
	}
	if scanStatusHandler != nil {
		mux.Handle("/v1/scan-statuses", scanStatusHandler)
	}
	if scanStatusReceiptHandler != nil {
		mux.Handle("/v1/scan-statuses/receipts", scanStatusReceiptHandler)
	}
	if retentionReadinessHandler != nil {
		mux.Handle("/v1/retention/readiness", retentionReadinessHandler)
	}
	if readHandler != nil {
		mux.HandleFunc("/v1/events", readHandler.ServeEvents)
		mux.HandleFunc("/v1/alerts", readHandler.ServeAlerts)
	}
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})
	return mux
}
