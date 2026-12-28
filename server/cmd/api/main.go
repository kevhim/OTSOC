package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/config"
	"redcyberfox/server/internal/db"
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

	// 2. Initialize PostgreSQL
	if err := cfg.ValidateAPIDatabaseConfig(); err != nil {
		log.Fatalf("invalid API database configuration: %v", err)
	}
	dbpool, err := config.InitDatabase(ctx, cfg.APIDatabaseURL)
	if err != nil {
		log.Fatalf("Database Init Error: %v", err)
	}
	if err := config.VerifyDatabaseIdentity(ctx, dbpool, "otsoc_api_role", cfg.DatabaseRoleSeparationRequired); err != nil {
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

	// 3. Initialize Handlers (PostgreSQL durable inbox is authoritative; no redundant ot_events_stream publish)
	ingestHandler := api.NewDurableIngestHandler(db.NewPGInboxAdmitter(dbpool), nil)
	readHandler := api.NewReadHandler(dbpool)
	scanStatusHandler := api.NewScanStatusHandler(repo)
	scanStatusReceiptHandler := api.NewScanStatusReceiptHandler(repo)
	retentionReadinessHandler := api.NewRetentionReadinessHandler(repo)

	sqlDB := stdlib.OpenDBFromPool(dbpool)
	authStore := db.NewAgentRegistryStore(sqlDB)
	opRetentionHandler := api.RequireOperatorOnly(retentionReadinessHandler)
	var opEventsHandler, opAlertsHandler http.Handler
	var opOTAssetsHandler, opOTZonesHandler, opOTConduitsHandler, opOTModbusHandler http.Handler
	var opOTAssetsApproveHandler, opOTConduitsReviewHandler, opOTZonesAssignHandler, opOTAuditHandler http.Handler
	var opOTIncidentsHandler, opOTRiskHandler, opOTIncidentTransitionHandler, opSearchHandler, opIntelHandler http.Handler
	if readHandler != nil {
		opEventsHandler = api.RequireOperatorOnly(http.HandlerFunc(readHandler.ServeEvents))
		opAlertsHandler = api.RequireOperatorOnly(http.HandlerFunc(readHandler.ServeAlerts))
	}
	if cfg.OIDCIssuer != "" && cfg.OIDCAudience != "" && cfg.OIDCJWKSURL != "" {
		oidcVerifier := api.NewOIDCVerifier(cfg.OIDCIssuer, cfg.OIDCAudience, cfg.OIDCJWKSURL)
		opStore := db.NewOperatorRegistryStore(sqlDB)
		opRetentionHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermRetentionRead, retentionReadinessHandler))
		if readHandler != nil {
			opEventsHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, http.HandlerFunc(readHandler.ServeEvents)))
			opAlertsHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermAlertsRead, http.HandlerFunc(readHandler.ServeAlerts)))
		}
		if dbpool != nil {
			opOTAssetsHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTAssets(dbpool)))
			opOTZonesHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTZones(dbpool)))
			opOTConduitsHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTConduits(dbpool)))
			opOTModbusHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTModbusTransactions(dbpool)))
			opOTAssetsApproveHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermAdminManage, api.HandleApproveOTAsset(dbpool)))
			opOTConduitsReviewHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermAdminManage, api.HandleReviewOTConduit(dbpool)))
			opOTZonesAssignHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermAdminManage, api.HandleAssignOTZone(dbpool)))
			opOTAuditHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTAudit(dbpool)))
			opOTIncidentsHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTIncidents(dbpool)))
			opOTRiskHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTRiskAssessments(dbpool)))
			opOTIncidentTransitionHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermAdminManage, api.HandleTransitionOTIncident(dbpool)))
			opSearchHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleSearch(dbpool)))
			opIntelHandler = api.OperatorAuthMiddleware(oidcVerifier, opStore, api.RequireOperatorPermission(db.PermEventsRead, api.HandleListOTIntelligence(dbpool)))
		}
	}
	mux := newServerMux(
		api.AgentAuthMiddleware(authStore, ingestHandler),
		api.AgentAuthMiddleware(authStore, scanStatusHandler),
		api.AgentAuthMiddleware(authStore, scanStatusReceiptHandler),
		opRetentionHandler,
		nil,
	)
	mux.HandleFunc("/readyz", api.HandleReadyz(sqlDB))
	if opEventsHandler != nil {
		mux.Handle("/v1/events", opEventsHandler)
	}
	if opAlertsHandler != nil {
		mux.Handle("/v1/alerts", opAlertsHandler)
	}
	if opOTAssetsHandler != nil {
		mux.Handle("/v1/ot/assets", opOTAssetsHandler)
		mux.Handle("/v1/ot/zones", opOTZonesHandler)
		mux.Handle("/v1/ot/conduits", opOTConduitsHandler)
		mux.Handle("/v1/ot/modbus-transactions", opOTModbusHandler)
		mux.Handle("/v1/ot/assets/approve", opOTAssetsApproveHandler)
		mux.Handle("/v1/ot/conduits/review", opOTConduitsReviewHandler)
		mux.Handle("/v1/ot/zones/assign", opOTZonesAssignHandler)
		mux.Handle("/v1/ot/audit", opOTAuditHandler)
		mux.Handle("/v1/ot/incidents", opOTIncidentsHandler)
		mux.Handle("/v1/ot/risk-assessments", opOTRiskHandler)
		mux.Handle("/v1/ot/incidents/transition", opOTIncidentTransitionHandler)
		mux.Handle("/v1/search", opSearchHandler)
		mux.Handle("/v1/ot/intelligence", opIntelHandler)
	}

	tlsCfg, err := buildServerTLSConfig(cfg)
	if err != nil {
		log.Fatalf("TLS configuration error: %v", err)
	}

	server := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           api.SecurityHeadersMiddleware(mux),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var healthServer *http.Server
	if cfg.HealthAddr != "" {
		healthMux := http.NewServeMux()
		healthMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
		healthServer = &http.Server{
			Addr:              cfg.HealthAddr,
			Handler:           healthMux,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       5 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		go func() {
			log.Printf("Health listener on %s\n", healthServer.Addr)
			if err := healthServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("Health ListenAndServe error: %v", err)
			}
		}()
	}

	// 4. Graceful Shutdown
	go func() {
		log.Printf("Server listening on %s (tls=%v)\n", server.Addr, tlsCfg != nil)
		var serveErr error
		if tlsCfg != nil {
			serveErr = server.ListenAndServeTLS("", "")
		} else {
			serveErr = server.ListenAndServe()
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			log.Fatalf("ListenAndServe error: %v", serveErr)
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
		mux.Handle("/v1/events", api.RequireOperatorOnly(http.HandlerFunc(readHandler.ServeEvents)))
		mux.Handle("/v1/alerts", api.RequireOperatorOnly(http.HandlerFunc(readHandler.ServeAlerts)))
	}
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})
	return mux
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.TrimSpace(host)
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func buildServerTLSConfig(cfg config.Config) (*tls.Config, error) {
	hasAnyTLS := cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" || cfg.TLSClientCAFile != ""
	if !hasAnyTLS {
		if !isLoopbackAddr(cfg.APIAddr) {
			return nil, fmt.Errorf("non-loopback API_ADDR %q requires TLS 1.3 mTLS configuration", cfg.APIAddr)
		}
		if !cfg.AllowInsecureLoopback {
			return nil, fmt.Errorf("plaintext loopback API_ADDR %q requires explicit API_ALLOW_INSECURE_LOOPBACK=true", cfg.APIAddr)
		}
		return nil, nil
	}
	if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" || cfg.TLSClientCAFile == "" {
		return nil, fmt.Errorf("API_TLS_CERT_FILE, API_TLS_KEY_FILE, and API_TLS_CLIENT_CA_FILE must all be set")
	}
	cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		return nil, fmt.Errorf("load server TLS keypair: %w", err)
	}
	caPEM, err := os.ReadFile(cfg.TLSClientCAFile)
	if err != nil {
		return nil, fmt.Errorf("read client CA file: %w", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("parse client CA PEM: invalid certificate(s)")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		Certificates: []tls.Certificate{cert},
	}, nil
}
