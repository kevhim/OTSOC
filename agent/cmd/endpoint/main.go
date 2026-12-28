package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"redcyberfox/agent/internal/collectors/filesystem"
	"redcyberfox/agent/internal/collectors/inventory"
	"redcyberfox/agent/internal/collectors/network"
	"redcyberfox/agent/internal/collectors/process"
	"redcyberfox/agent/internal/collectors/usb"
	"redcyberfox/agent/internal/config"
	"redcyberfox/agent/internal/detection"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/resourcereport"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

const (
	agentDBPath       = "agent.db"
	storageQuotaBytes = int64(50 * 1024 * 1024)
)

func resolveGroupWriterEnabled(cfg *config.Config, cliFlagSet, cliFlagVal bool) bool {
	enabled := false
	if cfg != nil {
		enabled = cfg.SQLiteGroupWriterEnabled
	}
	if cliFlagSet {
		enabled = cliFlagVal
	}
	return enabled
}

func main() {
	configPath := flag.String("config", "agent.json", "path to config file")
	identityPath := flag.String("identity", "identity.json", "path to identity file")
	rulesDirFlag := flag.String("rules-dir", "", "path to dynamic YARA-X rules directory containing manifest.json")
	sqliteGroupWriterFlag := flag.Bool("sqlite-group-writer", false, "enable opt-in Strategy C SQLiteGroupWriter batching (disabled by default)")
	measureReport := flag.String("measure-report", "", "path to machine-readable measurement report JSON (empty disables report writing)")
	measureProfile := flag.String("measure-profile", "", "description of hardware or workload profile for report manifest")
	measureDuration := flag.Duration("measure-duration", 0, "run bounded resource measurement for duration, then exit (0 disables measurement mode)")
	measureInterval := flag.Duration("measure-interval", 2*time.Second, "sampling interval for measurement mode")
	flag.Parse()

	sqliteGroupWriterFlagSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "sqlite-group-writer" {
			sqliteGroupWriterFlagSet = true
		}
	})

	log.Println("Starting Endpoint Agent Alpha...")

	// 1. Config Loading & Validation
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	reportCfg := resourcereport.Config{
		ReportPath:         *measureReport,
		Profile:            *measureProfile,
		Duration:           *measureDuration,
		Interval:           *measureInterval,
		DBPath:             agentDBPath,
		IdentityPath:       *identityPath,
		ConfigPath:         *configPath,
		EmergencySpillPath: "agent_emergency_spill.log",
		WatchedPaths:       cfg.MonitorPaths,
	}
	if err := resourcereport.ValidateConfig(reportCfg); err != nil {
		log.Fatalf("Invalid measurement report configuration: %v", err)
	}

	// 2. Storage Initialization & Authoritative Device Identity
	// SQLite is the single authoritative source of truth for device identity.
	// If a legacy identity file is present, db.Init migrates it into SQLite and removes it.
	groupWriterEnabled := resolveGroupWriterEnabled(cfg, sqliteGroupWriterFlagSet, *sqliteGroupWriterFlag)
	gwCfg := storage.DefaultGroupWriterConfig()
	gwCfg.Enabled = groupWriterEnabled

	db := storage.NewSQLiteStorage(agentDBPath, *identityPath, storageQuotaBytes)
	if err := db.SetGroupWriterConfig(gwCfg); err != nil {
		log.Fatalf("Invalid SQLite group writer configuration: %v", err)
	}
	if err := db.Init(context.Background()); err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}
	log.Printf("SQLite storage writer mode: %s", db.WriterMode())

	deviceID := db.GetDeviceID()
	if deviceID == "" {
		log.Fatalf("Failed to establish authoritative device identity from storage")
	}
	streamGenID := db.GetStreamGenerationID()
	if streamGenID == "" {
		log.Fatalf("Failed to establish authoritative stream generation identity from storage")
	}
	log.Printf("Device Identity: %s (stream_generation_id=%s)", deviceID, streamGenID)

	var initialPendingEvents *uint64
	if rawDB := db.GetDB(); rawDB != nil {
		var cnt uint64
		if err := rawDB.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM events WHERE state = 'PENDING'").Scan(&cnt); err == nil {
			initialPendingEvents = &cnt
		}
	}

	// 3. Graceful Shutdown & Shared Drain Coordination
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	shutdownCoord := resourcereport.NewShutdownCoordinator(cancel, drainCancel, 10*time.Second)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		shutdownCoord.Trigger("os_signal: " + sig.String())
	}()

	// 4. Forwarder Initialization
	fwd, err := forwarder.NewForwarderWithTLS(cfg.APIAddr, cfg.TenantID, db, forwarder.TLSConfig{
		CertFile: cfg.TLSCertFile,
		KeyFile:  cfg.TLSKeyFile,
		CAFile:   cfg.TLSCAFile,
	})
	if err != nil {
		log.Fatalf("Failed to initialize TLS forwarder: %v", err)
	}
	if err := fwd.Start(ctx); err != nil {
		log.Fatalf("Failed to start forwarder: %v", err)
	}

	// 5. Instrumented Event Queue & Detection Core
	eventQ := eventqueue.New(200)
	queueLossBridge := storage.NewExternalLossBridge(db, agentDBPath+".queue_loss_unrecorded.json")
	queueLossBridge.Start(ctx)
	eventQ.SetExternalLossSink(queueLossBridge)

	// Phase 3 & 4 Detection Core (Active Deterministic Rules + Optional Dynamic YARA-X Rules)
	activeRules := []detection.Rule{
		&detection.RealIOCExecRule{},
	}

	// Dynamic rules directory precedence: CLI -rules-dir overrides agent.json rules_dir
	effectiveRulesDir := cfg.RulesDir
	if *rulesDirFlag != "" {
		effectiveRulesDir = *rulesDirFlag
	}

	if effectiveRulesDir != "" {
		dynRules, warnings, err := detection.LoadDynamicRules(effectiveRulesDir)
		if err != nil {
			log.Fatalf("Failed to load dynamic rules from %s: %v", effectiveRulesDir, err)
		}
		for _, w := range warnings {
			log.Printf("[Detection Loader Warning] %s", w)
		}
		activeRules = append(activeRules, dynRules...)
	}

	log.Printf("Production detection engine initialized with %d active deterministic rules", len(activeRules))
	detEngine := detection.NewEngine(db, activeRules)

	var supervisorTrigger atomic.Pointer[func(reason string, urgent bool)]
	var committedTriggerCounter atomic.Uint64

	// 6. Central Event Ingestion Engine (uses shared production Ingestion Engine)
	ingestEngine := ingestion.NewEngine(db, ingestion.Config{
		TenantID: cfg.TenantID,
		SiteID:   cfg.SiteID,
		AssetID:  deviceID,
		DeviceID: deviceID,
		OnCommitted: func(ctx context.Context, ev *events.CanonicalEvent) {
			res := detEngine.Evaluate(ctx, ev)
			if res != nil && res.IsFailed() {
				log.Printf("[Detection Warning] Detection evaluation reported FAILED status for committed event %s (errors: %v)", ev.EventID, res.Errors)
			}
			fwd.Wakeup()
			if committedTriggerCounter.Add(1)%governor.DefaultIngestionBatchTriggerInterval == 0 {
				if fn := supervisorTrigger.Load(); fn != nil && *fn != nil {
					(*fn)("ingestion_batch", false)
				}
			}
		},
		OnCommittedBatch: func(ctx context.Context, committed []*events.CanonicalEvent) {
			results := detEngine.EvaluateBatch(ctx, committed)
			for i, res := range results {
				if res != nil && res.IsFailed() && i < len(committed) && committed[i] != nil {
					log.Printf("[Detection Warning] Detection evaluation reported FAILED status for committed event %s (errors: %v)", committed[i].EventID, res.Errors)
				}
			}
			fwd.Wakeup()
			prev := committedTriggerCounter.Add(uint64(len(committed))) - uint64(len(committed))
			if prev/governor.DefaultIngestionBatchTriggerInterval != (prev+uint64(len(committed)))/governor.DefaultIngestionBatchTriggerInterval {
				if fn := supervisorTrigger.Load(); fn != nil && *fn != nil {
					(*fn)("ingestion_batch", false)
				}
			}
		},
	})

	// Phase 4.3.4: Resource governance with synchronous startup baseline and Design 3
	// coalesced runtime supervisor in normal production mode. StorageBudgetBytes remains 0
	// pending an authoritative owner-approved persistence budget policy; CPU, memory, and
	// queue dimensions evaluate independently.
	adaptationMgr := governor.NewAdaptationManager()
	healthCh := make(chan *health.Signal, 100)
	healthMgr := health.NewManager(deviceID, cfg.TenantID, cfg.SiteID, healthCh)
	var coordinator *governor.Coordinator
	var reporter *resourcereport.Reporter
	var measureJoin func() error = func() error { return nil }
	var supervisorStop func() error = func() error { return nil }
	resourceProvider, err := governor.NewSQLiteResourceProvider(agentDBPath, time.Now)
	if err != nil {
		log.Printf("Resource monitoring unavailable: %v", err)
	} else {
		resourceMetrics := governor.NewGovernorMetrics(time.Now)
		resourceGovernor, governorErr := governor.NewGovernor(governor.Config{
			CPUSaverThreshold: 80, CPUEmergencyThreshold: 90, CPURecoveryMargin: 5,
			MemorySaverBytes: 200 * 1024 * 1024, MemoryEmergencyBytes: 300 * 1024 * 1024, MemoryRecoveryMarginBytes: 10 * 1024 * 1024,
			StorageSaverRatio: 0.7, StorageEmergencyRatio: 0.9, StorageRecoveryMarginRatio: 0.05,
			QueueSaverRatio: 0.7, QueueEmergencyRatio: 0.9, QueueRecoveryMarginRatio: 0.05,
			RecoveryDuration: 30 * time.Second,
		}, time.Now, func(tr governor.Transition) {
			resourceMetrics.RecordTransition(tr)
			adaptationMgr.OnTransition(tr)
			log.Printf("Resource state %s -> %s: %s", tr.PreviousState, tr.NewState, tr.Reason)
		})
		if governorErr != nil {
			log.Printf("Resource governor unavailable: %v", governorErr)
		} else {
			// Authoritative storage budget is unresolved; StorageBudgetBytes is 0 to ensure
			// storage pressure evaluation remains blocked rather than assuming arbitrary quotas.
			var coordErr error
			coordinator, coordErr = governor.NewCoordinator(resourceProvider, resourceGovernor, resourceMetrics,
				governor.CoordinatorConfig{StorageBudgetBytes: 0}, time.Now)
			if coordErr != nil {
				log.Printf("Resource coordinator unavailable: %v", coordErr)
			} else {
				coordinator.SetHealthNotifier(healthMgr)
				// Initial startup baseline invocation to prime CPU provider continuity
				// and sample initial runtime state. This executes synchronously on demand
				// without background tickers, goroutines, or recurring scheduling.
				stepRes, stepErr := coordinator.Step(ctx, governor.RuntimeSignals{
					QueueDepth:        eventQ.Depth(),
					QueueCapacity:     eventQ.Capacity(),
					QueueOldestAgeSec: eventQ.OldestEventAge(),
					NetworkState:      fwd.NetworkState(),
				})
				if stepErr != nil && !errors.Is(stepErr, governor.ErrMissingStorageBudget) {
					log.Printf("Resource coordinator initial baseline sample error: %v", stepErr)
				}
				// Architecture Boundary & Runtime Distinction:
				// 1. Collector Adaptation Subsystem: Fully wired and registered (Filesystem, Inventory).
				//    Collectors safely transition between NORMAL, RESOURCE-SAVER, and EMERGENCY when signaled.
				// 2. Runtime Governance: Normal production mode runs the Design 3 coalesced
				//    supervisor (edge triggers + 30s ceiling); bounded measurement mode runs via -measure-duration.
				// 3. Storage Budget Approval Gate: StorageBudgetBytes remains 0 so storage
				//    evaluation stays UNCONFIGURED while CPU, memory, and queue evaluate independently.
				log.Printf("[Resource Governor] Status: Collector adaptation subsystem wired. Startup step (ready=%v evaluated=%v storageState=%s). Normal mode uses Design 3 coalesced supervisor (StorageBudgetBytes=0).",
					stepRes.Ready, stepRes.Evaluated, stepRes.StorageState)

				// Measurement Runner (bounded observational mode)
				if *measureDuration > 0 || *measureReport != "" {
					reportRules := make([]resourcereport.RuleInfo, 0, len(activeRules))
					for _, r := range activeRules {
						reportRules = append(reportRules, resourcereport.RuleInfo{
							RuleID:   r.ID(),
							Version:  r.Version(),
							Severity: r.Severity(),
						})
					}
					reporter = resourcereport.NewReporter(reportCfg, reportRules)
					log.Printf("Starting bounded measurement mode (duration: %v, interval: %v, report: %q)...",
						*measureDuration, *measureInterval, *measureReport)
					var measureWg sync.WaitGroup
					var measureErr error
					measureWg.Add(1)
					measureJoin = func() error {
						measureWg.Wait()
						return measureErr
					}

					go func() {
						defer measureWg.Done()
						if runErr := resourcereport.RunMeasurementRunner(
							ctx,
							reportCfg,
							reporter,
							coordinator,
							resourceMetrics,
							func() governor.RuntimeSignals {
								return governor.RuntimeSignals{
									QueueDepth:        eventQ.Depth(),
									QueueCapacity:     eventQ.Capacity(),
									QueueOldestAgeSec: eventQ.OldestEventAge(),
									NetworkState:      fwd.NetworkState(),
								}
							},
							shutdownCoord,
							func() (uint64, uint64) {
								return eventQ.BlockedEnqueueAttemptsTotal(), eventQ.PressureEpisodesTotal()
							},
						); runErr != nil {
							log.Printf("Measurement runner error: %v", runErr)
							measureErr = runErr
						}
					}()
				} else {
					runtimeSigsFn := func() governor.RuntimeSignals {
						return governor.RuntimeSignals{
							QueueDepth:        eventQ.Depth(),
							QueueCapacity:     eventQ.Capacity(),
							QueueOldestAgeSec: eventQ.OldestEventAge(),
							NetworkState:      fwd.NetworkState(),
						}
					}
					sup, supErr := governor.NewSupervisor(coordinator, governor.SupervisorConfig{
						RuntimeSignalsFunc: runtimeSigsFn,
					})
					if supErr != nil {
						log.Printf("Resource governor supervisor unavailable: %v", supErr)
					} else if startErr := sup.Start(ctx); startErr != nil {
						log.Printf("Resource governor supervisor start failed: %v", startErr)
					} else {
						triggerFn := sup.TryTrigger
						supervisorTrigger.Store(&triggerFn)
						eventQ.SetPressureHook(func(urgent bool) {
							sup.TryTrigger("queue_edge", urgent)
						})
						fwd.SetNetworkStateHook(func(st governor.NetworkState) {
							sup.TryTrigger("network_transition_"+string(st), st == governor.NetworkOffline)
						})
						supervisorStop = func() error {
							eventQ.SetPressureHook(nil)
							fwd.SetNetworkStateHook(nil)
							supervisorTrigger.Store(nil)
							return sup.Stop()
						}
					}
				}
			}
		}
	}
	_ = coordinator

	procCol := process.NewCollector(cfg)
	procCol.SetExternalLossSink(queueLossBridge)
	log.Println("Starting Process Collector...")
	if err := procCol.Start(ctx, eventQ.In()); err != nil {
		log.Fatalf("Process collector failed to start: %v", err)
	}

	fsCol := filesystem.NewCollector(cfg)
	fsCol.SetExternalLossSink(queueLossBridge)
	adaptationMgr.Register(fsCol)
	log.Println("Starting Filesystem Collector...")
	if err := fsCol.Start(ctx, eventQ.In()); err != nil {
		log.Fatalf("Filesystem collector failed to start: %v", err)
	}

	invCol := inventory.NewCollector(cfg)
	invCol.SetExternalLossSink(queueLossBridge)
	adaptationMgr.Register(invCol)
	log.Println("Starting Inventory Collector...")
	if err := invCol.Start(ctx, eventQ.In()); err != nil {
		log.Fatalf("Inventory collector failed to start: %v", err)
	}

	netCol := network.NewCollector(cfg)
	netCol.SetExternalLossSink(queueLossBridge)
	log.Println("Starting Network Collector...")
	if err := netCol.Start(ctx, eventQ.In()); err != nil {
		log.Fatalf("Network collector failed to start: %v", err)
	}

	usbCol := usb.NewCollector(cfg)
	usbCol.SetExternalLossSink(queueLossBridge)
	log.Println("Starting USB Collector...")
	if err := usbCol.Start(ctx, eventQ.In()); err != nil {
		log.Fatalf("USB collector failed to start: %v", err)
	}

	// 7. Health Manager (from previous phase) & Storage Pressure Signal Wiring
	db.SetHealthNotifier(healthMgr)
	go func() {
		if err := healthMgr.Start(ctx); err != nil {
			log.Printf("Health manager stopped with error: %v", err)
		}
	}()

	var ingestWg sync.WaitGroup
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		ingestEngine.Run(ctx, drainCtx, eventQ.Out())
	}()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case sig, ok := <-healthCh:
				if !ok {
					return
				}
				if sig.State != "" || sig.Message != "" {
					log.Printf("Internal pipeline received health signal: Type=%s State=%s Message=%s", sig.Type, sig.State, sig.Message)
				} else {
					log.Printf("Internal pipeline received health signal: Type=%s", sig.Type)
				}
			}
		}
	}()

	// Wait for shutdown
	<-ctx.Done()
	log.Println("Endpoint Agent shutdown sequence initiated.")

	// Shutdown Sequence
	var collectors []interfaces.Stopper
	collectors = append(collectors, procCol, fsCol, invCol, netCol, usbCol)
	if healthMgr != nil {
		collectors = append(collectors, healthMgr)
	}

	shutdownErr := resourcereport.ExecuteShutdown(resourcereport.ShutdownParams{
		Context:        ctx,
		ShutdownCoord:  shutdownCoord,
		Collectors:     collectors,
		EventQueue:     eventQ,
		IngestWait:     &ingestWg,
		Forwarder:      fwd,
		MeasureJoin:    measureJoin,
		SupervisorStop: supervisorStop,
		PreStorageCloseFlush: func(flushCtx context.Context) error {
			c, cancelFlush := context.WithTimeout(flushCtx, 5*time.Second)
			defer cancelFlush()
			return db.PreStorageCloseFlush(c, queueLossBridge)
		},
		Storage:              db,
		RawDB:                db.GetDB(),
		InitialPendingEvents: initialPendingEvents,
		IngestionAccounting:  ingestEngine.Accounting,
		ForwarderAccounting:  fwd.Accounting,
		Reporter:             reporter,
	})

	if shutdownErr != nil {
		log.Printf("Endpoint Agent shutdown completed with errors: %v", shutdownErr)
		os.Exit(1)
	}

	log.Println("Endpoint Agent shutdown cleanly.")
}
