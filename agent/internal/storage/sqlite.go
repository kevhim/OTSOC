package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/identity"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

type sqlQueryRunner interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

type sqlRunner interface {
	sqlQueryRunner
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

var (
	ErrStoreFailedBeforeCommit = errors.New("store definitely failed before commit")
	ErrStoreUncertain          = errors.New("store commit result uncertain")
)

type SQLiteStorage struct {
	dbPath       string
	identityPath string
	quotaBytes   int64
	db           *sql.DB

	deviceID           string
	streamGenerationID string
	genMu              sync.Mutex

	mu      sync.Mutex
	clockMu sync.Mutex

	clock func() time.Time

	healthTracker   *storageHealthTracker
	migrationStatus MigrationStatus
	sequenceBounds  SequenceLedgerBounds
	statusRetention ProtectedStatusRetentionConfig

	groupWriterCfg GroupWriterConfig
	writerSwitchMu sync.Mutex
	writerMu       sync.RWMutex
	writer         *SQLiteGroupWriter
	lastWriterDiag *GroupWriterDiagnostics

	maintenanceCancel context.CancelFunc
	maintenanceWg     sync.WaitGroup

	testFaultInjectCommit                  func() error                 // unexported test hook
	testFaultInjectWriterTxCommit          func() error                 // unexported test hook
	testFaultInjectWriterAfterCommit       func() error                 // unexported test hook
	testFaultInjectWriterBeforeCommit      func() error                 // unexported test hook
	testFaultInjectRejectedCommit          func() error                 // unexported test hook
	testPostCommitRejectedErr              func() error                 // unexported test hook
	testFreeSpaceFn                        func(string) (uint64, error) // unexported test hook
	testFaultInjectIdentityCommit          func() error                 // unexported test hook
	testFaultInjectResetCommit             func() error                 // unexported test hook
	testFaultInjectScanStatusCommit        func() error                 // unexported test hook
	testFaultInjectAckStatusCommit         func() error                 // unexported test hook
	testFaultInjectWatermarkCommit         func() error                 // unexported test hook
	testFaultInjectSequenceMigrationCommit func() error                 // unexported test hook
	testFaultInjectLossMigrationCommit     func() error                 // unexported test hook
	testFaultInjectSidecarCommit           func() error                 // unexported test hook
}

func NewSQLiteStorage(dbPath, identityPath string, quotaBytes int64) *SQLiteStorage {
	return &SQLiteStorage{
		dbPath:         dbPath,
		identityPath:   identityPath,
		quotaBytes:     quotaBytes,
		healthTracker:  newStorageHealthTracker(),
		groupWriterCfg: DefaultGroupWriterConfig(),
	}
}

// NewSQLiteStorageWithGroupWriter constructs a SQLiteStorage with explicit GroupWriterConfig.
// Production batching remains inactive unless cfg.Enabled is explicitly set true.
func NewSQLiteStorageWithGroupWriter(dbPath, identityPath string, quotaBytes int64, cfg GroupWriterConfig) *SQLiteStorage {
	s := NewSQLiteStorage(dbPath, identityPath, quotaBytes)
	s.groupWriterCfg = cfg.normalized()
	return s
}

// SetHealthNotifier attaches a non-blocking health notifier for storage transitions.
func (s *SQLiteStorage) SetHealthNotifier(n health.Notifier) {
	if s.healthTracker == nil {
		s.healthTracker = newStorageHealthTracker()
	}
	s.healthTracker.setNotifier(n)
}

// HealthState returns the tracker's latest storage health state (NORMAL, PRUNING, EMERGENCY).
func (s *SQLiteStorage) HealthState() string {
	if s.healthTracker == nil {
		return health.StorageStateNormal
	}
	return s.healthTracker.state()
}

// HealthDeliveryFailures returns the count of failed health notification deliveries.
func (s *SQLiteStorage) HealthDeliveryFailures() uint64 {
	if s.healthTracker == nil {
		return 0
	}
	return s.healthTracker.deliveryFailuresCount()
}

// HealthSuppressedFailureLogs returns the count of duplicate health-failure log lines suppressed while failing identically.
func (s *SQLiteStorage) HealthSuppressedFailureLogs() uint64 {
	if s.healthTracker == nil {
		return 0
	}
	return s.healthTracker.suppressedFailureLogsCount()
}

// FlushHealthSignals retries any retained undelivered storage health state transitions outside SQLite locks.
func (s *SQLiteStorage) FlushHealthSignals() {
	if s.healthTracker != nil {
		s.healthTracker.flushPending()
	}
}

// CheckPressureRecovery re-evaluates physical storage footprint against quota outside any incoming write
// and transitions degraded pressure states back to NORMAL/RECOVERED if usage fell below 90% target.
func (s *SQLiteStorage) CheckPressureRecovery(ctx context.Context) error {
	if w := s.activeWriter(); w != nil {
		return w.checkPressureRecovery(ctx)
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil || s.quotaBytes <= 0 {
		return nil
	}
	sigs, err := s.enforceQuotaLocked(ctx, "INFO", 0)
	pendingSignals = append(pendingSignals, sigs...)
	return err
}

func (s *SQLiteStorage) activeWriter() *SQLiteGroupWriter {
	s.writerMu.RLock()
	w := s.writer
	s.writerMu.RUnlock()
	if w == nil || w.isClosed() {
		return nil
	}
	return w
}

func (s *SQLiteStorage) currentStreamGenerationID() string {
	s.genMu.Lock()
	id := s.streamGenerationID
	s.genMu.Unlock()
	return id
}

func (s *SQLiteStorage) setStreamGenerationID(id string) {
	s.genMu.Lock()
	s.streamGenerationID = id
	s.genMu.Unlock()
}

// SetGroupWriterConfig configures SQLiteGroupWriter before Init is invoked.
func (s *SQLiteStorage) SetGroupWriterConfig(cfg GroupWriterConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		return errors.New("SetGroupWriterConfig cannot be called after Init; use SetGroupWriterEnabled")
	}
	s.groupWriterCfg = cfg.normalized()
	return nil
}

// SetGroupWriterEnabled enables or safely rolls back SQLiteGroupWriter at runtime without schema changes
// or corruption of queued/in-flight operations.
func (s *SQLiteStorage) SetGroupWriterEnabled(ctx context.Context, enabled bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.writerSwitchMu.Lock()
	defer s.writerSwitchMu.Unlock()

	if !enabled {
		s.mu.Lock()
		s.writerMu.Lock()
		w := s.writer
		if w != nil {
			w.rollbackClosing.Store(true)
			s.writer = nil
		}
		s.writerMu.Unlock()
		if w == nil {
			s.groupWriterCfg.Enabled = false
			s.mu.Unlock()
			return nil
		}
		err := w.close(ctx)
		diag := w.diagnostics()
		s.writerMu.Lock()
		s.lastWriterDiag = &diag
		s.writerMu.Unlock()
		s.groupWriterCfg.Enabled = false
		s.mu.Unlock()
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		s.groupWriterCfg.Enabled = true
		return nil
	}
	if s.activeWriter() != nil {
		return nil
	}
	s.groupWriterCfg.Enabled = true
	return s.startGroupWriterLocked(ctx)
}

// WriterEnabled reports whether SQLiteGroupWriter is actively serving mutations.
func (s *SQLiteStorage) WriterEnabled() bool {
	return s.activeWriter() != nil
}

// WriterMode returns WriterModeSQLiteGroupWriter when active or WriterModeDisabledLegacySync when disabled.
func (s *SQLiteStorage) WriterMode() string {
	if s.activeWriter() != nil {
		return WriterModeSQLiteGroupWriter
	}
	return WriterModeDisabledLegacySync
}

// WriterDiagnostics returns live or final shutdown diagnostics for SQLiteGroupWriter.
func (s *SQLiteStorage) WriterDiagnostics() GroupWriterDiagnostics {
	s.writerMu.RLock()
	w := s.writer
	last := s.lastWriterDiag
	s.writerMu.RUnlock()
	if w != nil {
		return w.diagnostics()
	}
	if last != nil {
		d := *last
		d.Mode = WriterModeDisabledLegacySync
		d.Active = false
		return d
	}
	s.mu.Lock()
	norm := s.groupWriterCfg.normalized()
	s.mu.Unlock()
	return GroupWriterDiagnostics{
		Mode:                  WriterModeDisabledLegacySync,
		Enabled:               norm.Enabled,
		Active:                false,
		QueueCap:              norm.QueueCap,
		MaxBatchSize:          norm.MaxBatchSize,
		LingerMS:              norm.Linger.Milliseconds(),
		MaxAccumulationWaitMS: norm.MaxAccumulationWait.Milliseconds(),
	}
}

// MigrationStatusSnapshot returns the recorded auto_vacuum migration and preflight status.
func (s *SQLiteStorage) MigrationStatusSnapshot() MigrationStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.migrationStatus
}

func (s *SQLiteStorage) Init(ctx context.Context) error {
	var startupNotify bool
	defer func() {
		if startupNotify && s.healthTracker != nil {
			s.healthTracker.flushPending()
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()

	dir := filepath.Dir(s.dbPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("failed to create db dir: %w", err)
	}

	// Check for existing corrupt databases. If found, we enter degraded state and require manual intervention.
	matches, _ := filepath.Glob(s.dbPath + ".corrupt.*")
	if len(matches) > 0 {
		return errors.New("DEGRADED_STORAGE: corrupt DB backup found, manual recovery required")
	}

	db, err := sql.Open("sqlite", s.dbPath)
	if err != nil {
		return err
	}

	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 5000;"); err != nil {
		db.Close()
		return s.degradeStorage(fmt.Errorf("failed to set busy_timeout pragma: %w", err))
	}

	var check string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&check); err != nil || check != "ok" {
		db.Close()
		return s.degradeStorage(fmt.Errorf("database corrupted or integrity check failed: %v", err))
	}

	var pageCount, autoVac int64
	if err := db.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pageCount); err != nil {
		db.Close()
		return s.degradeStorage(fmt.Errorf("failed to inspect page_count: %w", err))
	}
	if err := db.QueryRowContext(ctx, "PRAGMA auto_vacuum;").Scan(&autoVac); err != nil {
		db.Close()
		return s.degradeStorage(fmt.Errorf("failed to inspect auto_vacuum: %w", err))
	}

	// Configure page_size on new empty databases before table creation / auto_vacuum when opted in.
	if pageCount == 0 && s.groupWriterCfg.Enabled && s.groupWriterCfg.PageSize > 0 {
		if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA page_size = %d;", s.groupWriterCfg.PageSize)); err != nil {
			db.Close()
			return s.degradeStorage(fmt.Errorf("failed to configure page_size: %w", err))
		}
	}

	// Set incremental auto_vacuum on empty databases before table creation.
	if pageCount == 0 && autoVac != 2 {
		if _, err := db.ExecContext(ctx, "PRAGMA auto_vacuum = INCREMENTAL;"); err != nil {
			db.Close()
			return fmt.Errorf("failed to configure incremental auto_vacuum: %w", err)
		}
	}

	pragmas := []string{
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA temp_store = MEMORY;",
		"PRAGMA busy_timeout = 5000;",
	}
	if s.groupWriterCfg.Enabled {
		var effPageSize int64
		if err := db.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&effPageSize); err != nil || effPageSize <= 0 {
			effPageSize = 4096
		}
		ckpt := s.effectiveWALAutoCheckpoint(effPageSize)
		pragmas = append(pragmas,
			"PRAGMA cache_size = -8000;",
			fmt.Sprintf("PRAGMA wal_autocheckpoint = %d;", ckpt),
		)
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			db.Close()
			return s.degradeStorage(fmt.Errorf("failed to set pragma %s: %w", p, err))
		}
	}

	// Legacy databases created with auto_vacuum=0 cannot reclaim free pages until rebuilt via VACUUM.
	// Run strict busy-reader + free-disk-space preflight (2x DB + safety margin) before touching auto_vacuum.
	switch {
	case pageCount == 0:
		s.migrationStatus = MigrationStatus{
			SourceAutoVacuum: autoVac,
			TargetAutoVacuum: 2,
			Status:           "NATIVE_INCREMENTAL",
			DBPath:           s.dbPath,
			TempDir:          resolveVacuumTempDir(dir),
			AttemptedAt:      time.Now().UTC(),
		}
	case autoVac == 2:
		s.migrationStatus = MigrationStatus{
			SourceAutoVacuum: autoVac,
			TargetAutoVacuum: 2,
			Status:           "ALREADY_INCREMENTAL",
			DBPath:           s.dbPath,
			TempDir:          resolveVacuumTempDir(dir),
			AttemptedAt:      time.Now().UTC(),
		}
	default:
		migSt, migErr := migrateToIncrementalAutoVacuumWithPreflight(ctx, db, s.dbPath, autoVac, s.testFreeSpaceFn)
		s.migrationStatus = migSt
		if migErr != nil {
			db.Close()
			return migErr
		}
	}

	schema := `
CREATE TABLE IF NOT EXISTS agent_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    device_id TEXT NOT NULL,
    stream_generation_id TEXT NOT NULL DEFAULT '',
    stream_generation_reset_count INTEGER NOT NULL DEFAULT 0,
    stream_generation_updated_at DATETIME,
    next_seq_no INTEGER NOT NULL DEFAULT 1,
    schema_version TEXT NOT NULL,
    initialized_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    dropped_total INTEGER NOT NULL DEFAULT 0,
    dropped_debug INTEGER NOT NULL DEFAULT 0,
    dropped_info INTEGER NOT NULL DEFAULT 0,
    dropped_warning INTEGER NOT NULL DEFAULT 0,
    rejected_before_commit_total INTEGER NOT NULL DEFAULT 0,
    rejected_dedup_evicted_total INTEGER NOT NULL DEFAULT 0,
    external_queue_dropped_total INTEGER NOT NULL DEFAULT 0,
    collector_throttled_total INTEGER NOT NULL DEFAULT 0,
    saturated_overflow_total INTEGER NOT NULL DEFAULT 0,
    critical_emergency_writes_total INTEGER NOT NULL DEFAULT 0,
    evidence_loss_total INTEGER NOT NULL DEFAULT 0,
    compacted_evidence_refs_total INTEGER NOT NULL DEFAULT 0,
    sidecar_corrupt_total INTEGER NOT NULL DEFAULT 0,
    loss_ledger_saturated INTEGER NOT NULL DEFAULT 0,
    attribution_degraded INTEGER NOT NULL DEFAULT 0,
    device_attribution_lost INTEGER NOT NULL DEFAULT 0,
    evidence_refs_saturated INTEGER NOT NULL DEFAULT 0,
    last_evidence_loss_at DATETIME,
    storage_pressure_state TEXT,
    last_pressure_at DATETIME,
    migration_status TEXT NOT NULL DEFAULT '',
    migrated_from_auto_vacuum INTEGER,
    migrated_at DATETIME,
    sequence_ledger_migrated INTEGER NOT NULL DEFAULT 0,
    sequence_ledger_migrated_at DATETIME
);

CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    stream_generation_id TEXT NOT NULL DEFAULT '',
    seq_no INTEGER NOT NULL,
    severity TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL,
    attempt_count INTEGER DEFAULT 0,
    next_attempt_at DATETIME,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(device_id, stream_generation_id, seq_no)
);

CREATE INDEX IF NOT EXISTS idx_events_pending ON events(next_attempt_at, seq_no) WHERE state = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_events_severity ON events(severity);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    event_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    stream_generation_id TEXT NOT NULL DEFAULT '',
    seq_no INTEGER NOT NULL,
    payload TEXT NOT NULL,
    failure_type TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    first_seen DATETIME NOT NULL,
    permanently_failed_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS detection_scan_status (
    status_id TEXT PRIMARY KEY,
    source_event_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    device_id TEXT NOT NULL DEFAULT '',
    stream_generation_id TEXT NOT NULL DEFAULT '',
    source_seq_no INTEGER NOT NULL DEFAULT 0 CHECK (source_seq_no >= 0),
    scan_status TEXT NOT NULL,
    total_rules INTEGER NOT NULL,
    rules_evaluated INTEGER NOT NULL,
    rules_skipped INTEGER NOT NULL,
    rules_timed_out INTEGER NOT NULL,
    findings_count INTEGER NOT NULL,
    partial_reasons TEXT NOT NULL,
    errors TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    status_acked INTEGER NOT NULL DEFAULT 0 CHECK (status_acked IN (0, 1)),
    status_acked_at DATETIME,
    transport_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (transport_attempt_count >= 0),
    next_transport_attempt_at DATETIME,
    last_transport_error TEXT NOT NULL DEFAULT '',
    transport_conflict INTEGER NOT NULL DEFAULT 0 CHECK (transport_conflict IN (0, 1)),
    transport_conflict_reason TEXT NOT NULL DEFAULT '',
    transport_state TEXT NOT NULL DEFAULT 'PENDING' CHECK (transport_state IN (
        'PENDING',
        'RETRY_WAIT',
        'RETRY_EXHAUSTED',
        'CONFLICT',
        'PERMANENT_OVERSIZED',
        'PERMANENT_REJECTED',
        'ACKED'
    )),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tenant_id, source_event_id)
);

CREATE TABLE IF NOT EXISTS finding_evidence_refs (
    finding_event_id TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    finding_severity TEXT NOT NULL,
    evidence_state TEXT NOT NULL DEFAULT 'ACTIVE',
    loss_reason TEXT NOT NULL DEFAULT '',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (finding_event_id, source_event_id)
);
CREATE INDEX IF NOT EXISTS idx_finding_evidence_source ON finding_evidence_refs(source_event_id);

CREATE TABLE IF NOT EXISTS telemetry_rejected_events (
    dedup_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    device_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    severity TEXT NOT NULL,
    loss_reason TEXT NOT NULL,
    recorded_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- Redundant index cleanup: UNIQUE(tenant_id, source_event_id) already creates the lookup index.
DROP INDEX IF EXISTS idx_detection_scan_status_lookup;
`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return fmt.Errorf("failed to init schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, sequenceLedgerSchemaSQL); err != nil {
		db.Close()
		return fmt.Errorf("failed to init sequence ledger schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, buildLossLedgerSchemaSQL()); err != nil {
		db.Close()
		return fmt.Errorf("failed to init bounded loss ledger schema: %w", err)
	}
	s.db = db

	if err := s.ensureAgentStateColumnsLocked(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return fmt.Errorf("failed to upgrade agent_state columns: %w", err)
	}

	if err := s.ensureStreamGenerationSchemaLocked(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return fmt.Errorf("failed to upgrade stream generation schema: %w", err)
	}

	if err := s.initIdentity(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return err
	}

	if err := s.migrateSequenceLedgerLocked(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return fmt.Errorf("failed to migrate sequence disposition ledger: %w", err)
	}

	if err := s.ensureDetectionScanStatusSchemaLocked(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return fmt.Errorf("failed to upgrade detection_scan_status schema: %w", err)
	}

	if err := s.migrateLossLedgerSchemaLocked(ctx); err != nil {
		s.db.Close()
		s.db = nil
		return fmt.Errorf("failed to migrate loss ledger schema: %w", err)
	}

	if err := s.persistMigrationMetadataLocked(ctx); err != nil {
		log.Printf("Warning: failed to persist migration metadata: %v", err)
	}

	if err := s.backfillFindingEvidenceRefsLocked(ctx); err != nil {
		log.Printf("Warning: failed to backfill finding evidence references: %v", err)
	}

	if err := s.reconcilePendingQueueLossSidecarLocked(ctx); err != nil {
		log.Printf("Warning: failed to reconcile unrecorded queue overflow sidecar: %v", err)
	}

	// Sync initial health tracker baselines cleanly without holding SQLite locks during notification delivery.
	var evLossInit int64
	var attrDegInit, devLostInit, evRefsSatInit int
	var initPressure sql.NullString
	_ = s.db.QueryRowContext(ctx, `
		SELECT evidence_loss_total, storage_pressure_state, attribution_degraded,
		       COALESCE(device_attribution_lost, 0), evidence_refs_saturated
		FROM agent_state WHERE id = 1
	`).Scan(&evLossInit, &initPressure, &attrDegInit, &devLostInit, &evRefsSatInit)
	if s.healthTracker == nil {
		s.healthTracker = newStorageHealthTracker()
	}
	s.healthTracker.setPersistedStartupState(initPressure.String, evLossInit, attrDegInit != 0, devLostInit != 0, evRefsSatInit != 0)
	if prefixSig, pErr := s.evaluatePrefixBlockageSignalLocked(ctx, "startup"); pErr == nil && prefixSig != nil && prefixSig.State == health.StorageStatePrefixBlocked {
		s.healthTracker.setPersistedPrefixBlocked(prefixSig)
	} else {
		s.healthTracker.setPersistedPrefixBlocked(nil)
	}
	startupNotify = true

	// F01 Migration: Normalize any legacy local-offset/monotonic retry timestamps to UTC
	if err := s.migrateRetryTimestamps(ctx); err != nil {
		log.Printf("Warning: failed to migrate retry timestamps: %v", err)
	}

	if s.groupWriterCfg.Enabled {
		if err := s.startGroupWriterLocked(ctx); err != nil {
			s.db.Close()
			s.db = nil
			return err
		}
	}

	// Start maintenance task
	mCtx, mCancel := context.WithCancel(context.Background())
	s.maintenanceCancel = mCancel
	s.maintenanceWg.Add(1)
	go s.maintenanceTask(mCtx)

	return nil
}

func (s *SQLiteStorage) ensureAgentStateColumnsLocked(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(agent_state);`)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		existing[name] = true
	}
	rows.Close()

	alters := []struct {
		name string
		ddl  string
	}{
		{"dropped_total", `ALTER TABLE agent_state ADD COLUMN dropped_total INTEGER NOT NULL DEFAULT 0;`},
		{"dropped_debug", `ALTER TABLE agent_state ADD COLUMN dropped_debug INTEGER NOT NULL DEFAULT 0;`},
		{"dropped_info", `ALTER TABLE agent_state ADD COLUMN dropped_info INTEGER NOT NULL DEFAULT 0;`},
		{"dropped_warning", `ALTER TABLE agent_state ADD COLUMN dropped_warning INTEGER NOT NULL DEFAULT 0;`},
		{"rejected_before_commit_total", `ALTER TABLE agent_state ADD COLUMN rejected_before_commit_total INTEGER NOT NULL DEFAULT 0;`},
		{"rejected_dedup_evicted_total", `ALTER TABLE agent_state ADD COLUMN rejected_dedup_evicted_total INTEGER NOT NULL DEFAULT 0;`},
		{"external_queue_dropped_total", `ALTER TABLE agent_state ADD COLUMN external_queue_dropped_total INTEGER NOT NULL DEFAULT 0;`},
		{"collector_throttled_total", `ALTER TABLE agent_state ADD COLUMN collector_throttled_total INTEGER NOT NULL DEFAULT 0;`},
		{"saturated_overflow_total", `ALTER TABLE agent_state ADD COLUMN saturated_overflow_total INTEGER NOT NULL DEFAULT 0;`},
		{"critical_emergency_writes_total", `ALTER TABLE agent_state ADD COLUMN critical_emergency_writes_total INTEGER NOT NULL DEFAULT 0;`},
		{"evidence_loss_total", `ALTER TABLE agent_state ADD COLUMN evidence_loss_total INTEGER NOT NULL DEFAULT 0;`},
		{"compacted_evidence_refs_total", `ALTER TABLE agent_state ADD COLUMN compacted_evidence_refs_total INTEGER NOT NULL DEFAULT 0;`},
		{"sidecar_corrupt_total", `ALTER TABLE agent_state ADD COLUMN sidecar_corrupt_total INTEGER NOT NULL DEFAULT 0;`},
		{"loss_ledger_saturated", `ALTER TABLE agent_state ADD COLUMN loss_ledger_saturated INTEGER NOT NULL DEFAULT 0;`},
		{"attribution_degraded", `ALTER TABLE agent_state ADD COLUMN attribution_degraded INTEGER NOT NULL DEFAULT 0;`},
		{"device_attribution_lost", `ALTER TABLE agent_state ADD COLUMN device_attribution_lost INTEGER NOT NULL DEFAULT 0;`},
		{"evidence_refs_saturated", `ALTER TABLE agent_state ADD COLUMN evidence_refs_saturated INTEGER NOT NULL DEFAULT 0;`},
		{"last_evidence_loss_at", `ALTER TABLE agent_state ADD COLUMN last_evidence_loss_at DATETIME;`},
		{"storage_pressure_state", `ALTER TABLE agent_state ADD COLUMN storage_pressure_state TEXT;`},
		{"last_pressure_at", `ALTER TABLE agent_state ADD COLUMN last_pressure_at DATETIME;`},
		{"migration_status", `ALTER TABLE agent_state ADD COLUMN migration_status TEXT NOT NULL DEFAULT '';`},
		{"migrated_from_auto_vacuum", `ALTER TABLE agent_state ADD COLUMN migrated_from_auto_vacuum INTEGER;`},
		{"migrated_at", `ALTER TABLE agent_state ADD COLUMN migrated_at DATETIME;`},
		{"stream_generation_id", `ALTER TABLE agent_state ADD COLUMN stream_generation_id TEXT NOT NULL DEFAULT '';`},
		{"stream_generation_reset_count", `ALTER TABLE agent_state ADD COLUMN stream_generation_reset_count INTEGER NOT NULL DEFAULT 0;`},
		{"stream_generation_updated_at", `ALTER TABLE agent_state ADD COLUMN stream_generation_updated_at DATETIME;`},
		{"sequence_ledger_migrated", `ALTER TABLE agent_state ADD COLUMN sequence_ledger_migrated INTEGER NOT NULL DEFAULT 0;`},
		{"sequence_ledger_migrated_at", `ALTER TABLE agent_state ADD COLUMN sequence_ledger_migrated_at DATETIME;`},
	}
	for _, col := range alters {
		if !existing[col.name] {
			if _, err := s.db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add column %s: %w", col.name, err)
			}
		}
	}
	return nil
}

func (s *SQLiteStorage) tableHasColumnLocked(ctx context.Context, table, column string) (bool, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s);`, table))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

func normalizeSQLCompact(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range strings.ToLower(raw) {
		switch r {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// ensureStreamGenerationSchemaLocked upgrades legacy SQLite tables once to carry
// stream_generation_id and scope sequence uniqueness to (device_id, stream_generation_id, seq_no).
func (s *SQLiteStorage) ensureStreamGenerationSchemaLocked(ctx context.Context) error {
	hasDLQGen, err := s.tableHasColumnLocked(ctx, "dead_letter_queue", "stream_generation_id")
	if err != nil {
		return err
	}
	if !hasDLQGen {
		if _, err := s.db.ExecContext(ctx, `ALTER TABLE dead_letter_queue ADD COLUMN stream_generation_id TEXT NOT NULL DEFAULT '';`); err != nil {
			return fmt.Errorf("add column dead_letter_queue.stream_generation_id: %w", err)
		}
	}

	hasEventsGen, err := s.tableHasColumnLocked(ctx, "events", "stream_generation_id")
	if err != nil {
		return err
	}
	var eventsDDL string
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name = 'events'`).Scan(&eventsDDL); err != nil {
		return fmt.Errorf("inspect events table DDL: %w", err)
	}
	hasGenScopedUnique := strings.Contains(normalizeSQLCompact(eventsDDL), "unique(device_id,stream_generation_id,seq_no)")
	if hasEventsGen && hasGenScopedUnique {
		// Clean up any leftover staging table from an interrupted earlier run.
		_, _ = s.db.ExecContext(ctx, `DROP TABLE IF EXISTS events_v2;`)
		return nil
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS events_v2;`); err != nil {
		return fmt.Errorf("drop stale events_v2: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE events_v2 (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL DEFAULT '',
			seq_no INTEGER NOT NULL,
			severity TEXT NOT NULL,
			payload TEXT NOT NULL,
			state TEXT NOT NULL,
			attempt_count INTEGER DEFAULT 0,
			next_attempt_at DATETIME,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(device_id, stream_generation_id, seq_no)
		);
	`); err != nil {
		return fmt.Errorf("create events_v2: %w", err)
	}

	genSelectExpr := "''"
	if hasEventsGen {
		genSelectExpr = "COALESCE(stream_generation_id, '')"
	}
	copySQL := fmt.Sprintf(`
		INSERT INTO events_v2 (
			event_id, device_id, stream_generation_id, seq_no,
			severity, payload, state, attempt_count, next_attempt_at, created_at
		)
		SELECT
			event_id, device_id, %s, seq_no,
			severity, payload, state, attempt_count, next_attempt_at, created_at
		FROM events;
	`, genSelectExpr)
	if _, err := tx.ExecContext(ctx, copySQL); err != nil {
		return fmt.Errorf("copy events into events_v2: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE events;`); err != nil {
		return fmt.Errorf("drop legacy events table: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE events_v2 RENAME TO events;`); err != nil {
		return fmt.Errorf("rename events_v2 to events: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_events_pending ON events(next_attempt_at, seq_no) WHERE state = 'PENDING';`); err != nil {
		return fmt.Errorf("recreate idx_events_pending: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_events_severity ON events(severity);`); err != nil {
		return fmt.Errorf("recreate idx_events_severity: %w", err)
	}

	return tx.Commit()
}

func (s *SQLiteStorage) persistMigrationMetadataLocked(ctx context.Context) error {
	if s.migrationStatus.Status == "MIGRATED_INCREMENTAL" {
		_, err := s.db.ExecContext(ctx, `
			UPDATE agent_state
			SET migration_status = 'MIGRATED_INCREMENTAL',
			    migrated_from_auto_vacuum = ?,
			    migrated_at = CURRENT_TIMESTAMP
			WHERE id = 1
		`, s.migrationStatus.SourceAutoVacuum)
		return err
	}
	if s.migrationStatus.Status == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE agent_state
		SET migration_status = ?
		WHERE id = 1 AND (migration_status IS NULL OR migration_status = '')
	`, s.migrationStatus.Status)
	return err
}

func (s *SQLiteStorage) initIdentity(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var deviceID, streamGenID string
	err = tx.QueryRowContext(ctx, "SELECT device_id, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1").Scan(&deviceID, &streamGenID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			deviceID, err = s.migrateOrGenerateID()
			if err != nil {
				return err
			}
			// Always mint a CSPRNG UUIDv4 for a fresh stream; never derive solely from device_id.
			streamGenID = uuid.New().String()
			_, err = tx.ExecContext(ctx, `
				INSERT INTO agent_state (
					id, device_id, stream_generation_id, next_seq_no, schema_version, stream_generation_updated_at
				) VALUES (1, ?, ?, 1, '1.0.0', CURRENT_TIMESTAMP)
			`, deviceID, streamGenID)
			if err != nil {
				return fmt.Errorf("failed to insert device_id and stream_generation_id: %w", err)
			}
		} else {
			return fmt.Errorf("failed to query agent_state: %w", err)
		}
	} else if streamGenID == "" {
		// One-time migration for an existing database lacking stream_generation_id.
		streamGenID = uuid.New().String()
		if _, err = tx.ExecContext(ctx, `
			UPDATE agent_state
			SET stream_generation_id = ?,
			    stream_generation_updated_at = CURRENT_TIMESTAMP
			WHERE id = 1 AND (stream_generation_id IS NULL OR stream_generation_id = '')
		`, streamGenID); err != nil {
			return fmt.Errorf("failed to persist migrated stream_generation_id: %w", err)
		}
	}

	if err := s.backfillUntaggedStreamGenerationsTx(ctx, tx, deviceID, streamGenID); err != nil {
		return fmt.Errorf("failed to backfill legacy stream generations: %w", err)
	}

	if s.testFaultInjectIdentityCommit != nil {
		if err := s.testFaultInjectIdentityCommit(); err != nil {
			return fmt.Errorf("injected identity migration fault: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	s.deviceID = deviceID
	s.setStreamGenerationID(streamGenID)

	if _, err := os.Stat(s.identityPath); err == nil {
		if err := os.Remove(s.identityPath); err != nil {
			log.Printf("Warning: failed to remove legacy identity file: %v", err)
		}
	}
	return nil
}

// backfillUntaggedStreamGenerationsTx assigns the database's active initial generation once
// to untagged rows belonging to activeDeviceID, while giving each distinct legacy/foreign
// device_id its own independent random generation rather than sharing one generation globally.
func (s *SQLiteStorage) backfillUntaggedStreamGenerationsTx(ctx context.Context, tx *sql.Tx, activeDeviceID, activeGenID string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT device_id FROM (
			SELECT device_id FROM events WHERE stream_generation_id IS NULL OR stream_generation_id = ''
			UNION
			SELECT device_id FROM dead_letter_queue WHERE stream_generation_id IS NULL OR stream_generation_id = ''
		)
	`)
	if err != nil {
		return err
	}
	var pendingDevices []string
	for rows.Next() {
		var dev string
		if err := rows.Scan(&dev); err != nil {
			rows.Close()
			return err
		}
		pendingDevices = append(pendingDevices, dev)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, dev := range pendingDevices {
		assignedGen := activeGenID
		if dev != activeDeviceID {
			assignedGen = uuid.New().String()
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE events
			SET stream_generation_id = ?
			WHERE device_id = ? AND (stream_generation_id IS NULL OR stream_generation_id = '')
		`, assignedGen, dev); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE dead_letter_queue
			SET stream_generation_id = ?
			WHERE device_id = ? AND (stream_generation_id IS NULL OR stream_generation_id = '')
		`, assignedGen, dev); err != nil {
			return err
		}
	}
	return nil
}

func (s *SQLiteStorage) migrateOrGenerateID() (string, error) {
	if s.identityPath != "" {
		data, err := os.ReadFile(s.identityPath)
		if err == nil {
			var id identity.Identity
			if err := json.Unmarshal(data, &id); err != nil {
				return "", fmt.Errorf("failed to parse legacy identity file: %w", err)
			}
			if id.DeviceID != "" {
				return id.DeviceID, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("failed to read legacy identity file: %w", err)
		}
	}
	return uuid.New().String(), nil
}

func isCriticalSeverity(sev string) bool {
	return sev == "CRITICAL" || sev == "FATAL"
}

func verifyIdempotentEventMatch(event *events.CanonicalEvent, existingDev, existingGen string, existingSeq int64, existingPayload, locationLabel string) error {
	if event.DeviceID != "" && existingDev != "" && event.DeviceID != existingDev {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different device_id (%s != %s)",
			ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingDev, event.DeviceID)
	}
	if event.StreamGenerationID != "" && existingGen != "" && event.StreamGenerationID != existingGen {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different stream_generation_id (%s != %s)",
			ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingGen, event.StreamGenerationID)
	}
	if event.SeqNo != 0 && event.SeqNo != existingSeq {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different seq_no (%d != %d)",
			ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingSeq, event.SeqNo)
	}

	if event.DeviceID == "" {
		event.DeviceID = existingDev
	}
	if event.StreamGenerationID == "" {
		event.StreamGenerationID = existingGen
	}
	event.SeqNo = existingSeq

	if existingEv, decErr := events.Deserialize([]byte(existingPayload)); decErr == nil {
		if existingEv.DeviceID == "" {
			existingEv.DeviceID = existingDev
		}
		if existingEv.StreamGenerationID == "" {
			existingEv.StreamGenerationID = existingGen
		}
		if existingEv.SeqNo == 0 {
			existingEv.SeqNo = existingSeq
		}
		existingNorm, err1 := existingEv.Serialize()
		incomingBytes, err2 := event.Serialize()
		if err1 == nil && err2 == nil && bytes.Equal(existingNorm, incomingBytes) {
			return nil
		}
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different payload", ErrStoreFailedBeforeCommit, event.EventID, locationLabel)
	}

	payloadBytes, _ := event.Serialize()
	if existingPayload == string(payloadBytes) {
		return nil
	}
	return fmt.Errorf("%w: integrity error: event_id %s already %s with different payload", ErrStoreFailedBeforeCommit, event.EventID, locationLabel)
}

func (s *SQLiteStorage) Store(ctx context.Context, event *events.CanonicalEvent) error {
	if event == nil {
		return fmt.Errorf("%w: nil canonical event", ErrStoreFailedBeforeCommit)
	}
	if w := s.activeWriter(); w != nil {
		errs, err := w.storeBatch(ctx, []*events.CanonicalEvent{event})
		if !w.shouldFallbackOnRollback(err) {
			if err != nil {
				return err
			}
			if len(errs) > 0 && errs[0] != nil {
				return errs[0]
			}
			return nil
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.Store(ctx, event)
	}
	defer s.mu.Unlock()

	if s.db == nil {
		return fmt.Errorf("%w: DB not initialized", ErrStoreFailedBeforeCommit)
	}

	if event.EventID == "" {
		return fmt.Errorf("%w: event_id must not be empty", ErrStoreFailedBeforeCommit)
	}

	// F05: Check idempotency BEFORE quota enforcement and BEFORE validating against a rotated stream generation.
	// A retry of an already-committed or already-dead-lettered event must preserve its original generation identity
	// and must not trigger destructive quota pruning or return false quota errors.
	var existingDev, existingGen, existingPayload string
	var existingSeqNo int64
	err := s.db.QueryRowContext(ctx, "SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM events WHERE event_id = ?", event.EventID).
		Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in events")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	err = s.db.QueryRowContext(ctx, "SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM dead_letter_queue WHERE event_id = ?", event.EventID).
		Scan(&existingDev, &existingGen, &existingSeqNo, &existingPayload)
	if err == nil {
		return verifyIdempotentEventMatch(event, existingDev, existingGen, existingSeqNo, existingPayload, "exists in DLQ")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if event.DeviceID != "" && event.DeviceID != s.deviceID {
		return fmt.Errorf("%w: integrity error: event device_id %q does not match authoritative device_id %q",
			ErrStoreFailedBeforeCommit, event.DeviceID, s.deviceID)
	}

	// Event is verified new. Now enforce soft quota before disk allocation.
	estBytes, _ := json.Marshal(event)
	estimatedSize := int64(len(estBytes)) + 1024

	quotaSignals, qErr := s.enforceQuotaLocked(ctx, event.Severity, estimatedSize)
	pendingSignals = append(pendingSignals, quotaSignals...)
	if qErr != nil {
		if isCriticalSeverity(event.Severity) {
			log.Printf("CRITICAL TELEMETRY LOSS: storage emergency, unable to persist event: %v", qErr)
		} else {
			rejTotal, attrDeg, devLost, recErr := s.safeRecordRejectedLossLocked(ctx, event.TenantID, event.Source, event.Severity, event.EventID, "storage_emergency")
			if attrDeg {
				pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("rejected_before_commit", devLost))
			}
			pendingSignals = append(pendingSignals, health.Signal{
				Type:       health.SignalTypeStorageRejected,
				State:      health.StorageStateRejected,
				Message:    fmt.Sprintf("non-critical event %s (%s/%s) rejected before commit: %v", event.EventID, event.TenantID, event.Source, qErr),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"rejected_before_commit_total": rejTotal,
					"accounting_recorded":          recErr == nil,
					"tenant_id":                    event.TenantID,
					"source":                       event.Source,
					"severity":                     event.Severity,
					"event_id":                     event.EventID,
				},
			})
		}
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, qErr)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	defer tx.Rollback()

	// Double-check inside transaction in case of concurrent writes under different locks
	var txDev, txGen, txPayload string
	var txSeq int64
	if checkErr := tx.QueryRowContext(ctx, "SELECT device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM events WHERE event_id = ?", event.EventID).
		Scan(&txDev, &txGen, &txSeq, &txPayload); checkErr == nil {
		return verifyIdempotentEventMatch(event, txDev, txGen, txSeq, txPayload, "exists in events")
	}

	var nextSeqNo int64
	var activeGenID string
	err = tx.QueryRowContext(ctx, "SELECT next_seq_no, COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1").Scan(&nextSeqNo, &activeGenID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	if activeGenID == "" {
		return fmt.Errorf("%w: storage stream_generation_id is missing", ErrStoreFailedBeforeCommit)
	}
	if event.StreamGenerationID != "" && event.StreamGenerationID != activeGenID {
		return fmt.Errorf("%w: integrity error: event stream_generation_id %q does not match active stream generation %q",
			ErrStoreFailedBeforeCommit, event.StreamGenerationID, activeGenID)
	}

	event.DeviceID = s.deviceID
	event.StreamGenerationID = activeGenID
	event.SeqNo = nextSeqNo

	payloadBytes, err := event.Serialize()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}
	payloadStr := string(payloadBytes)

	_, err = tx.ExecContext(ctx, `
		INSERT INTO events (event_id, device_id, stream_generation_id, seq_no, severity, payload, state)
		VALUES (?, ?, ?, ?, ?, ?, 'PENDING')
	`, event.EventID, s.deviceID, activeGenID, event.SeqNo, event.Severity, payloadStr)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	var evRefsSaturated bool
	if event.Category == "detection/finding" && event.Metadata != nil {
		evIDs := extractStringSlice(event.Metadata["evidence_event_ids"])
		var idxErr error
		evRefsSaturated, idxErr = s.indexFindingEvidenceTx(ctx, tx, event.EventID, event.TenantID, event.Severity, evIDs)
		if idxErr != nil {
			return fmt.Errorf("%w: failed to index finding evidence refs: %w", ErrStoreFailedBeforeCommit, idxErr)
		}
	}

	_, err = tx.ExecContext(ctx, "UPDATE agent_state SET next_seq_no = next_seq_no + 1 WHERE id = 1")
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, err)
	}

	if err := s.recordStoredSequenceStateTx(ctx, tx, s.deviceID, activeGenID, event); err != nil {
		return err
	}

	if s.testFaultInjectCommit != nil {
		if err := s.testFaultInjectCommit(); err != nil {
			return fmt.Errorf("%w: test injected fault: %w", ErrStoreUncertain, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: %w", ErrStoreUncertain, err)
	}
	s.setStreamGenerationID(activeGenID)
	if evRefsSaturated {
		pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("finding_index"))
	}
	if s.healthTracker != nil && s.healthTracker.isPrefixBlocked() {
		if prefixSig, pErr := s.evaluatePrefixBlockageSignalLocked(ctx, "store_commit"); pErr == nil && prefixSig != nil {
			pendingSignals = append(pendingSignals, *prefixSig)
		}
	}

	return nil
}

func deterministicScanStatusID(tenantID, sourceEventID string) string {
	namespace := uuid.MustParse("6ba7b812-9dad-11d1-80b4-00c04fd430c8")
	dedupString := fmt.Sprintf("%s:scan_status:%s", tenantID, sourceEventID)
	return uuid.NewSHA1(namespace, []byte(dedupString)).String()
}

func scanStatusQuotaSeverity(status string) string {
	switch status {
	case "FAILED", "COMPLETE_WITH_FINDINGS":
		return "CRITICAL"
	case "PARTIAL_SCAN_BUDGET_EXCEEDED", "PARTIAL_SCAN_RULE_TIMEOUT":
		return "WARNING"
	default:
		return "INFO"
	}
}

// StoreBatch persists a slice of canonical events atomically via SQLiteGroupWriter when active,
// falling back to sequential legacy Store execution when SQLiteGroupWriter is disabled.
func (s *SQLiteStorage) StoreBatch(ctx context.Context, eventsList []*events.CanonicalEvent) ([]error, error) {
	if len(eventsList) == 0 {
		return nil, nil
	}
	if w := s.activeWriter(); w != nil {
		errs, err := w.storeBatch(ctx, eventsList)
		if !w.shouldFallbackOnRollback(err) {
			return errs, err
		}
	}
	errs := make([]error, len(eventsList))
	for i, ev := range eventsList {
		errs[i] = s.Store(ctx, ev)
	}
	return errs, nil
}

// StoreScanStatus persists a detection scan outcome under s.mu (or SQLiteGroupWriter when enabled)
// and the unified SQLite disk quota boundary.
func (s *SQLiteStorage) StoreScanStatus(ctx context.Context, rec *interfaces.ScanStatusRecord) error {
	if rec == nil || rec.SourceEventID == "" {
		return fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
	}
	if w := s.activeWriter(); w != nil {
		errs, err := w.storeScanStatusBatch(ctx, []*interfaces.ScanStatusRecord{rec})
		if !w.shouldFallbackOnRollback(err) {
			if err != nil {
				return err
			}
			if len(errs) > 0 && errs[0] != nil {
				return errs[0]
			}
			return nil
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.StoreScanStatus(ctx, rec)
	}
	defer s.mu.Unlock()

	if s.db == nil {
		return fmt.Errorf("%w: DB not initialized", ErrStoreFailedBeforeCommit)
	}
	if rec == nil || rec.SourceEventID == "" {
		return fmt.Errorf("%w: scan status record and source_event_id are required", ErrStoreFailedBeforeCommit)
	}

	target, valErr := s.resolveScanStatusTargetLocked(ctx, rec)
	if valErr != nil {
		return valErr
	}

	partialReasons := nonNilSlice(rec.PartialReasons)
	partialJSONBytes, err := json.Marshal(partialReasons)
	if err != nil {
		return fmt.Errorf("%w: failed to marshal partial_reasons: %w", ErrStoreFailedBeforeCommit, err)
	}
	errs := nonNilSlice(rec.Errors)
	errorsJSONBytes, err := json.Marshal(errs)
	if err != nil {
		return fmt.Errorf("%w: failed to marshal errors: %w", ErrStoreFailedBeforeCommit, err)
	}

	statusID := deterministicScanStatusID(rec.TenantID, rec.SourceEventID)
	resolvedDev, resolvedGen, resolvedSeq := rec.DeviceID, rec.StreamGenerationID, rec.SeqNo
	if target.hasStream {
		resolvedDev = target.deviceID
		resolvedGen = target.streamGenID
		resolvedSeq = target.seqNo
	}

	// Enforce explicit payload bounds before commit without silently truncating Errors or PartialReasons.
	boundsCandidate := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           rec.TenantID,
		DeviceID:           resolvedDev,
		StreamGenerationID: resolvedGen,
		SourceEventID:      rec.SourceEventID,
		SourceSeqNo:        resolvedSeq,
		ScanStatus:         rec.Status,
		TotalRules:         rec.TotalRules,
		RulesEvaluated:     rec.RulesEvaluated,
		RulesSkipped:       rec.RulesSkipped,
		RulesTimedOut:      rec.RulesTimedOut,
		FindingsCount:      rec.FindingsCount,
		PartialReasons:     partialReasons,
		Errors:             errs,
		DurationMS:         rec.DurationMS,
	}
	if boundsErr := boundsCandidate.CheckBounds(); boundsErr != nil {
		pendingSignals = append(pendingSignals, health.Signal{
			Type:       health.SignalTypeStorageRejected,
			State:      health.StorageStateRejected,
			Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, boundsErr),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"rejection_cause":       "scan_status_oversized",
				"tenant_id":             rec.TenantID,
				"source_event_id":       rec.SourceEventID,
				"errors_count":          len(errs),
				"partial_reasons_count": len(partialReasons),
				"errors_json_bytes":     len(errorsJSONBytes),
				"partial_json_bytes":    len(partialJSONBytes),
			},
		})
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, boundsErr)
	}

	// Fast idempotency check before invoking quota pruning/emergency state updates.
	var prevStatus, prevPartial, prevErrs, prevDev, prevGen string
	var prevTotal, prevEval, prevSkip, prevTO, prevFindings int
	var prevSeq, prevDurMS int64
	existErr := s.db.QueryRowContext(ctx, `
		SELECT scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(device_id, ''), COALESCE(stream_generation_id, ''), COALESCE(source_seq_no, 0)
		FROM detection_scan_status
		WHERE tenant_id = ? AND source_event_id = ?
	`, rec.TenantID, rec.SourceEventID).Scan(
		&prevStatus, &prevTotal, &prevEval, &prevSkip, &prevTO, &prevFindings,
		&prevPartial, &prevErrs, &prevDurMS, &prevDev, &prevGen, &prevSeq,
	)
	if existErr == nil {
		if prevStatus == rec.Status &&
			prevTotal == rec.TotalRules &&
			prevEval == rec.RulesEvaluated &&
			prevSkip == rec.RulesSkipped &&
			prevTO == rec.RulesTimedOut &&
			prevFindings == rec.FindingsCount &&
			prevPartial == string(partialJSONBytes) &&
			prevErrs == string(errorsJSONBytes) &&
			prevDurMS == rec.DurationMS &&
			prevDev == resolvedDev &&
			prevGen == resolvedGen &&
			prevSeq == resolvedSeq {
			ledgerDone := true
			if target.hasStream {
				var curDisp string
				dispErr := s.db.QueryRowContext(ctx, `
					SELECT disposition
					FROM detection_sequence_states
					WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
				`, target.deviceID, target.streamGenID, target.seqNo).Scan(&curDisp)
				if dispErr == nil && curDisp != SequenceDispositionScanned {
					ledgerDone = false
				}
			}
			if ledgerDone {
				return nil
			}
		}
	} else if !errors.Is(existErr, sql.ErrNoRows) {
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, existErr)
	}

	estSize := int64(len(partialJSONBytes)+len(errorsJSONBytes)) + 512
	if existErr == nil {
		// In-place UPSERT overwrites existing row; account only small delta margin unless expanding significantly.
		delta := int64(len(partialJSONBytes)+len(errorsJSONBytes)) - int64(len(prevPartial)+len(prevErrs))
		if delta < 64 {
			delta = 64
		}
		estSize = delta
	}

	quotaSev := scanStatusQuotaSeverity(rec.Status)
	quotaSignals, qErr := s.enforceQuotaLocked(ctx, quotaSev, estSize)
	pendingSignals = append(pendingSignals, quotaSignals...)
	if qErr != nil {
		if !isCriticalSeverity(quotaSev) {
			rejTotal, attrDeg, devLost, recErr := s.safeRecordRejectedLossLocked(ctx, rec.TenantID, "detection_scan_status", quotaSev, statusID, "storage_emergency")
			if attrDeg {
				pendingSignals = append(pendingSignals, makeAttributionDegradedSignal("rejected_scan_status", devLost))
			}
			pendingSignals = append(pendingSignals, health.Signal{
				Type:       health.SignalTypeStorageRejected,
				State:      health.StorageStateRejected,
				Message:    fmt.Sprintf("scan status for event %s (%s) rejected before commit: %v", rec.SourceEventID, rec.TenantID, qErr),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"rejected_before_commit_total": rejTotal,
					"accounting_recorded":          recErr == nil,
					"tenant_id":                    rec.TenantID,
					"source":                       "detection_scan_status",
					"severity":                     quotaSev,
					"source_event_id":              rec.SourceEventID,
				},
			})
		}
		return fmt.Errorf("%w: %w", ErrStoreFailedBeforeCommit, qErr)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("%w: failed to begin scan status transaction: %w", ErrStoreUncertain, err)
	}
	defer tx.Rollback()

	unchangedPayloadPred := `
				(excluded.device_id = '' OR detection_scan_status.device_id = excluded.device_id)
				 AND (excluded.stream_generation_id = '' OR detection_scan_status.stream_generation_id = excluded.stream_generation_id)
				 AND (excluded.source_seq_no <= 0 OR detection_scan_status.source_seq_no = excluded.source_seq_no)
				 AND detection_scan_status.scan_status = excluded.scan_status
				 AND detection_scan_status.total_rules = excluded.total_rules
				 AND detection_scan_status.rules_evaluated = excluded.rules_evaluated
				 AND detection_scan_status.rules_skipped = excluded.rules_skipped
				 AND detection_scan_status.rules_timed_out = excluded.rules_timed_out
				 AND detection_scan_status.findings_count = excluded.findings_count
				 AND detection_scan_status.partial_reasons = excluded.partial_reasons
				 AND detection_scan_status.errors = excluded.errors
				 AND detection_scan_status.duration_ms = excluded.duration_ms`
	upsertSQL := fmt.Sprintf(`
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id,
			device_id, stream_generation_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(tenant_id, source_event_id) DO UPDATE SET
			device_id = CASE WHEN excluded.device_id != '' THEN excluded.device_id ELSE detection_scan_status.device_id END,
			stream_generation_id = CASE WHEN excluded.stream_generation_id != '' THEN excluded.stream_generation_id ELSE detection_scan_status.stream_generation_id END,
			source_seq_no = CASE WHEN excluded.source_seq_no > 0 THEN excluded.source_seq_no ELSE detection_scan_status.source_seq_no END,
			scan_status = excluded.scan_status,
			total_rules = excluded.total_rules,
			rules_evaluated = excluded.rules_evaluated,
			rules_skipped = excluded.rules_skipped,
			rules_timed_out = excluded.rules_timed_out,
			findings_count = excluded.findings_count,
			partial_reasons = excluded.partial_reasons,
			errors = excluded.errors,
			duration_ms = excluded.duration_ms,
			status_acked = CASE WHEN %[1]s THEN detection_scan_status.status_acked ELSE 0 END,
			status_acked_at = CASE WHEN %[1]s THEN detection_scan_status.status_acked_at ELSE NULL END,
			transport_attempt_count = CASE WHEN %[1]s THEN detection_scan_status.transport_attempt_count ELSE 0 END,
			next_transport_attempt_at = CASE WHEN %[1]s THEN detection_scan_status.next_transport_attempt_at ELSE NULL END,
			last_transport_error = CASE WHEN %[1]s THEN detection_scan_status.last_transport_error ELSE '' END,
			transport_conflict = CASE WHEN %[1]s THEN detection_scan_status.transport_conflict ELSE 0 END,
			transport_conflict_reason = CASE WHEN %[1]s THEN detection_scan_status.transport_conflict_reason ELSE '' END,
			transport_state = CASE WHEN %[1]s THEN detection_scan_status.transport_state ELSE 'PENDING' END,
			created_at = CURRENT_TIMESTAMP;
	`, unchangedPayloadPred)

	_, err = tx.ExecContext(ctx, upsertSQL,
		statusID,
		rec.SourceEventID,
		rec.TenantID,
		resolvedDev,
		resolvedGen,
		resolvedSeq,
		rec.Status,
		rec.TotalRules,
		rec.RulesEvaluated,
		rec.RulesSkipped,
		rec.RulesTimedOut,
		rec.FindingsCount,
		string(partialJSONBytes),
		string(errorsJSONBytes),
		rec.DurationMS,
	)
	if err != nil {
		return fmt.Errorf("%w: failed to store detection scan status: %w", ErrStoreUncertain, err)
	}

	if err := s.markSequenceScannedTx(ctx, tx, target, rec.SourceEventID, rec.TenantID, rec.Status); err != nil {
		return fmt.Errorf("%w: %w", ErrStoreUncertain, err)
	}

	if s.testFaultInjectScanStatusCommit != nil {
		if err := s.testFaultInjectScanStatusCommit(); err != nil {
			return fmt.Errorf("%w: injected scan status commit fault: %w", ErrStoreUncertain, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: failed to commit detection scan status: %w", ErrStoreUncertain, err)
	}

	if prefixSig, pErr := s.evaluatePrefixBlockageSignalLocked(ctx, "store_scan_status"); pErr == nil && prefixSig != nil {
		if prefixSig.State == health.StorageStatePrefixBlocked || (s.healthTracker != nil && s.healthTracker.isPrefixBlocked()) {
			pendingSignals = append(pendingSignals, *prefixSig)
		}
	}
	return nil
}

// GetScanStatusRecord retrieves a durable scan status record safely under s.mu.
func (s *SQLiteStorage) GetScanStatusRecord(ctx context.Context, tenantID, sourceEventID string) (*interfaces.ScanStatusRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	lookup, err := s.lookupScanStatusLocked(ctx, tenantID, sourceEventID)
	if err != nil {
		return nil, err
	}
	if lookup.Outcome == interfaces.ScanStatusOutcomeFound && lookup.Record != nil {
		return lookup.Record, nil
	}
	return nil, scanStatusErrorFromLookup(lookup)
}

func (s *SQLiteStorage) effectiveWALAutoCheckpoint(pageSize int64) int {
	if s.groupWriterCfg.WALAutoCheckpoint > 0 {
		return s.groupWriterCfg.WALAutoCheckpoint
	}
	if pageSize <= 0 {
		return 1000
	}
	// Preserve SQLite's default ~4.096 MB WAL auto-checkpoint budget when group writer
	// is inactive; when active, allow ~12.288 MB WAL accumulation so burst writes
	// coalesce in WAL before checkpointing while staying well below the 50 MiB quota.
	walBytes := int64(4096 * 1000)
	if s.groupWriterCfg.Enabled {
		walBytes = 4096 * 3000
	}
	ckpt := int(walBytes / pageSize)
	if ckpt < 250 {
		return 250
	}
	return ckpt
}

// StoreDetectionBatch persists findings and terminal scan status records atomically via SQLiteGroupWriter
// when active, falling back cleanly to StoreBatch + StoreScanStatusBatch when disabled or unavailable.
func (s *SQLiteStorage) StoreDetectionBatch(ctx context.Context, findings []*events.CanonicalEvent, findingToStatusIdx []int, records []*interfaces.ScanStatusRecord) ([]error, []error, error) {
	if w := s.activeWriter(); w != nil {
		fErrs, sErrs, err := w.storeDetectionBatch(ctx, findings, findingToStatusIdx, records)
		if !w.shouldFallbackOnRollback(err) {
			return fErrs, sErrs, err
		}
	}
	var fErrs []error
	if len(findings) > 0 {
		var err error
		fErrs, err = s.StoreBatch(ctx, findings)
		if err != nil {
			return nil, nil, err
		}
	}
	failedByStatusIdx := make(map[int]bool)
	for i, fe := range fErrs {
		if fe != nil && i < len(findingToStatusIdx) && findingToStatusIdx[i] >= 0 {
			failedByStatusIdx[findingToStatusIdx[i]] = true
		}
	}
	stErrs := make([]error, len(records))
	var runnableIdx []int
	var runnableRecs []*interfaces.ScanStatusRecord
	for i, rec := range records {
		if failedByStatusIdx[i] {
			stErrs[i] = ErrStatusSkippedDueToFindingFailure
			continue
		}
		runnableIdx = append(runnableIdx, i)
		runnableRecs = append(runnableRecs, rec)
	}
	if len(runnableRecs) > 0 {
		subErrs, err := s.StoreScanStatusBatch(ctx, runnableRecs)
		if err != nil {
			return fErrs, nil, err
		}
		for pos, idx := range runnableIdx {
			if pos < len(subErrs) {
				stErrs[idx] = subErrs[pos]
			}
		}
	}
	return fErrs, stErrs, nil
}

// CommitForwarderBatch commits accepted event deletions and scan status transport updates
// in one SQLiteGroupWriter transaction when active (or sequential disabled fallback).
func (s *SQLiteStorage) CommitForwarderBatch(ctx context.Context, batch ForwarderMutationBatch) (ForwarderBatchResult, error) {
	if w := s.activeWriter(); w != nil {
		res, err := w.commitForwarderBatch(ctx, batch)
		if !w.shouldFallbackOnRollback(err) {
			return res, err
		}
	}
	res := ForwarderBatchResult{
		StatusAckErrs:           make([]error, len(batch.StatusAcks)),
		StatusFailureErrs:       make([]error, len(batch.StatusFailures)),
		StatusConflictErrs:      make([]error, len(batch.StatusConflicts)),
		StatusPermanentFailErrs: make([]error, len(batch.StatusPermanentFailures)),
	}
	if len(batch.RemoveEventIDs) > 0 {
		res.RemoveErr = s.RemoveEventsBatch(ctx, batch.RemoveEventIDs)
	}
	for i, ack := range batch.StatusAcks {
		res.StatusAckErrs[i] = s.AckScanStatusBatch(ctx, ack.TenantID, ack.DeviceID, ack.Targets)
	}
	for i, fail := range batch.StatusFailures {
		res.StatusFailureErrs[i] = s.MarkScanStatusTransportFailed(ctx, fail.TenantID, fail.Targets, fail.RetryAfter, fail.SendErr)
	}
	for i, conf := range batch.StatusConflicts {
		res.StatusConflictErrs[i] = s.MarkScanStatusTransportConflict(ctx, conf.TenantID, conf.StatusID, conf.PayloadSHA256, conf.Reason)
	}
	for i, perm := range batch.StatusPermanentFailures {
		res.StatusPermanentFailErrs[i] = s.MarkScanStatusTransportPermanentFailure(ctx, perm.TenantID, perm.StatusID, perm.PayloadSHA256, perm.TerminalState, perm.Reason)
	}
	return res, nil
}

// StoreScanStatusBatch persists detection scan status records cleanly via SQLiteGroupWriter
// when enabled, falling back to sequential legacy StoreScanStatus calls when disabled.
func (s *SQLiteStorage) StoreScanStatusBatch(ctx context.Context, records []*interfaces.ScanStatusRecord) ([]error, error) {
	if len(records) == 0 {
		return nil, nil
	}
	if w := s.activeWriter(); w != nil {
		errs, err := w.storeScanStatusBatch(ctx, records)
		if !w.shouldFallbackOnRollback(err) {
			return errs, err
		}
	}
	errs := make([]error, len(records))
	for i, rec := range records {
		errs[i] = s.StoreScanStatus(ctx, rec)
	}
	return errs, nil
}

type storageFootprint struct {
	dbBytes       int64
	walBytes      int64
	shmBytes      int64
	physicalTotal int64
	pageCount     int64
	pageSize      int64
	freelistCount int64
	freelistBytes int64
	logicalUsed   int64
	autoVacuum    int64
}

func (s *SQLiteStorage) measureFootprintLocked(ctx context.Context) (storageFootprint, error) {
	return s.measureFootprintOn(ctx, s.db)
}

func (s *SQLiteStorage) measureFootprintOn(ctx context.Context, q sqlQueryRunner) (storageFootprint, error) {
	physTotal, dbSz, walSz, shmSz, err := s.statSQLiteSizes()
	if err != nil {
		return storageFootprint{}, err
	}
	var pageCount, pageSize, freelistCount, autoVac int64
	if err := q.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pageCount); err != nil {
		return storageFootprint{}, err
	}
	if err := q.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&pageSize); err != nil {
		return storageFootprint{}, err
	}
	if err := q.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freelistCount); err != nil {
		return storageFootprint{}, err
	}
	if err := q.QueryRowContext(ctx, "PRAGMA auto_vacuum;").Scan(&autoVac); err != nil {
		return storageFootprint{}, err
	}

	activePages := pageCount - freelistCount
	if activePages < 0 {
		activePages = 0
	}
	freelistBytes := freelistCount * pageSize
	logicalUsed := activePages*pageSize + walSz + shmSz

	return storageFootprint{
		dbBytes:       dbSz,
		walBytes:      walSz,
		shmBytes:      shmSz,
		physicalTotal: physTotal,
		pageCount:     pageCount,
		pageSize:      pageSize,
		freelistCount: freelistCount,
		freelistBytes: freelistBytes,
		logicalUsed:   logicalUsed,
		autoVacuum:    autoVac,
	}, nil
}

func (s *SQLiteStorage) compactLocked(ctx context.Context) (fp storageFootprint, ckptBusy int, err error) {
	return s.compactOn(ctx, s.db)
}

func (s *SQLiteStorage) compactOn(ctx context.Context, q sqlQueryRunner) (fp storageFootprint, ckptBusy int, err error) {
	fp, err = s.measureFootprintOn(ctx, q)
	if err != nil {
		return fp, 0, err
	}
	if fp.autoVacuum == 2 && fp.freelistCount > 0 {
		if _, vErr := q.ExecContext(ctx, "PRAGMA incremental_vacuum;"); vErr != nil {
			log.Printf("Warning: SQLite incremental_vacuum returned error during quota compaction: %v", vErr)
		}
	}
	var logFrames, ckptFrames int
	if cpErr := q.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&ckptBusy, &logFrames, &ckptFrames); cpErr != nil {
		return fp, 0, fmt.Errorf("wal_checkpoint(TRUNCATE) failed: %w", cpErr)
	}
	fp, err = s.measureFootprintOn(ctx, q)
	return fp, ckptBusy, err
}

type pruneBatchOutcome struct {
	rowsPruned            int64
	evidenceLossDelta     int64
	evidenceLossTotal     int64
	relatedFindingIDs     []string
	ledgerSaturated       bool
	attributionDegraded   bool
	deviceAttributionLost bool
	evidenceRefsSaturated bool
	prefixBlockSignal     *health.Signal
}

func (s *SQLiteStorage) pruneQuotaBatchLocked(ctx context.Context, sev string, batchSize int) (int64, error) {
	out, err := s.pruneQuotaBatchDetailedLocked(ctx, sev, batchSize)
	return out.rowsPruned, err
}

func (s *SQLiteStorage) pruneQuotaBatchDetailedLocked(ctx context.Context, sev string, batchSize int) (pruneBatchOutcome, error) {
	return s.pruneQuotaBatchDetailedOn(ctx, s.db, sev, batchSize)
}

func (s *SQLiteStorage) pruneQuotaBatchDetailedOn(ctx context.Context, runner sqlRunner, sev string, batchSize int) (pruneBatchOutcome, error) {
	var outcome pruneBatchOutcome

	tx, err := runner.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return outcome, fmt.Errorf("failed to begin quota pruning tx: %w", err)
	}
	defer tx.Rollback()

	type candidateRow struct {
		eventID     string
		deviceID    string
		streamGenID string
		seqNo       int64
		severity    string
		payload     string
	}

	candRows, err := tx.QueryContext(ctx, `
		SELECT event_id, device_id, COALESCE(stream_generation_id, ''), seq_no, severity, payload
		FROM events
		WHERE severity = ? AND state = 'PENDING'
		ORDER BY seq_no ASC
		LIMIT ?
	`, sev, batchSize)
	if err != nil {
		return outcome, err
	}

	var candidates []candidateRow
	for candRows.Next() {
		var c candidateRow
		if err := candRows.Scan(&c.eventID, &c.deviceID, &c.streamGenID, &c.seqNo, &c.severity, &c.payload); err != nil {
			candRows.Close()
			return outcome, err
		}
		candidates = append(candidates, c)
	}
	if err := candRows.Err(); err != nil {
		candRows.Close()
		return outcome, err
	}
	candRows.Close()

	rows := int64(len(candidates))
	if rows == 0 {
		return outcome, nil
	}

	placeholders := strings.Repeat("?,", len(candidates))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]interface{}, 0, len(candidates))
	for _, c := range candidates {
		args = append(args, c.eventID)
	}

	// Lookup any ACTIVE findings referencing candidate source events in one batched query (preserving tenant attribution).
	type activeRef struct {
		tenantID  string
		findingID string
	}
	activeRefsBySource := make(map[string][]activeRef)
	refRows, refErr := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT source_event_id, tenant_id, finding_event_id
		FROM finding_evidence_refs
		WHERE evidence_state = 'ACTIVE' AND source_event_id IN (%s)
		ORDER BY finding_event_id ASC
	`, placeholders), args...)
	if refErr != nil {
		return outcome, refErr
	}
	for refRows.Next() {
		var srcID, tID, findID string
		if err := refRows.Scan(&srcID, &tID, &findID); err != nil {
			refRows.Close()
			return outcome, err
		}
		activeRefsBySource[srcID] = append(activeRefsBySource[srcID], activeRef{tenantID: tID, findingID: findID})
	}
	refRows.Close()

	lossInputs := make([]lossRecordInput, 0, len(candidates))
	prunedSeqCandidates := make([]quotaPrunedCandidate, 0, len(candidates))
	var affectedFindingIDs []string
	var evidenceLossDelta int64

	for _, c := range candidates {
		parsed := parsePayloadForLoss(c.payload)
		prunedSeqCandidates = append(prunedSeqCandidates, quotaPrunedCandidate{
			eventID:     c.eventID,
			deviceID:    c.deviceID,
			streamGenID: c.streamGenID,
			seqNo:       c.seqNo,
			tenantID:    parsed.TenantID,
			category:    parsed.Category,
		})
		var refFindings []string
		for _, ar := range activeRefsBySource[c.eventID] {
			if parsed.TenantID == "" || ar.tenantID == "" || ar.tenantID == parsed.TenantID {
				refFindings = append(refFindings, ar.findingID)
			}
		}
		isFinding := (parsed.Category == "detection/finding")

		lossKind := LossKindQuotaPruned
		lossReason := "quota_pruning_fifo"
		var related []string
		relatedTrunc := false

		if len(refFindings) > 0 {
			lossKind = LossKindQuotaPrunedEvidence
			lossReason = "QUOTA_PRUNED_FINDING_EVIDENCE"
			related, relatedTrunc = mergeBoundedIDsWithFlag(related, refFindings, maxRelatedFindingIDs, relatedTrunc)
			affectedFindingIDs = mergeBoundedIDs(affectedFindingIDs, refFindings, maxRelatedFindingIDs)
			evidenceLossDelta++

			if _, uErr := tx.ExecContext(ctx, `
				UPDATE finding_evidence_refs
				SET evidence_state = 'PRUNED_UNEXPORTED',
				    loss_reason = 'QUOTA_PRUNED_FINDING_EVIDENCE',
				    updated_at = CURRENT_TIMESTAMP
				WHERE source_event_id = ? AND evidence_state = 'ACTIVE' AND (tenant_id = ? OR ? = '')
			`, c.eventID, parsed.TenantID, parsed.TenantID); uErr != nil {
				return outcome, uErr
			}
		}

		if isFinding {
			lossKind = LossKindQuotaPrunedFinding
			lossReason = "QUOTA_PRUNED_FINDING"
			related, relatedTrunc = mergeBoundedIDsWithFlag(related, []string{c.eventID}, maxRelatedFindingIDs, relatedTrunc)
			affectedFindingIDs = mergeBoundedIDs(affectedFindingIDs, []string{c.eventID}, maxRelatedFindingIDs)
			if len(refFindings) == 0 {
				evidenceLossDelta++
			}
			if _, uErr := tx.ExecContext(ctx, `
				UPDATE finding_evidence_refs
				SET evidence_state = 'FINDING_PRUNED',
				    loss_reason = 'QUOTA_PRUNED_FINDING',
				    updated_at = CURRENT_TIMESTAMP
				WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
			`, c.eventID, parsed.TenantID, parsed.TenantID); uErr != nil {
				return outcome, uErr
			}
		}

		lossInputs = append(lossInputs, lossRecordInput{
			DeviceID:                 c.deviceID,
			TenantID:                 parsed.TenantID,
			Source:                   parsed.Source,
			LossKind:                 lossKind,
			Severity:                 c.severity,
			SeqNo:                    c.seqNo,
			EventID:                  c.eventID,
			LossReason:               lossReason,
			RelatedFindingIDs:        related,
			RelatedFindingsTruncated: relatedTrunc,
		})
	}

	pruneIDs := make([]string, 0, len(args))
	for _, a := range args {
		if idStr, ok := a.(string); ok && idStr != "" {
			pruneIDs = append(pruneIDs, idStr)
		}
	}
	if err := s.preserveCompactSequenceIdentitiesTx(ctx, tx, pruneIDs); err != nil {
		return outcome, err
	}

	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM events WHERE event_id IN (%s)`, placeholders), args...); err != nil {
		return outcome, err
	}

	if err := s.applyQuotaPrunedDispositionsTx(ctx, tx, prunedSeqCandidates); err != nil {
		return outcome, fmt.Errorf("failed to update sequence dispositions on quota prune: %w", err)
	}

	evRefsSat, err := compactEvidenceRefsTx(ctx, tx)
	if err != nil {
		return outcome, fmt.Errorf("failed to bound finding evidence references: %w", err)
	}

	satNow, attrDegNow, devLostNow, err := recordLossGroupsTx(ctx, tx, coalesceLossInputs(lossInputs))
	if err != nil {
		return outcome, fmt.Errorf("failed to record bounded loss ranges: %w", err)
	}

	var colQuery string
	switch sev {
	case "WARNING":
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_warning = dropped_warning + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_warning = dropped_warning + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	case "INFO":
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_info = dropped_info + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_info = dropped_info + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	case "DEBUG":
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_debug = dropped_debug + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_debug = dropped_debug + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	default:
		return outcome, fmt.Errorf("unsupported prunable severity %q", sev)
	}

	var updateErr error
	if evidenceLossDelta > 0 {
		_, updateErr = tx.ExecContext(ctx, colQuery, rows, rows, evidenceLossDelta)
	} else {
		_, updateErr = tx.ExecContext(ctx, colQuery, rows, rows)
	}
	if updateErr != nil {
		return outcome, fmt.Errorf("failed to update quota state: %w", updateErr)
	}

	var evLossTotal int64
	_ = tx.QueryRowContext(ctx, `SELECT evidence_loss_total FROM agent_state WHERE id = 1`).Scan(&evLossTotal)

	if err := tx.Commit(); err != nil {
		return outcome, fmt.Errorf("failed to commit quota pruning tx: %w", err)
	}

	if prefixSig, pErr := s.evaluatePrefixBlockageSignalOn(ctx, runner, "quota_pruning"); pErr == nil && prefixSig != nil {
		if prefixSig.State == health.StorageStatePrefixBlocked || (s.healthTracker != nil && s.healthTracker.isPrefixBlocked()) {
			outcome.prefixBlockSignal = prefixSig
		}
	}

	outcome.rowsPruned = rows
	outcome.evidenceLossDelta = evidenceLossDelta
	outcome.evidenceLossTotal = evLossTotal
	outcome.relatedFindingIDs = affectedFindingIDs
	outcome.ledgerSaturated = satNow
	outcome.attributionDegraded = attrDegNow
	outcome.deviceAttributionLost = devLostNow
	outcome.evidenceRefsSaturated = evRefsSat
	return outcome, nil
}

func (s *SQLiteStorage) setEmergencyStateLocked(ctx context.Context) error {
	return s.setEmergencyStateOn(ctx, s.db)
}

func (s *SQLiteStorage) setEmergencyStateOn(ctx context.Context, q sqlQueryRunner) error {
	if _, err := q.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'EMERGENCY', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`); err != nil {
		return fmt.Errorf("failed to update emergency state: %w", err)
	}
	return nil
}

func (s *SQLiteStorage) enforceQuota(ctx context.Context, incomingSeverity string, estimatedSize int64) error {
	signals, err := s.enforceQuotaLocked(ctx, incomingSeverity, estimatedSize)
	if s.healthTracker != nil && len(signals) > 0 {
		// Called directly only in legacy callers; Store/StoreScanStatus use post-unlock dispatch via defer.
		s.healthTracker.dispatch(signals)
	}
	return err
}

func (s *SQLiteStorage) enforceQuotaLocked(ctx context.Context, incomingSeverity string, estimatedSize int64) ([]health.Signal, error) {
	return s.enforceQuotaOn(ctx, s.db, incomingSeverity, estimatedSize)
}

func (s *SQLiteStorage) enforceQuotaOn(ctx context.Context, runner sqlRunner, incomingSeverity string, estimatedSize int64) ([]health.Signal, error) {
	var signals []health.Signal

	fp, err := s.measureFootprintOn(ctx, runner)
	if err != nil {
		return signals, err
	}

	var prevPressure sql.NullString
	_ = runner.QueryRowContext(ctx, `SELECT storage_pressure_state FROM agent_state WHERE id = 1`).Scan(&prevPressure)
	wasDegraded := (prevPressure.String == "PRUNING" || prevPressure.String == "EMERGENCY")

	targetBytes := int64(float64(s.quotaBytes) * 0.9)

	// Fast path: physical footprint + incoming estimate fits comfortably below quota.
	if fp.physicalTotal+estimatedSize < s.quotaBytes {
		if wasDegraded && fp.physicalTotal+estimatedSize < targetBytes {
			if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
				return signals, fmt.Errorf("failed to update OK state: %w", err)
			}
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage footprint within quota (%d < %d bytes)", fp.physicalTotal, s.quotaBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    s.quotaBytes,
				},
			})
		}
		return signals, nil
	}

	// Reusable internal free-page fast path: if already strictly below physical quota
	// and SQLite freelist holds sufficient free pages beyond page-split overhead,
	// new inserts reuse existing pages inside agent.db without expanding physical DB size.
	walMargin := int64(8) * fp.pageSize
	if fp.physicalTotal+walMargin < s.quotaBytes &&
		fp.logicalUsed+estimatedSize < s.quotaBytes &&
		fp.freelistBytes >= estimatedSize+4*fp.pageSize {
		if wasDegraded && fp.physicalTotal+estimatedSize < targetBytes {
			if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
				return signals, fmt.Errorf("failed to update OK state on freelist fast path: %w", err)
			}
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage recovered via reusable freelist (%d < %d bytes)", fp.physicalTotal, targetBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    s.quotaBytes,
				},
			})
		}
		return signals, nil
	}

	// Phase 1: Non-destructive compaction (incremental vacuum + WAL TRUNCATE) before any deletion.
	fp, ckptBusy, err := s.compactOn(ctx, runner)
	if err != nil {
		return signals, err
	}
	if fp.physicalTotal+estimatedSize < s.quotaBytes {
		if wasDegraded && fp.physicalTotal+estimatedSize < targetBytes {
			if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
				return signals, fmt.Errorf("failed to update OK state: %w", err)
			}
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage recovered via non-destructive compaction (physical=%d, quota=%d)", fp.physicalTotal, s.quotaBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    s.quotaBytes,
				},
			})
		} else if !wasDegraded {
			if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
				return signals, fmt.Errorf("failed to update OK state: %w", err)
			}
		}
		return signals, nil
	}

	if ckptBusy != 0 {
		log.Printf("Storage compaction blocked (busy=%d, physical=%d, wal=%d, quota=%d); preserving buffered events and signaling STORAGE_EMERGENCY",
			ckptBusy, fp.physicalTotal, fp.walBytes, s.quotaBytes)
		if err := s.setEmergencyStateOn(ctx, runner); err != nil {
			return signals, err
		}
		signals = append(signals, health.Signal{
			Type:       health.SignalTypeStorageEmergency,
			State:      health.StorageStateEmergency,
			Message:    fmt.Sprintf("WAL checkpoint blocked by active reader (busy=%d, physical=%d, quota=%d)", ckptBusy, fp.physicalTotal, s.quotaBytes),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"ckpt_busy":      ckptBusy,
				"physical_bytes": fp.physicalTotal,
				"wal_bytes":      fp.walBytes,
				"quota_bytes":    s.quotaBytes,
			},
		})
		if isCriticalSeverity(incomingSeverity) {
			return signals, nil
		}
		return signals, errors.New("STORAGE_EMERGENCY: WAL checkpoint blocked by active reader; unable to reclaim space safely")
	}

	// Phase 2: Bounded priority pruning with explicit physical progress and stall termination.
	const pruneBatchSize = 50
	const maxStalledBatches = 3
	const maxBatchesPerCall = 250

	bestPhysical := fp.physicalTotal
	stalledBatches := 0
	totalBatches := 0
	var totalPruned int64

	prunableSeverities := []string{"DEBUG", "INFO", "WARNING"}
	for _, sev := range prunableSeverities {
		for {
			if totalBatches >= maxBatchesPerCall {
				log.Printf("Disk quota enforcement stopped at max per-call batch bound (%d batches, %d rows pruned; physical=%d, freelist=%d)",
					totalBatches, totalPruned, fp.physicalTotal, fp.freelistCount)
				break
			}

			out, err := s.pruneQuotaBatchDetailedOn(ctx, runner, sev, pruneBatchSize)
			if err != nil {
				return signals, err
			}
			if out.rowsPruned == 0 {
				break
			}
			totalBatches++
			totalPruned += out.rowsPruned
			log.Printf("Disk pressure: pruned %d %s events (physical=%d, target=%d)", out.rowsPruned, sev, fp.physicalTotal, targetBytes)

			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStoragePruning,
				State:      health.StorageStatePruning,
				Message:    fmt.Sprintf("pruned %d %s events under quota pressure (physical=%d, target=%d)", out.rowsPruned, sev, fp.physicalTotal, targetBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"pruned_rows":      out.rowsPruned,
					"severity":         sev,
					"physical_bytes":   fp.physicalTotal,
					"target_bytes":     targetBytes,
					"quota_bytes":      s.quotaBytes,
					"ledger_saturated": out.ledgerSaturated,
				},
			})

			if out.evidenceLossDelta > 0 {
				signals = append(signals, health.Signal{
					Type:       health.SignalTypeStorageEvidenceLoss,
					State:      health.StorageStateEvidenceLoss,
					Message:    fmt.Sprintf("evidence loss detected during quota pruning (delta=%d, total=%d, affected_findings=%d)", out.evidenceLossDelta, out.evidenceLossTotal, len(out.relatedFindingIDs)),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"evidence_loss_delta": out.evidenceLossDelta,
						"evidence_loss_total": out.evidenceLossTotal,
						"affected_findings":   out.relatedFindingIDs,
						"ledger_saturated":    out.ledgerSaturated,
					},
				})
			}
			if out.attributionDegraded {
				signals = append(signals, makeAttributionDegradedSignal("quota_pruning", out.deviceAttributionLost))
			}
			if out.evidenceRefsSaturated {
				signals = append(signals, makeEvidenceRefsSaturatedSignal("quota_pruning"))
			}
			if out.prefixBlockSignal != nil {
				signals = append(signals, *out.prefixBlockSignal)
			}

			fp, ckptBusy, err = s.compactOn(ctx, runner)
			if err != nil {
				return signals, err
			}
			if ckptBusy != 0 {
				log.Printf("Disk pressure pruning halted cleanly: active WAL reader blocked checkpoint truncation after %d pruned rows (physical=%d)", totalPruned, fp.physicalTotal)
				break
			}
			if fp.physicalTotal+estimatedSize < targetBytes {
				if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1`); err != nil {
					return signals, fmt.Errorf("failed to update OK state on recovery: %w", err)
				}
				log.Printf("Disk pressure recovered via bounded pruning and compaction: pruned=%d physical=%d freelist_pages=%d",
					totalPruned, fp.physicalTotal, fp.freelistCount)
				signals = append(signals, health.Signal{
					Type:       health.SignalTypeStorageRecovered,
					State:      health.StorageStateRecovered,
					Message:    fmt.Sprintf("storage pressure recovered after pruning %d events and compacting to %d bytes", totalPruned, fp.physicalTotal),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"pruned_total":   totalPruned,
						"physical_bytes": fp.physicalTotal,
						"quota_bytes":    s.quotaBytes,
					},
				})
				return signals, nil
			}

			if fp.physicalTotal < bestPhysical {
				bestPhysical = fp.physicalTotal
				stalledBatches = 0
			} else {
				stalledBatches++
				if stalledBatches >= maxStalledBatches {
					log.Printf("Disk quota pruning stalled cleanly after %d non-shrinking batches (%d rows pruned; physical=%d freelist=%d pages auto_vacuum=%d)",
						stalledBatches, totalPruned, fp.physicalTotal, fp.freelistCount, fp.autoVacuum)
					break
				}
			}
		}
		if ckptBusy != 0 || stalledBatches >= maxStalledBatches || totalBatches >= maxBatchesPerCall {
			break
		}
	}

	fp, err = s.measureFootprintOn(ctx, runner)
	if err != nil {
		return signals, err
	}
	if fp.physicalTotal+estimatedSize >= s.quotaBytes {
		if err := s.setEmergencyStateOn(ctx, runner); err != nil {
			return signals, err
		}
		var criticalBypassTotal int64
		if isCriticalSeverity(incomingSeverity) {
			if _, bErr := runner.ExecContext(ctx, `UPDATE agent_state SET critical_emergency_writes_total = critical_emergency_writes_total + 1 WHERE id = 1`); bErr == nil {
				_ = runner.QueryRowContext(ctx, `SELECT critical_emergency_writes_total FROM agent_state WHERE id = 1`).Scan(&criticalBypassTotal)
			}
		}
		signals = append(signals, health.Signal{
			Type:       health.SignalTypeStorageEmergency,
			State:      health.StorageStateEmergency,
			Message:    fmt.Sprintf("unable to reclaim space below quota %d (physical=%d, ckpt_busy=%d, pruned=%d)", s.quotaBytes, fp.physicalTotal, ckptBusy, totalPruned),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"physical_bytes":                fp.physicalTotal,
				"logical_used":                  fp.logicalUsed,
				"freelist_bytes":                fp.freelistBytes,
				"auto_vacuum":                   fp.autoVacuum,
				"ckpt_busy":                     ckptBusy,
				"pruned_total":                  totalPruned,
				"quota_bytes":                   s.quotaBytes,
				"critical_bypass":               isCriticalSeverity(incomingSeverity),
				"emergency_bypass_writes_total": criticalBypassTotal,
			},
		})
		if isCriticalSeverity(incomingSeverity) {
			return signals, nil
		}
		return signals, fmt.Errorf("STORAGE_EMERGENCY: unable to reclaim space below quota %d (physical=%d, logical_used=%d, freelist_bytes=%d, auto_vacuum=%d, ckpt_busy=%d, pruned=%d)",
			s.quotaBytes, fp.physicalTotal, fp.logicalUsed, fp.freelistBytes, fp.autoVacuum, ckptBusy, totalPruned)
	}

	if totalPruned == 0 {
		if _, err := runner.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
			return signals, fmt.Errorf("failed to update OK state: %w", err)
		}
	}
	return signals, nil
}

func (s *SQLiteStorage) statSQLiteSizes() (total, dbSz, walSz, shmSz int64, err error) {
	paths := []*struct {
		suffix string
		dest   *int64
	}{
		{"", &dbSz},
		{"-wal", &walSz},
		{"-shm", &shmSz},
	}
	for _, p := range paths {
		stat, statErr := os.Stat(s.dbPath + p.suffix)
		if statErr == nil {
			*p.dest = stat.Size()
			total += stat.Size()
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return 0, 0, 0, 0, statErr
		}
	}
	return total, dbSz, walSz, shmSz, nil
}

func (s *SQLiteStorage) getTotalSize() (int64, error) {
	total, _, _, _, err := s.statSQLiteSizes()
	return total, err
}

// InspectSQLiteTableFootprint performs a read-only dbstat query breaking down page and byte usage
// per table and index without modifying storage state or checkpointing the WAL.
func (s *SQLiteStorage) InspectSQLiteTableFootprint(ctx context.Context) ([]TableFootprint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT name, COUNT(*), SUM(pgsize) FROM dbstat GROUP BY name ORDER BY SUM(pgsize) DESC, name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TableFootprint
	for rows.Next() {
		var tf TableFootprint
		if sErr := rows.Scan(&tf.Name, &tf.Pages, &tf.Bytes); sErr != nil {
			return nil, sErr
		}
		out = append(out, tf)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *SQLiteStorage) maintenanceTask(ctx context.Context) {
	defer s.maintenanceWg.Done()
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if w := s.activeWriter(); w != nil {
				_ = w.maintenanceCheckpoint(ctx)
				continue
			}
			s.mu.Lock()
			if s.db != nil {
				s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(PASSIVE);")
			}
			s.mu.Unlock()
		}
	}
}

// FlushGroupWriter waits until all currently queued operations in SQLiteGroupWriter
// have committed or failed, returning immediately when the group writer is inactive.
func (s *SQLiteStorage) FlushGroupWriter(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	w := s.activeWriter()
	if w == nil {
		return nil
	}
	return w.flush(ctx)
}

// PreStorageCloseFlush flushes any active group writer before closing and flushing the
// external loss sidecar bridge, then drains the group writer once more so sidecar receipts
// are durable before retention-readiness inspection or Close().
func (s *SQLiteStorage) PreStorageCloseFlush(ctx context.Context, bridge *ExternalLossBridge) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if w := s.activeWriter(); w != nil {
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	var bridgeErr error
	if bridge != nil {
		bridgeErr = bridge.CloseAndFlush(ctx)
	}
	if w := s.activeWriter(); w != nil {
		flushErr := w.flush(ctx)
		if bridgeErr == nil && flushErr != nil {
			return flushErr
		}
	}
	return bridgeErr
}

func (s *SQLiteStorage) Close() error {
	return s.CloseWithContext(context.Background())
}

// CloseWithContext implements Decision H's bounded shutdown drain contract:
// stops accepting new work on deadline expiry, records incomplete shutdown status,
// waits unconditionally for writer exit, and only then invokes s.db.Close().
func (s *SQLiteStorage) CloseWithContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.maintenanceCancel != nil {
		s.maintenanceCancel()
		s.maintenanceWg.Wait()
	}

	var drainErr error
	s.writerSwitchMu.Lock()
	s.writerMu.RLock()
	w := s.writer
	s.writerMu.RUnlock()
	if w != nil {
		drainCtx := ctx
		var cancel context.CancelFunc
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			drainTimeout := w.cfg.ShutdownDrainTimeout
			if drainTimeout <= 0 {
				drainTimeout = DefaultGroupWriterShutdownDrainTimeout
			}
			drainCtx, cancel = context.WithTimeout(ctx, drainTimeout)
		}
		drainErr = w.close(drainCtx)
		if cancel != nil {
			cancel()
		}
		diag := w.diagnostics()
		s.writerMu.Lock()
		s.writer = nil
		s.lastWriterDiag = &diag
		s.writerMu.Unlock()
	}
	s.writerSwitchMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	var closeErr error
	if s.db != nil {
		closeErr = s.db.Close()
		s.db = nil
	}
	if drainErr != nil && closeErr != nil {
		return fmt.Errorf("%w (db close: %v)", drainErr, closeErr)
	}
	if drainErr != nil {
		return drainErr
	}
	return closeErr
}

func (s *SQLiteStorage) GetDeviceID() string {
	return s.deviceID
}

// GetStreamGenerationID returns the durable stream generation UUID for this storage instance.
func (s *SQLiteStorage) GetStreamGenerationID() string {
	return s.currentStreamGenerationID()
}

// ResetStreamGeneration explicitly rotates stream_generation_id to a fresh CSPRNG UUIDv4
// and resets next_seq_no to 1 inside one serializable transaction while preserving existing
// queued events and DLQ entries with their prior stream_generation_id.
func (s *SQLiteStorage) ResetStreamGeneration(ctx context.Context, reason string) (string, string, error) {
	if w := s.activeWriter(); w != nil {
		return w.resetStreamGeneration(ctx, reason)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return "", "", errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback()

	oldGenID, newGenID, err := s.resetStreamGenerationInTx(ctx, tx)
	if err != nil {
		return "", "", err
	}

	if err := tx.Commit(); err != nil {
		return "", "", fmt.Errorf("failed to commit stream generation reset: %w", err)
	}

	s.setStreamGenerationID(newGenID)
	log.Printf("Stream generation rotated explicitly (device_id=%s old_generation=%s new_generation=%s reason=%q)",
		s.deviceID, oldGenID, newGenID, reason)
	return oldGenID, newGenID, nil
}

func (s *SQLiteStorage) resetStreamGenerationInTx(ctx context.Context, tx *sql.Tx) (string, string, error) {
	var oldGenID string
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(stream_generation_id, '') FROM agent_state WHERE id = 1").Scan(&oldGenID); err != nil {
		return "", "", fmt.Errorf("failed to read active stream generation: %w", err)
	}

	newGenID := uuid.New().String()
	for newGenID == oldGenID {
		newGenID = uuid.New().String()
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE agent_state
		SET stream_generation_id = ?,
		    next_seq_no = 1,
		    stream_generation_reset_count = stream_generation_reset_count + 1,
		    stream_generation_updated_at = CURRENT_TIMESTAMP
		WHERE id = 1
	`, newGenID); err != nil {
		return "", "", fmt.Errorf("failed to update stream generation on reset: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
		VALUES (?, ?)
	`, s.deviceID, newGenID); err != nil {
		return "", "", fmt.Errorf("failed to initialize watermark row on reset: %w", err)
	}

	if s.testFaultInjectResetCommit != nil {
		if err := s.testFaultInjectResetCommit(); err != nil {
			return "", "", fmt.Errorf("injected reset commit fault: %w", err)
		}
	}

	return oldGenID, newGenID, nil
}

func (s *SQLiteStorage) getClock() time.Time {
	s.clockMu.Lock()
	clk := s.clock
	s.clockMu.Unlock()
	if clk != nil {
		return clk()
	}
	return time.Now()
}

// SetClock configures a deterministic clock seam for retry and scheduling tests.
func (s *SQLiteStorage) SetClock(clock func() time.Time) {
	s.clockMu.Lock()
	defer s.clockMu.Unlock()
	s.clock = clock
}

func (s *SQLiteStorage) GetDB() *sql.DB {
	return s.db
}

// GetPendingEvents retrieves a batch of pending events for forwarding.
// It uses a deliberately bounded batch (limit) and holds serialized storage access (s.mu)
// while decoding the bounded batch, ensuring that the storage blocking scope remains bounded.
func (s *SQLiteStorage) GetPendingEvents(ctx context.Context, limit int) ([]*events.CanonicalEvent, error) {
	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	muLocked := true
	s.mu.Lock()
	defer func() {
		if muLocked {
			s.mu.Unlock()
		}
	}()

	if s.db == nil {
		return nil, errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	nowStr := s.getClock().UTC().Format("2006-01-02 15:04:05")

	rows, err := s.db.QueryContext(ctx, `
		SELECT event_id, device_id, COALESCE(stream_generation_id, ''), seq_no, payload FROM events
		WHERE state = 'PENDING' AND (next_attempt_at IS NULL OR datetime(next_attempt_at) <= datetime(?))
		ORDER BY created_at ASC, rowid ASC
		LIMIT ?
	`, nowStr, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []*events.CanonicalEvent
	type rawEv struct {
		EventID            string
		DeviceID           string
		StreamGenerationID string
		SeqNo              int64
		Payload            string
	}
	var corrupt []rawEv

	for rows.Next() {
		var r rawEv
		if err := rows.Scan(&r.EventID, &r.DeviceID, &r.StreamGenerationID, &r.SeqNo, &r.Payload); err != nil {
			return nil, err
		}
		event, err := events.Deserialize([]byte(r.Payload))
		if err != nil {
			log.Printf("Warning: failed to deserialize event %s from DB: %v. Moving to DLQ.", r.EventID, err)
			corrupt = append(corrupt, r)
			continue
		}
		// Preserve persisted stream identity from SQLite columns without overwriting an already-persisted event's identity.
		if event.DeviceID == "" {
			event.DeviceID = r.DeviceID
		}
		if event.StreamGenerationID == "" {
			event.StreamGenerationID = r.StreamGenerationID
		}
		if event.SeqNo == 0 && r.SeqNo > 0 {
			event.SeqNo = r.SeqNo
		}
		results = append(results, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()

	if len(corrupt) > 0 {
		if w := s.activeWriter(); w != nil {
			s.mu.Unlock()
			muLocked = false
			for _, c := range corrupt {
				if err := w.moveRawToDLQ(ctx, c.EventID, c.DeviceID, c.StreamGenerationID, c.SeqNo, c.Payload, "local_deserialization_error", "Failed to deserialize JSON", "corrupt_dlq"); err != nil {
					return nil, fmt.Errorf("failed to move corrupt event %s to DLQ: %w", c.EventID, err)
				}
			}
			return results, nil
		}
		for _, c := range corrupt {
			evRefsSat, err := s.moveRawToDLQLocked(ctx, c.EventID, c.DeviceID, c.StreamGenerationID, c.SeqNo, c.Payload, "local_deserialization_error", "Failed to deserialize JSON")
			if err != nil {
				return nil, fmt.Errorf("failed to move corrupt event %s to DLQ: %w", c.EventID, err)
			}
			if evRefsSat {
				pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("corrupt_dlq"))
			}
		}
	}

	return results, err
}

func (s *SQLiteStorage) moveRawToDLQLocked(ctx context.Context, eventID, deviceID, streamGenID string, seqNo int64, payload, failureType, failureReason string) (bool, error) {
	// s.mu MUST already be held by caller
	if s.db == nil {
		return false, errors.New("DEGRADED_STORAGE: DB not initialized")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	evRefsSat, err := s.moveRawToDLQInTx(ctx, tx, eventID, deviceID, streamGenID, seqNo, payload, failureType, failureReason)
	if err != nil {
		return false, err
	}
	return evRefsSat, tx.Commit()
}

func (s *SQLiteStorage) moveRawToDLQInTx(ctx context.Context, tx sqlQueryRunner, eventID, deviceID, streamGenID string, seqNo int64, payload, failureType, failureReason string) (bool, error) {
	var existingPayload string
	err := tx.QueryRowContext(ctx, "SELECT payload FROM dead_letter_queue WHERE event_id = ?", eventID).Scan(&existingPayload)
	if err == nil {
		if existingPayload != payload {
			return false, fmt.Errorf("integrity error: event_id %s already in DLQ with different payload", eventID)
		}
		// Already in DLQ, idempotent
	} else if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO dead_letter_queue (event_id, device_id, stream_generation_id, seq_no, payload, failure_type, failure_reason, first_seen)
			VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, eventID, deviceID, streamGenID, seqNo, payload, failureType, failureReason)
		if err != nil {
			return false, err
		}
	} else {
		return false, err
	}

	if err := s.preserveCompactSequenceIdentitiesTx(ctx, tx, []string{eventID}); err != nil {
		return false, err
	}

	_, err = tx.ExecContext(ctx, "DELETE FROM events WHERE event_id = ?", eventID)
	if err != nil {
		return false, err
	}

	parsed := parsePayloadForLoss(payload)
	if _, err := tx.ExecContext(ctx, `
		UPDATE finding_evidence_refs
		SET evidence_state = 'SOURCE_IN_DLQ',
		    loss_reason = 'source_in_dlq',
		    updated_at = CURRENT_TIMESTAMP
		WHERE source_event_id = ? AND evidence_state = 'ACTIVE' AND (tenant_id = ? OR ? = '')
	`, eventID, parsed.TenantID, parsed.TenantID); err != nil {
		return false, err
	}
	if parsed.Category == "detection/finding" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE finding_evidence_refs
			SET evidence_state = 'FINDING_IN_DLQ',
			    loss_reason = 'finding_in_dlq',
			    updated_at = CURRENT_TIMESTAMP
			WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
			  AND evidence_state IN ('ACTIVE', 'FORWARDED_ACKED', 'SOURCE_NOT_IN_EVENTS', 'SOURCE_IN_DLQ')
		`, eventID, parsed.TenantID, parsed.TenantID); err != nil {
			return false, err
		}
	}
	evRefsSat, err := compactEvidenceRefsTx(ctx, tx)
	if err != nil {
		return false, fmt.Errorf("failed to bound finding evidence references on DLQ: %w", err)
	}
	return evRefsSat, nil
}

func (s *SQLiteStorage) RemoveEvent(ctx context.Context, eventID string) error {
	if eventID == "" {
		return nil
	}
	if w := s.activeWriter(); w != nil {
		err := w.removeEvents(ctx, []string{eventID})
		if !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RemoveEvent(ctx, eventID)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	evRefsSat, err := s.removeEventInTx(ctx, tx, eventID)
	if err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	if evRefsSat {
		pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("remove_event"))
	}

	// Note: RemoveEvent represents HTTP 202 server acknowledgement and MUST NEVER increment
	// dropped_* counters or record telemetry_loss_ranges entries.
	return nil
}

// RemoveEventsBatch removes a slice of HTTP-202-acknowledged events cleanly via SQLiteGroupWriter
// when enabled (or a single serializable transaction when disabled).
func (s *SQLiteStorage) RemoveEventsBatch(ctx context.Context, eventIDs []string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	if w := s.activeWriter(); w != nil {
		err := w.removeEvents(ctx, eventIDs)
		if !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.RemoveEventsBatch(ctx, eventIDs)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	evRefsSatAny, err := s.removeEventsFastInTx(ctx, tx, eventIDs)
	if err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	if evRefsSatAny {
		pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("remove_event"))
	}
	return nil
}

func (s *SQLiteStorage) preserveCompactSequenceIdentitiesTx(ctx context.Context, tx sqlQueryRunner, ids []string) error {
	w := s.activeWriter()
	if w == nil || !w.experimentalCompactSeqRanges.Load() || len(ids) == 0 {
		return nil
	}
	const chunkSize = 64
	for start := 0; start < len(ids); start += chunkSize {
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[start:end]
		placeholders := strings.Repeat("?,", len(chunk)-1) + "?"
		args := make([]interface{}, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		// Verify any non-PENDING_SCAN event in detection_sequence_states has matching tenant_id and source_event_id.
		var stateMismatchCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM events e
			JOIN detection_sequence_states s
			  ON s.device_id = e.device_id
			 AND s.stream_generation_id = e.stream_generation_id
			 AND s.seq_no = e.seq_no
			WHERE e.event_id IN (`+placeholders+`)
			  AND e.seq_no >= 1
			  AND s.disposition != ?
			  AND (s.tenant_id != COALESCE(json_extract(e.payload, '$.tenant_id'), '') OR s.source_event_id != e.event_id)
		`, append(args, SequenceDispositionPendingScan)...).Scan(&stateMismatchCount); err != nil {
			return fmt.Errorf("check non-pending sequence state match: %w", err)
		}
		if stateMismatchCount > 0 {
			return fmt.Errorf("%w: non-pending sequence state identity/tenant mismatch (%d rows)", ErrStoreFailedBeforeCommit, stateMismatchCount)
		}

		// For PENDING_SCAN events (not in detection_sequence_states with a non-PENDING_SCAN disposition),
		// require exactly one matching PENDING_SCAN range and preserve exact SourceEventID.
		var rangeMismatchCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM events e
			WHERE e.event_id IN (`+placeholders+`)
			  AND e.seq_no >= 1
			  AND NOT EXISTS (
				SELECT 1 FROM detection_sequence_states s
				WHERE s.device_id = e.device_id
				  AND s.stream_generation_id = e.stream_generation_id
				  AND s.seq_no = e.seq_no
				  AND s.disposition != ?
			  )
			  AND (
				SELECT COUNT(*)
				FROM detection_sequence_ranges r
				WHERE r.device_id = e.device_id
				  AND r.stream_generation_id = e.stream_generation_id
				  AND r.start_seq <= e.seq_no
				  AND r.end_seq >= e.seq_no
				  AND r.tenant_id = COALESCE(json_extract(e.payload, '$.tenant_id'), '')
				  AND r.disposition = ?
			  ) != 1
		`, append(append(args, SequenceDispositionPendingScan), SequenceDispositionPendingScan)...).Scan(&rangeMismatchCount); err != nil {
			return fmt.Errorf("check compact sequence range match: %w", err)
		}
		if rangeMismatchCount > 0 {
			return fmt.Errorf("%w: compact sequence range missing, overlapping, or tenant-mismatched (%d rows)", ErrStoreFailedBeforeCommit, rangeMismatchCount)
		}
		var hasScanRanges int
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='detection_scan_ranges')`).Scan(&hasScanRanges); err != nil {
			return fmt.Errorf("check detection_scan_ranges existence: %w", err)
		}
		scanRangeExclude := ""
		if hasScanRanges == 1 {
			scanRangeExclude = `
			  AND NOT EXISTS (
				SELECT 1 FROM detection_scan_ranges sr
				WHERE sr.tenant_id = COALESCE(json_extract(e.payload, '$.tenant_id'), '')
				  AND sr.device_id = e.device_id
				  AND sr.stream_generation_id = e.stream_generation_id
				  AND sr.start_seq <= e.seq_no
				  AND sr.end_seq >= e.seq_no
			  )`
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO detection_sequence_identities (
				device_id, stream_generation_id, seq_no, source_event_id
			)
			SELECT e.device_id, e.stream_generation_id, e.seq_no, e.event_id
			FROM events e
			WHERE e.event_id IN (`+placeholders+`)
			  AND e.seq_no >= 1
			  AND e.device_id != ''
			  AND e.stream_generation_id != ''
			  AND COALESCE(json_extract(e.payload, '$.tenant_id'), '') != ''
			  AND NOT EXISTS (
				SELECT 1 FROM detection_sequence_states s
				WHERE s.device_id = e.device_id
				  AND s.stream_generation_id = e.stream_generation_id
				  AND s.seq_no = e.seq_no
				  AND s.disposition != ?
			  )`+scanRangeExclude+`
		`, append(args, SequenceDispositionPendingScan)...); err != nil {
			return fmt.Errorf("preserve compact sequence identities: %w", err)
		}
		var conflictCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM detection_sequence_identities d
			JOIN events e
			  ON d.device_id = e.device_id
			 AND d.stream_generation_id = e.stream_generation_id
			 AND d.seq_no = e.seq_no
			WHERE e.event_id IN (`+placeholders+`)
			  AND NOT EXISTS (
				SELECT 1 FROM detection_sequence_states s
				WHERE s.device_id = e.device_id
				  AND s.stream_generation_id = e.stream_generation_id
				  AND s.seq_no = e.seq_no
				  AND s.disposition != ?
			  )`+scanRangeExclude+`
			  AND d.source_event_id != e.event_id
		`, append(args, SequenceDispositionPendingScan)...).Scan(&conflictCount); err != nil {
			return fmt.Errorf("verify compact sequence identity match: %w", err)
		}
		if conflictCount > 0 {
			return fmt.Errorf("%w: contradictory detection_sequence_identities conflict (%d rows)", ErrStoreFailedBeforeCommit, conflictCount)
		}
	}
	return nil
}

func (s *SQLiteStorage) removeEventsFastInTx(ctx context.Context, tx sqlQueryRunner, eventIDs []string) (bool, error) {
	ids := make([]string, 0, len(eventIDs))
	for _, eid := range eventIDs {
		if eid != "" {
			ids = append(ids, eid)
		}
	}
	if len(ids) == 0 {
		return false, nil
	}

	var hasRefs int
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM finding_evidence_refs LIMIT 1)").Scan(&hasRefs); err != nil {
		return false, err
	}
	if hasRefs == 0 {
		if err := s.preserveCompactSequenceIdentitiesTx(ctx, tx, ids); err != nil {
			return false, err
		}
		const chunkSize = 64
		for start := 0; start < len(ids); start += chunkSize {
			end := start + chunkSize
			if end > len(ids) {
				end = len(ids)
			}
			chunk := ids[start:end]
			placeholders := strings.Repeat("?,", len(chunk)-1) + "?"
			args := make([]interface{}, len(chunk))
			for i, id := range chunk {
				args[i] = id
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM events WHERE event_id IN ("+placeholders+")", args...); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	for _, eid := range ids {
		if _, err := s.removeEventCoreInTx(ctx, tx, eid, true); err != nil {
			return false, err
		}
	}
	evRefsSat, err := compactEvidenceRefsTx(ctx, tx)
	if err != nil {
		return false, fmt.Errorf("failed to bound finding evidence references on RemoveEvent: %w", err)
	}
	return evRefsSat, nil
}

func (s *SQLiteStorage) removeEventInTx(ctx context.Context, tx *sql.Tx, eventID string) (bool, error) {
	return s.removeEventCoreInTx(ctx, tx, eventID, false)
}

func (s *SQLiteStorage) removeEventCoreInTx(ctx context.Context, tx sqlQueryRunner, eventID string, skipCompact bool) (bool, error) {
	var deletedPayload string
	var tenantID string
	if scanErr := tx.QueryRowContext(ctx, "SELECT payload FROM events WHERE event_id = ?", eventID).Scan(&deletedPayload); scanErr == nil {
		tenantID = parsePayloadForLoss(deletedPayload).TenantID
	} else if !errors.Is(scanErr, sql.ErrNoRows) {
		return false, scanErr
	}

	if err := s.preserveCompactSequenceIdentitiesTx(ctx, tx, []string{eventID}); err != nil {
		return false, err
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM events WHERE event_id = ?", eventID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE finding_evidence_refs
		SET evidence_state = 'FORWARDED_ACKED', loss_reason = '', updated_at = CURRENT_TIMESTAMP
		WHERE source_event_id = ? AND evidence_state = 'ACTIVE' AND (tenant_id = ? OR ? = '')
	`, eventID, tenantID, tenantID); err != nil {
		return false, err
	}
	// Clean up non-loss resolved references once the associated finding itself is confirmed ACKed.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM finding_evidence_refs
		WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
		  AND evidence_state IN ('ACTIVE', 'FORWARDED_ACKED', 'SOURCE_NOT_IN_EVENTS', 'SOURCE_TENANT_MISMATCH')
	`, eventID, tenantID, tenantID); err != nil {
		return false, err
	}
	// When a finding is confirmed ACKed after source pruning/DLQ loss, transition explicitly to
	// ACKED_AFTER_EVIDENCE_LOSS (never silently erasing evidence-loss history) and keep terminal refs bounded.
	if _, err := tx.ExecContext(ctx, `
		UPDATE finding_evidence_refs
		SET evidence_state = 'ACKED_AFTER_EVIDENCE_LOSS',
		    updated_at = CURRENT_TIMESTAMP
		WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
		  AND evidence_state IN ('PRUNED_UNEXPORTED', 'SOURCE_IN_DLQ')
	`, eventID, tenantID, tenantID); err != nil {
		return false, err
	}
	if skipCompact {
		return false, nil
	}
	evRefsSat, err := compactEvidenceRefsTx(ctx, tx)
	if err != nil {
		return false, fmt.Errorf("failed to bound finding evidence references on RemoveEvent: %w", err)
	}
	return evRefsSat, nil
}

const (
	maxBackoffSeconds    = 3600  // 1 hour cap
	maxRetryAfterSeconds = 86400 // 24 hours max server-specified retry-after
)

func (s *SQLiteStorage) MarkFailed(ctx context.Context, eventID string, retryAfter int, err error) error {
	if w := s.activeWriter(); w != nil {
		err := w.markEventFailed(ctx, eventID, retryAfter)
		if !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.MarkFailed(ctx, eventID, retryAfter, err)
	}
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("DEGRADED_STORAGE: DB not initialized")
	}

	return s.markEventFailedInTx(ctx, s.db, s.getClock().UTC(), eventID, retryAfter)
}

func (s *SQLiteStorage) markEventFailedInTx(ctx context.Context, runner sqlQueryRunner, now time.Time, eventID string, retryAfter int) error {
	var attemptCount int
	if err := runner.QueryRowContext(ctx, "SELECT attempt_count FROM events WHERE event_id = ?", eventID).Scan(&attemptCount); err != nil {
		return err
	}

	attemptCount++
	if attemptCount < 0 {
		attemptCount = 1
	}

	now = now.UTC()
	var nextAttemptAt time.Time
	if retryAfter > 0 {
		// F13: Bounded retry-after against integer/duration overflow
		if retryAfter > maxRetryAfterSeconds {
			retryAfter = maxRetryAfterSeconds
		}
		nextAttemptAt = now.Add(time.Duration(retryAfter) * time.Second)
	} else {
		// F13: Saturate exponential backoff arithmetic before shifting
		// Formula: next_attempt_at = now + min(MaxBackoff, InitialBackoff * 2^attempt_count) + Jitter
		// For attemptCount >= 10, 5 * (1 << 10) = 5120 > 3600 (maxBackoffSeconds)
		var backoff int64
		if attemptCount >= 10 {
			backoff = maxBackoffSeconds
		} else {
			backoff = int64(5 * (1 << attemptCount))
			if backoff > maxBackoffSeconds {
				backoff = maxBackoffSeconds
			}
		}
		jitter := time.Duration(now.UnixNano()%10) * time.Second // Bounded jitter up to 10s
		nextAttemptAt = now.Add(time.Duration(backoff)*time.Second + jitter)
	}

	// F01: Format as canonical UTC text matching SQLite CURRENT_TIMESTAMP format ("YYYY-MM-DD HH:MM:SS")
	formattedTS := nextAttemptAt.UTC().Format("2006-01-02 15:04:05")

	_, updateErr := runner.ExecContext(ctx, `
		UPDATE events SET attempt_count = ?, next_attempt_at = ? WHERE event_id = ?
	`, attemptCount, formattedTS, eventID)
	return updateErr
}

// migrateRetryTimestamps normalizes legacy or local-offset retry timestamps in existing rows to UTC.
// It uses a bounded batch and filters only non-canonical rows, ensuring bounded startup work.
func (s *SQLiteStorage) migrateRetryTimestamps(ctx context.Context) error {
	// Query only rows that do not match canonical 19-char format ("YYYY-MM-DD HH:MM:SS"), bounded by limit.
	rows, err := s.db.QueryContext(ctx, "SELECT event_id, next_attempt_at FROM events WHERE next_attempt_at IS NOT NULL AND length(next_attempt_at) != 19 LIMIT 1000")
	if err != nil {
		return fmt.Errorf("failed to query retry timestamps: %w", err)
	}
	defer rows.Close()

	type toUpdate struct {
		eventID   string
		formatted string
	}
	var updates []toUpdate

	for rows.Next() {
		var eventID string
		var rawTS string
		if err := rows.Scan(&eventID, &rawTS); err != nil {
			return err
		}
		parsed, ok := parseRetryTimestamp(rawTS)
		var newTS string
		if ok {
			newTS = parsed.UTC().Format("2006-01-02 15:04:05")
		} else {
			// Unparseable legacy string: log warning for observability and set to past UTC for immediate eligibility
			log.Printf("Warning: unparseable legacy retry timestamp for event %s ('%s'); migrating to immediate eligibility", eventID, rawTS)
			newTS = time.Now().UTC().Add(-1 * time.Hour).Format("2006-01-02 15:04:05")
		}
		updates = append(updates, toUpdate{eventID: eventID, formatted: newTS})
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if len(updates) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin migration tx: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, "UPDATE events SET next_attempt_at = ? WHERE event_id = ?")
	if err != nil {
		return fmt.Errorf("failed to prepare migration update stmt: %w", err)
	}
	defer stmt.Close()

	for _, u := range updates {
		if _, err := stmt.ExecContext(ctx, u.formatted, u.eventID); err != nil {
			return fmt.Errorf("failed to migrate retry timestamp for event %s: %w", u.eventID, err)
		}
	}

	return tx.Commit()
}

// parseRetryTimestamp parses legacy and variant timestamp strings into UTC time.
func parseRetryTimestamp(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	// Strip Go monotonic suffix " m=+..." if present
	if idx := strings.Index(raw, " m="); idx != -1 {
		raw = strings.TrimSpace(raw[:idx])
	}

	// 1. Standard SQLite UTC format
	if t, err := time.ParseInLocation("2006-01-02 15:04:05", raw, time.UTC); err == nil {
		return t.UTC(), true
	}
	// 2. RFC3339 formats
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), true
	}
	// 3. Go String() formats (with timezone name/offset)
	layouts := []string{
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999 -0700",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05 -0700 MST",
		"2006-01-02 15:04:05 -0700",
		"2006-01-02 15:04:05.999999999 +0700 MST",
		"2006-01-02 15:04:05.999999999 +0700",
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, raw); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func (s *SQLiteStorage) MoveToDLQ(ctx context.Context, event *events.CanonicalEvent, failureType, failureReason string) error {
	if event == nil {
		return fmt.Errorf("%w: nil canonical event", ErrStoreFailedBeforeCommit)
	}
	if w := s.activeWriter(); w != nil {
		payload, err := event.Serialize()
		if err != nil {
			return err
		}
		err = w.moveEventToDLQ(ctx, event.EventID, event.DeviceID, event.StreamGenerationID, event.SeqNo, string(payload), failureType, failureReason, "move_to_dlq")
		if !w.shouldFallbackOnRollback(err) {
			return err
		}
	}

	var pendingSignals []health.Signal
	defer func() {
		if s.healthTracker != nil && len(pendingSignals) > 0 {
			s.healthTracker.dispatch(pendingSignals)
		}
	}()

	s.mu.Lock()
	if s.activeWriter() != nil {
		s.mu.Unlock()
		return s.MoveToDLQ(ctx, event, failureType, failureReason)
	}
	defer s.mu.Unlock()

	payload, err := event.Serialize()
	if err != nil {
		return err
	}
	devID := event.DeviceID
	genID := event.StreamGenerationID
	if (devID == "" || genID == "") && s.db != nil {
		var colDev, colGen string
		if qErr := s.db.QueryRowContext(ctx, "SELECT device_id, COALESCE(stream_generation_id, '') FROM events WHERE event_id = ?", event.EventID).Scan(&colDev, &colGen); qErr == nil {
			if devID == "" {
				devID = colDev
			}
			if genID == "" {
				genID = colGen
			}
		}
	}
	if devID == "" {
		devID = s.deviceID
	}
	if genID == "" {
		genID = s.currentStreamGenerationID()
	}
	evRefsSat, err := s.moveRawToDLQLocked(ctx, event.EventID, devID, genID, event.SeqNo, string(payload), failureType, failureReason)
	if err == nil && evRefsSat {
		pendingSignals = append(pendingSignals, makeEvidenceRefsSaturatedSignal("move_to_dlq"))
	}
	return err
}

func (s *SQLiteStorage) degradeStorage(err error) error {
	corruptPath := fmt.Sprintf("%s.corrupt.%d", s.dbPath, time.Now().Unix())
	if rErr := os.Rename(s.dbPath, corruptPath); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
		return fmt.Errorf("DEGRADED_STORAGE: %w (additionally failed to move DB: %v)", err, rErr)
	}
	if rErr := os.Rename(s.dbPath+"-wal", corruptPath+"-wal"); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
		return fmt.Errorf("DEGRADED_STORAGE: %w (additionally failed to move WAL: %v)", err, rErr)
	}
	if rErr := os.Rename(s.dbPath+"-shm", corruptPath+"-shm"); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
		return fmt.Errorf("DEGRADED_STORAGE: %w (additionally failed to move SHM: %v)", err, rErr)
	}
	return fmt.Errorf("DEGRADED_STORAGE: %w (moved to %s)", err, corruptPath)
}
