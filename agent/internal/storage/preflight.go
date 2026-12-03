package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const migrationPreflightSafetyBytes uint64 = 1 * 1024 * 1024 // 1 MiB headroom above 2x DB size for VACUUM + journal

var (
	// ErrMigrationInsufficientSpace indicates preflight detected too little free space for a safe VACUUM rebuild.
	ErrMigrationInsufficientSpace = errors.New("legacy auto_vacuum migration blocked: insufficient free disk space")
	// ErrMigrationBusyWAL indicates an active external WAL reader prevented wal_checkpoint(TRUNCATE) before migration.
	ErrMigrationBusyWAL = errors.New("legacy auto_vacuum migration blocked: active WAL reader")
)

// MigrationStatus records legacy database auto_vacuum migration state and preflight diagnostics.
type MigrationStatus struct {
	SourceAutoVacuum   int64     `json:"source_auto_vacuum"`
	TargetAutoVacuum   int64     `json:"target_auto_vacuum"`
	Status             string    `json:"status"`
	DBPath             string    `json:"db_path"`
	TempDir            string    `json:"temp_dir"`
	TempStoreMode      string    `json:"temp_store_mode,omitempty"`
	DBBytes            int64     `json:"db_bytes"`
	RequiredDBBytes    uint64    `json:"required_db_bytes"`
	RequiredTempBytes  uint64    `json:"required_temp_bytes"`
	AvailableDBBytes   uint64    `json:"available_db_bytes"`
	AvailableTempBytes uint64    `json:"available_temp_bytes"`
	AttemptedAt        time.Time `json:"attempted_at"`
	RecoveryHint       string    `json:"recovery_hint,omitempty"`
	Error              string    `json:"error,omitempty"`
}

func resolveVacuumTempDirWithOverride(pragmaTempDir, fallbackDir string) string {
	return resolvePlatformVacuumTempDir(pragmaTempDir, fallbackDir)
}

func resolveVacuumTempDir(fallbackDir string) string {
	return resolvePlatformVacuumTempDir("", fallbackDir)
}

func resolveWindowsTempDirWith(pragmaTempDir string, getTempPathFn func() (string, error), fallbackDir string) string {
	if clean := strings.TrimSpace(pragmaTempDir); clean != "" {
		return filepath.Clean(clean)
	}
	if getTempPathFn != nil {
		if p, err := getTempPathFn(); err == nil && strings.TrimSpace(p) != "" {
			return filepath.Clean(p)
		}
	}
	return fallbackDir
}

func resolveUnixTempDirWith(pragmaTempDir, sqliteTmpdir, tmpdir, wd string, isWritableDir func(string) bool, fallbackDir string) string {
	if isWritableDir == nil {
		isWritableDir = isWritableDirectory
	}
	if clean := strings.TrimSpace(pragmaTempDir); clean != "" && isWritableDir(clean) {
		return filepath.Clean(clean)
	}
	// Matches SQLite os_unix.c unixTempFileDir() / azTempDirs[] precedence strictly.
	candidates := []string{
		sqliteTmpdir,
		tmpdir,
		"/var/tmp",
		"/usr/tmp",
		"/tmp",
		wd,
	}
	for _, cand := range candidates {
		if strings.TrimSpace(cand) == "" {
			continue
		}
		if isWritableDir(cand) {
			return filepath.Clean(cand)
		}
	}
	return fallbackDir
}

func isWritableDirectory(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	probe, err := os.CreateTemp(dir, ".redcyberfox-tmpcheck-*")
	if err != nil {
		return false
	}
	name := probe.Name()
	_ = probe.Close()
	_ = os.Remove(name)
	return true
}

func queryPragmaTempStoreDirectory(ctx context.Context, db *sql.DB) string {
	var dir sql.NullString
	if err := db.QueryRowContext(ctx, "PRAGMA temp_store_directory;").Scan(&dir); err != nil {
		return ""
	}
	return strings.TrimSpace(dir.String)
}

func migrateToIncrementalAutoVacuum(ctx context.Context, db *sql.DB, currentMode int64) error {
	_, err := migrateToIncrementalAutoVacuumWithPreflight(ctx, db, "", currentMode, nil)
	return err
}

func migrateToIncrementalAutoVacuumWithPreflight(
	ctx context.Context,
	db *sql.DB,
	dbPath string,
	currentMode int64,
	freeSpaceFn func(string) (uint64, error),
) (MigrationStatus, error) {
	if freeSpaceFn == nil {
		freeSpaceFn = freeDiskSpaceBytes
	}

	dbDir := filepath.Dir(dbPath)
	if dbDir == "" || dbDir == "." {
		if wd, err := os.Getwd(); err == nil {
			dbDir = wd
		}
	}
	pragmaTempDir := queryPragmaTempStoreDirectory(ctx, db)
	tempDir := resolveVacuumTempDirWithOverride(pragmaTempDir, dbDir)

	st := MigrationStatus{
		SourceAutoVacuum: currentMode,
		TargetAutoVacuum: 2,
		Status:           "PENDING",
		DBPath:           dbPath,
		TempDir:          tempDir,
		TempStoreMode:    "FILE",
		AttemptedAt:      time.Now().UTC(),
	}

	log.Printf("SQLiteStorage: migrating legacy DB (%s) from auto_vacuum=%d to INCREMENTAL (temp_dir=%s)", dbPath, currentMode, tempDir)

	// Step 1: Ensure no active WAL reader blocks checkpoint truncation before touching auto_vacuum.
	var busy, logFrames, ckpt int
	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logFrames, &ckpt); err != nil {
		st.Status = "FAILED"
		st.RecoveryHint = "Verify database file permissions and WAL integrity, then restart the agent; original DB is untouched."
		st.Error = fmt.Sprintf("legacy auto_vacuum migration checkpoint failed: %v", err)
		return st, errors.New(st.Error)
	}
	if busy != 0 {
		st.Status = "BLOCKED_BUSY_WAL"
		st.RecoveryHint = fmt.Sprintf("Close external SQLite readers holding WAL locks on %s and restart the agent; original auto_vacuum=%d database was preserved untouched.", dbPath, currentMode)
		err := fmt.Errorf("%w: active WAL reader busy=%d on %s (recovery: %s)",
			ErrMigrationBusyWAL, busy, dbPath, st.RecoveryHint)
		st.Error = err.Error()
		return st, err
	}

	// Step 2: Check database size and enforce 2x DB + safety margin on DB volume and 1x DB + safety margin on SQLite temp volume.
	if dbPath != "" && dbPath != ":memory:" {
		info, statErr := os.Stat(dbPath)
		if statErr != nil {
			st.Status = "FAILED"
			st.RecoveryHint = fmt.Sprintf("Ensure %s exists and is readable, then restart the agent.", dbPath)
			err := fmt.Errorf("legacy auto_vacuum migration stat failed on %s: %w", dbPath, statErr)
			st.Error = err.Error()
			return st, err
		}
		st.DBBytes = info.Size()

		if info.Size() > 0 {
			dbSizeU := uint64(info.Size())
			if dbSizeU > (math.MaxUint64-migrationPreflightSafetyBytes)/2 {
				st.Status = "FAILED"
				err := fmt.Errorf("%w: database size %d exceeds uint64 preflight bounds", ErrMigrationInsufficientSpace, info.Size())
				st.Error = err.Error()
				return st, err
			}
			st.RequiredDBBytes = dbSizeU*2 + migrationPreflightSafetyBytes
			st.RequiredTempBytes = dbSizeU + migrationPreflightSafetyBytes

			availDB, err := freeSpaceFn(dbDir)
			if err != nil {
				st.Status = "FAILED"
				st.RecoveryHint = fmt.Sprintf("Verify free disk space and mount health for %s, then restart the agent.", dbDir)
				wrapped := fmt.Errorf("legacy auto_vacuum migration preflight failed inspecting free space on %s: %w", dbDir, err)
				st.Error = wrapped.Error()
				return st, wrapped
			}
			st.AvailableDBBytes = availDB

			availTemp, err := freeSpaceFn(tempDir)
			if err != nil {
				st.Status = "FAILED"
				st.RecoveryHint = fmt.Sprintf("Verify temporary directory %s (or set platform temp dir with >= %d B free), then restart.", tempDir, st.RequiredTempBytes)
				wrapped := fmt.Errorf("legacy auto_vacuum migration preflight failed inspecting temp dir %s: %w", tempDir, err)
				st.Error = wrapped.Error()
				return st, wrapped
			}
			st.AvailableTempBytes = availTemp

			if availDB < st.RequiredDBBytes {
				shortfall := st.RequiredDBBytes - availDB
				st.Status = "BLOCKED_INSUFFICIENT_SPACE"
				st.RecoveryHint = fmt.Sprintf("Free at least %d more bytes on %s and restart the agent; original auto_vacuum=%d DB %s was preserved untouched.",
					shortfall, dbDir, currentMode, dbPath)
				err := fmt.Errorf("%w: DB dir %s has %d B free, requires %d B (2x %d B DB + %d B margin, short %d B); recovery: %s",
					ErrMigrationInsufficientSpace, dbDir, availDB, st.RequiredDBBytes, st.DBBytes, migrationPreflightSafetyBytes, shortfall, st.RecoveryHint)
				st.Error = err.Error()
				return st, err
			}
			if availTemp < st.RequiredTempBytes {
				shortfall := st.RequiredTempBytes - availTemp
				st.Status = "BLOCKED_INSUFFICIENT_SPACE"
				st.RecoveryHint = fmt.Sprintf("Free at least %d more bytes in %s or point the OS temp directory to a partition with >= %d B free, then restart; original auto_vacuum=%d DB %s was preserved untouched.",
					shortfall, tempDir, st.RequiredTempBytes, currentMode, dbPath)
				err := fmt.Errorf("%w: temp dir %s has %d B free, requires %d B (%d B DB + %d B margin, short %d B); recovery: %s",
					ErrMigrationInsufficientSpace, tempDir, availTemp, st.RequiredTempBytes, st.DBBytes, migrationPreflightSafetyBytes, shortfall, st.RecoveryHint)
				st.Error = err.Error()
				return st, err
			}
		}
	}

	// Step 3: Force file-backed temporary storage during VACUUM so SQLite uses the preflighted temp volume
	// instead of holding an entire transient vacuum_db copy in heap (BTREE_MEMORY) under PRAGMA temp_store = MEMORY.
	if _, err := db.ExecContext(ctx, "PRAGMA temp_store = FILE;"); err != nil {
		st.Status = "FAILED"
		st.Error = fmt.Sprintf("legacy auto_vacuum migration failed to set temp_store=FILE: %v", err)
		return st, errors.New(st.Error)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA auto_vacuum = INCREMENTAL;"); err != nil {
		st.Status = "FAILED"
		st.Error = fmt.Sprintf("legacy auto_vacuum migration failed to set pragma: %v", err)
		return st, errors.New(st.Error)
	}
	if _, err := db.ExecContext(ctx, "VACUUM;"); err != nil {
		_, _ = db.ExecContext(ctx, "PRAGMA temp_store = MEMORY;")
		st.Status = "FAILED"
		st.RecoveryHint = fmt.Sprintf("VACUUM did not commit; SQLite rollback preserved the original auto_vacuum=%d database %s. Free space / resolve I/O error and restart.", currentMode, dbPath)
		st.Error = fmt.Sprintf("legacy auto_vacuum migration VACUUM failed: %v (%s)", err, st.RecoveryHint)
		return st, errors.New(st.Error)
	}
	var updated int64
	if err := db.QueryRowContext(ctx, "PRAGMA auto_vacuum;").Scan(&updated); err != nil {
		st.Status = "FAILED"
		st.Error = fmt.Sprintf("legacy auto_vacuum verification failed: %v", err)
		return st, errors.New(st.Error)
	}
	if updated != 2 {
		st.Status = "FAILED"
		st.Error = fmt.Sprintf("legacy auto_vacuum migration did not persist INCREMENTAL mode (got %d)", updated)
		return st, errors.New(st.Error)
	}
	for _, p := range []string{"PRAGMA temp_store = MEMORY;", "PRAGMA journal_mode = WAL;", "PRAGMA synchronous = NORMAL;"} {
		if _, err := db.ExecContext(ctx, p); err != nil {
			st.Status = "FAILED"
			st.Error = fmt.Sprintf("legacy auto_vacuum migration failed restoring %s: %v", p, err)
			return st, errors.New(st.Error)
		}
	}

	st.Status = "MIGRATED_INCREMENTAL"
	return st, nil
}
