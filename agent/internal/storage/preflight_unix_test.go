//go:build !windows

package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveVacuumTempDir_UnixNativePrecedence(t *testing.T) {
	sqliteTmp := filepath.Join(t.TempDir(), "sqlite_tmpdir")
	posixTmp := filepath.Join(t.TempDir(), "posix_tmpdir")
	if err := os.MkdirAll(sqliteTmp, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(posixTmp, 0700); err != nil {
		t.Fatal(err)
	}

	t.Setenv("SQLITE_TMPDIR", sqliteTmp)
	t.Setenv("TMPDIR", posixTmp)
	if got := resolveVacuumTempDir(t.TempDir()); got != sqliteTmp {
		t.Fatalf("expected SQLITE_TMPDIR (%s) to take precedence on Unix, got %s", sqliteTmp, got)
	}

	t.Setenv("SQLITE_TMPDIR", filepath.Join(t.TempDir(), "missing_sqlite_tmpdir"))
	if got := resolveVacuumTempDir(t.TempDir()); got != posixTmp {
		t.Fatalf("expected TMPDIR fallback (%s) on Unix, got %s", posixTmp, got)
	}

	override := filepath.Join(t.TempDir(), "pragma_override")
	if err := os.MkdirAll(override, 0700); err != nil {
		t.Fatal(err)
	}
	if got := resolveVacuumTempDirWithOverride(override, t.TempDir()); got != override {
		t.Fatalf("expected PRAGMA temp_store_directory override (%s), got %s", override, got)
	}
}
