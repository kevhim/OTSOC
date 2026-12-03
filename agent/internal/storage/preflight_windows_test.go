//go:build windows

package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveVacuumTempDir_WindowsNativeGetTempPath(t *testing.T) {
	// Win32 SQLite VFS calls GetTempPathW and ignores POSIX SQLITE_TMPDIR unless
	// PRAGMA temp_store_directory was explicitly configured.
	t.Setenv("SQLITE_TMPDIR", `Z:\nonexistent\sqlite_tmpdir_should_be_ignored_on_windows`)

	customTMP := t.TempDir()
	t.Setenv("TMP", customTMP)
	t.Setenv("TEMP", customTMP)

	got := resolveVacuumTempDir(t.TempDir())
	if !strings.EqualFold(filepath.Clean(got), filepath.Clean(customTMP)) {
		t.Fatalf("expected Windows preflight temp dir to match GetTempPath (%s), got %s", customTMP, got)
	}

	override := filepath.Join(t.TempDir(), "pragma_override")
	if err := os.MkdirAll(override, 0700); err != nil {
		t.Fatal(err)
	}
	gotOverride := resolveVacuumTempDirWithOverride(override, t.TempDir())
	if !strings.EqualFold(filepath.Clean(gotOverride), filepath.Clean(override)) {
		t.Fatalf("expected explicit PRAGMA temp_store_directory override (%s), got %s", override, gotOverride)
	}
}
