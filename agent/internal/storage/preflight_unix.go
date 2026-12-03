//go:build !windows

package storage

import (
	"fmt"
	"os"
	"syscall"
)

func resolvePlatformVacuumTempDir(pragmaTempDir, fallbackDir string) string {
	wd, _ := os.Getwd()
	if wd == "" {
		wd = "."
	}
	return resolveUnixTempDirWith(
		pragmaTempDir,
		os.Getenv("SQLITE_TMPDIR"),
		os.Getenv("TMPDIR"),
		wd,
		isWritableDirectory,
		fallbackDir,
	)
}

func freeDiskSpaceBytes(dir string) (uint64, error) {
	if dir == "" {
		return 0, fmt.Errorf("directory path is empty")
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("statfs(%s): %w", dir, err)
	}
	if st.Bsize <= 0 {
		return 0, fmt.Errorf("invalid filesystem block size %d for %s", st.Bsize, dir)
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}
