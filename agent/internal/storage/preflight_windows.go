//go:build windows

package storage

import (
	"fmt"

	"golang.org/x/sys/windows"
)

func resolvePlatformVacuumTempDir(pragmaTempDir, fallbackDir string) string {
	return resolveWindowsTempDirWith(pragmaTempDir, windowsTempPath, fallbackDir)
}

func windowsTempPath() (string, error) {
	// Matches SQLite os_win.c winGetTempname(), which uses Win32 GetTempPathW()
	// (ignoring POSIX SQLITE_TMPDIR unless PRAGMA temp_store_directory was explicitly set).
	buf := make([]uint16, windows.MAX_PATH+2)
	n, err := windows.GetTempPath(uint32(len(buf)), &buf[0])
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", fmt.Errorf("GetTempPath returned 0")
	}
	if int(n) > len(buf) {
		buf = make([]uint16, n+2)
		n, err = windows.GetTempPath(uint32(len(buf)), &buf[0])
		if err != nil || n == 0 {
			return "", fmt.Errorf("GetTempPath resize failed: %w", err)
		}
	}
	return windows.UTF16ToString(buf[:n]), nil
}

func freeDiskSpaceBytes(dir string) (uint64, error) {
	if dir == "" {
		return 0, fmt.Errorf("directory path is empty")
	}
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, fmt.Errorf("encode directory path %s: %w", dir, err)
	}
	var freeBytesAvailable, totalBytes, totalFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvailable, &totalBytes, &totalFreeBytes); err != nil {
		return 0, fmt.Errorf("GetDiskFreeSpaceEx(%s): %w", dir, err)
	}
	return freeBytesAvailable, nil
}
