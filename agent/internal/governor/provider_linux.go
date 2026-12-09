//go:build linux

package governor

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"redcyberfox/agent/internal/cgroup"
)

type linuxProvider struct {
	mu             sync.Mutex
	storagePaths   []string
	effectiveCPUs  float64
	cpuCapRes      cgroup.Resolution
	cpuCapErr      error
	resolveCPU     func() (cgroup.Resolution, error)
	warnf          func(format string, args ...any)
	lastCPUWarnMsg string
	nowFunc        func() time.Time
	pageSize       int

	lastCPUSampleTime time.Time
	lastProcessTime   int64

	lastStorageSampleTime time.Time
	lastWriteBytes        uint64

	// Exposed for testing
	readStatm func() (string, error)
	readIo    func() (string, error)
	getrusage func() (int64, error)
}

// NewLinuxProvider creates a new OSResourceProvider for Linux.
func NewLinuxProvider(storagePaths []string, now func() time.Time) (OSResourceProvider, error) {
	return newLinuxProviderWithResolver(storagePaths, now, cgroup.DetectEffectiveCPUs, log.Printf)
}

func newLinuxProviderWithResolver(
	storagePaths []string,
	now func() time.Time,
	resolveCPU func() (cgroup.Resolution, error),
	warnf func(format string, args ...any),
) (*linuxProvider, error) {
	if now == nil {
		now = time.Now
	}
	if resolveCPU == nil {
		resolveCPU = cgroup.DetectEffectiveCPUs
	}

	paths := make([]string, len(storagePaths))
	copy(paths, storagePaths)
	p := &linuxProvider{
		storagePaths: paths,
		resolveCPU:   resolveCPU,
		warnf:        warnf,
		nowFunc:      now,
		pageSize:     os.Getpagesize(),
		readStatm:    defaultReadStatm,
		readIo:       defaultReadIo,
		getrusage:    defaultGetrusage,
	}
	p.refreshCPUCapacityLocked()
	return p, nil
}

func (p *linuxProvider) refreshCPUCapacityLocked() {
	if p.resolveCPU == nil {
		return
	}
	res, resolveErr := p.resolveCPU()
	effectiveCPUs := res.Cores
	if math.IsNaN(effectiveCPUs) || math.IsInf(effectiveCPUs, 0) || effectiveCPUs <= 0 {
		fallback := runtime.NumCPU()
		if fallback <= 0 {
			fallback = 1
		}
		effectiveCPUs = float64(fallback)
	}
	p.effectiveCPUs = effectiveCPUs
	p.cpuCapRes = res
	p.cpuCapErr = resolveErr

	var warnMsg string
	if resolveErr != nil {
		warnMsg = fmt.Sprintf("[Governor LinuxProvider] Warning: Linux cgroup CPU metadata issue (%v); confidence=%s source=%s cores=%.3f",
			resolveErr, res.Confidence, res.Source, effectiveCPUs)
	} else if res.Confidence != "" && res.Confidence != cgroup.CapacityKnown {
		warnMsg = fmt.Sprintf("[Governor LinuxProvider] Warning: Linux CPU capacity fallback active (confidence=%s source=%s cores=%.3f): %s",
			res.Confidence, res.Source, effectiveCPUs, res.EstimateReason)
	}

	if warnMsg != "" && warnMsg != p.lastCPUWarnMsg {
		p.lastCPUWarnMsg = warnMsg
		if p.warnf != nil {
			p.warnf("%s", warnMsg)
		}
	} else if warnMsg == "" {
		p.lastCPUWarnMsg = ""
	}
}

// NewOSResourceProvider creates an OSResourceProvider for the current platform (Linux).
func NewOSResourceProvider(storagePaths []string, now func() time.Time) (OSResourceProvider, error) {
	return NewLinuxProvider(storagePaths, now)
}

// defaultReadStatm reads /proc/self/statm which provides OS-reported memory statistics in pages.
// Field 1 (resident) provides an OS-reported RSS estimate.
func defaultReadStatm() (string, error) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// defaultReadIo reads /proc/self/io for process I/O statistics.
// Attribution caveat: Under Linux kernel accounting, /proc/self/io write_bytes includes I/O from
// child processes that have exited and been waited on (e.g., wait4) by this process.
func defaultReadIo() (string, error) {
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func defaultGetrusage() (int64, error) {
	var usage syscall.Rusage
	err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	if err != nil {
		return 0, err
	}
	// Microseconds
	return int64(usage.Utime.Sec+usage.Stime.Sec)*1000000 + int64(usage.Utime.Usec+usage.Stime.Usec), nil
}

func normalizeCPULinux(elapsedProcUs, elapsedWallNs int64, effectiveCPUs float64) (float64, bool) {
	if elapsedWallNs <= 0 || elapsedProcUs < 0 || math.IsNaN(effectiveCPUs) || math.IsInf(effectiveCPUs, 0) || effectiveCPUs <= 0 || elapsedProcUs > math.MaxInt64/1000 {
		return 0.0, false
	}

	elapsedProcNs := elapsedProcUs * 1000
	cpuFraction := float64(elapsedProcNs) / float64(elapsedWallNs)
	cpuPercent := (cpuFraction / effectiveCPUs) * 100.0

	if cpuPercent > 100.0 {
		cpuPercent = 100.0
	}

	return cpuPercent, true
}

func accumulateStorageSize(totalUsed uint64, fileSize int64) (uint64, error) {
	if fileSize < 0 {
		return 0, fmt.Errorf("%w: negative file size: %d", ErrMalformedStorageMetadata, fileSize)
	}
	fileSizeBytes := uint64(fileSize)
	if fileSizeBytes > math.MaxUint64-totalUsed {
		return 0, fmt.Errorf("%w: storage size addition overflow: %d + %d exceeds math.MaxUint64", ErrMalformedStorageMetadata, totalUsed, fileSizeBytes)
	}
	return totalUsed + fileSizeBytes, nil
}

// LastCPUCapacity returns the resolved denominator confidence and provenance from
// the most recent Linux cgroup CPU capacity refresh.
func (p *linuxProvider) LastCPUCapacity() CPUCapacityMetadata {
	p.mu.Lock()
	defer p.mu.Unlock()
	return CPUCapacityMetadata{
		Confidence:     p.cpuCapRes.Confidence,
		EffectiveCores: p.cpuCapRes.Cores,
		Source:         p.cpuCapRes.Source,
		Reason:         p.cpuCapRes.EstimateReason,
		Err:            p.cpuCapErr,
	}
}

func (p *linuxProvider) SampleCPU(ctx context.Context) (ValidFloat64, time.Time, error) {
	select {
	case <-ctx.Done():
		return ValidFloat64{}, time.Time{}, ctx.Err()
	default:
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.refreshCPUCapacityLocked()

	sampledAt := p.nowFunc()

	totalUs, err := p.getrusage()
	if err != nil {
		return ValidFloat64{}, sampledAt, err
	}

	if p.lastCPUSampleTime.IsZero() {
		p.lastCPUSampleTime = sampledAt
		p.lastProcessTime = totalUs
		return ValidFloat64{Valid: false, Value: 0.0}, sampledAt, nil
	}

	elapsedWallNs := sampledAt.Sub(p.lastCPUSampleTime).Nanoseconds()
	elapsedProcUs := totalUs - p.lastProcessTime

	p.lastCPUSampleTime = sampledAt
	p.lastProcessTime = totalUs

	cpuPercent, valid := normalizeCPULinux(elapsedProcUs, elapsedWallNs, p.effectiveCPUs)

	return ValidFloat64{Valid: valid, Value: cpuPercent}, sampledAt, nil
}

// SampleMemory returns the current Resident Set Size (RSS) of the agent process in bytes.
// Note: /proc/self/statm provides an OS-reported RSS estimate (in pages) rather than an exact
// real-time physical memory measurement.
func (p *linuxProvider) SampleMemory(ctx context.Context) (ValidUint64, time.Time, error) {
	select {
	case <-ctx.Done():
		return ValidUint64{}, time.Time{}, ctx.Err()
	default:
	}

	sampledAt := p.nowFunc()

	data, err := p.readStatm()
	if err != nil {
		return ValidUint64{}, sampledAt, err
	}

	fields := bytes.Fields([]byte(data))
	if len(fields) < 2 {
		return ValidUint64{}, sampledAt, fmt.Errorf("invalid statm format")
	}

	rssPages, err := strconv.ParseUint(string(fields[1]), 10, 64)
	if err != nil {
		return ValidUint64{}, sampledAt, fmt.Errorf("failed to parse rss from statm: %w", err)
	}

	if p.pageSize <= 0 {
		return ValidUint64{}, sampledAt, fmt.Errorf("invalid page size: %d", p.pageSize)
	}

	if rssPages > math.MaxUint64/uint64(p.pageSize) {
		return ValidUint64{}, sampledAt, fmt.Errorf("rss byte conversion overflow: pages=%d, pageSize=%d", rssPages, p.pageSize)
	}

	rssBytes := rssPages * uint64(p.pageSize)
	return ValidUint64{Valid: true, Value: rssBytes}, sampledAt, nil
}

func (p *linuxProvider) SampleStorage(ctx context.Context) (ValidUint64, ValidFloat64, time.Time, error) {
	select {
	case <-ctx.Done():
		return ValidUint64{}, ValidFloat64{}, time.Time{}, ctx.Err()
	default:
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.refreshCPUCapacityLocked()

	sampledAt := p.nowFunc()

	if len(p.storagePaths) == 0 {
		return ValidUint64{}, ValidFloat64{}, sampledAt, fmt.Errorf("%w: storage paths configuration is empty: at least one regular file path must be configured", ErrMalformedStorageMetadata)
	}

	var totalUsed uint64
	for _, path := range p.storagePaths {
		info, err := os.Stat(path)
		if err != nil {
			return ValidUint64{}, ValidFloat64{}, sampledAt, err
		}
		if !info.Mode().IsRegular() {
			if info.IsDir() {
				return ValidUint64{}, ValidFloat64{}, sampledAt, fmt.Errorf("%w: storage path %s is a directory, which is prohibited", ErrMalformedStorageMetadata, path)
			}
			return ValidUint64{}, ValidFloat64{}, sampledAt, fmt.Errorf("%w: storage path %s is not a regular file, which is prohibited", ErrMalformedStorageMetadata, path)
		}
		var accErr error
		totalUsed, accErr = accumulateStorageSize(totalUsed, info.Size())
		if accErr != nil {
			return ValidUint64{}, ValidFloat64{}, sampledAt, fmt.Errorf("storage path %s: %w", path, accErr)
		}
	}

	ioData, err := p.readIo()
	if err != nil {
		return ValidUint64{}, ValidFloat64{}, sampledAt, err
	}

	var writeBytes uint64
	found := false
	lines := bytes.Split([]byte(ioData), []byte("\n"))
	for _, line := range lines {
		if bytes.HasPrefix(line, []byte("write_bytes:")) {
			parts := bytes.Fields(line)
			if len(parts) == 2 {
				val, parseErr := strconv.ParseUint(string(parts[1]), 10, 64)
				if parseErr == nil {
					writeBytes = val
					found = true
				}
			}
			break
		}
	}

	if !found {
		return ValidUint64{}, ValidFloat64{}, sampledAt, fmt.Errorf("%w: write_bytes not found in /proc/self/io", ErrMalformedStorageMetadata)
	}

	var writeBps float64
	validWrite := false

	if !p.lastStorageSampleTime.IsZero() {
		elapsedSec := sampledAt.Sub(p.lastStorageSampleTime).Seconds()
		if elapsedSec > 0 && writeBytes >= p.lastWriteBytes {
			writeBps = float64(writeBytes-p.lastWriteBytes) / elapsedSec
			validWrite = true
		}
	}

	p.lastStorageSampleTime = sampledAt
	p.lastWriteBytes = writeBytes

	return ValidUint64{Valid: true, Value: totalUsed}, ValidFloat64{Valid: validWrite, Value: writeBps}, sampledAt, nil
}
