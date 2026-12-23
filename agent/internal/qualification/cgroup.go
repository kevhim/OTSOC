package qualification

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"redcyberfox/agent/internal/cgroup"
)

// CgroupSnapshot captures read-only cgroup v2 and procfs process metrics where available on Linux.
type CgroupSnapshot struct {
	OS                    string   `json:"os"`
	Arch                  string   `json:"arch"`
	RuntimeNumCPU         int      `json:"runtime_num_cpu"`
	RuntimeGOMAXPROCS     int      `json:"runtime_gomaxprocs"`
	CgroupCPUMaxRaw       string   `json:"cgroup_cpu_max_raw,omitempty"`
	EffectiveCgroupCores  *float64 `json:"effective_cgroup_cores,omitempty"`
	CgroupCPUSetEffective string   `json:"cgroup_cpuset_cpus_effective,omitempty"`
	CgroupMemoryMaxBytes  *uint64  `json:"cgroup_memory_max_bytes,omitempty"`
	CgroupSwapMaxBytes    *uint64  `json:"cgroup_swap_max_bytes,omitempty"`
	CgroupMemoryCurrent   *uint64  `json:"cgroup_memory_current_bytes,omitempty"`
	CgroupMemoryPeak      *uint64  `json:"cgroup_memory_peak_bytes,omitempty"`
	ProcStatTicks         *int64   `json:"proc_stat_ticks,omitempty"`
	ProcRSSBytes          *uint64  `json:"proc_rss_bytes,omitempty"`
	ProcIOWriteBytes      *uint64  `json:"proc_io_write_bytes,omitempty"`
}

func readTrimmedFile(path string) (string, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(b)), true
}

func parseCgroupCPUMax(raw string) (float64, bool) {
	cores, unlim, err := cgroup.ParseV2CPUMax(raw)
	if err != nil || unlim {
		return 0, false
	}
	return cores, true
}

func parseOptionalUint64(raw string) (*uint64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "max" {
		return nil, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return nil, false
	}
	return &v, true
}

func parseProcStatTicks(raw string) (int64, bool) {
	idx := strings.LastIndex(raw, ")")
	if idx < 0 || idx+2 >= len(raw) {
		return 0, false
	}
	fields := strings.Fields(raw[idx+2:])
	if len(fields) <= 12 {
		return 0, false
	}
	u, err1 := strconv.ParseInt(fields[11], 10, 64)
	s, err2 := strconv.ParseInt(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return u + s, true
}

func parseProcStatmRSS(raw string, pageSize int) (uint64, bool) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) < 2 || pageSize <= 0 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return pages * uint64(pageSize), true
}

func parseProcIOWriteBytes(raw string) (uint64, bool) {
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "write_bytes:") {
			fields := strings.Fields(trimmed)
			if len(fields) == 2 {
				v, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return v, true
				}
			}
			return 0, false
		}
	}
	return 0, false
}

// ComputeWriteIOBytesPerSec computes process write throughput between two cumulative /proc/self/io snapshots.
func ComputeWriteIOBytesPerSec(prevWrite, currWrite uint64, wallSec float64) (float64, bool) {
	if wallSec <= 0 || currWrite < prevWrite {
		return 0, false
	}
	return float64(currWrite-prevWrite) / wallSec, true
}

// CaptureCgroupSnapshot gathers current OS runtime, cgroup v2 limits, and procfs process counters.
func CaptureCgroupSnapshot() CgroupSnapshot {
	snap := CgroupSnapshot{
		OS:                runtime.GOOS,
		Arch:              runtime.GOARCH,
		RuntimeNumCPU:     runtime.NumCPU(),
		RuntimeGOMAXPROCS: runtime.GOMAXPROCS(0),
	}
	if runtime.GOOS != "linux" {
		return snap
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/cpu.max"); ok {
		snap.CgroupCPUMaxRaw = raw
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/cpuset.cpus.effective"); ok {
		snap.CgroupCPUSetEffective = raw
	}
	if res, _ := cgroup.DetectEffectiveCPUs(); res.Confidence == cgroup.CapacityKnown && (res.HasQuota || res.HasCPUSet) {
		cores := res.Cores
		snap.EffectiveCgroupCores = &cores
		if snap.CgroupCPUSetEffective == "" && res.CPUSetEffective != "" {
			snap.CgroupCPUSetEffective = res.CPUSetEffective
		}
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/memory.max"); ok {
		if v, valid := parseOptionalUint64(raw); valid {
			snap.CgroupMemoryMaxBytes = v
		}
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/memory.swap.max"); ok {
		if v, valid := parseOptionalUint64(raw); valid {
			snap.CgroupSwapMaxBytes = v
		}
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/memory.current"); ok {
		if v, valid := parseOptionalUint64(raw); valid {
			snap.CgroupMemoryCurrent = v
		}
	}
	if raw, ok := readTrimmedFile("/sys/fs/cgroup/memory.peak"); ok {
		if v, valid := parseOptionalUint64(raw); valid {
			snap.CgroupMemoryPeak = v
		}
	}
	if raw, ok := readTrimmedFile("/proc/self/stat"); ok {
		if ticks, valid := parseProcStatTicks(raw); valid {
			snap.ProcStatTicks = &ticks
		}
	}
	if raw, ok := readTrimmedFile("/proc/self/statm"); ok {
		if rss, valid := parseProcStatmRSS(raw, os.Getpagesize()); valid {
			snap.ProcRSSBytes = &rss
		}
	}
	if raw, ok := readTrimmedFile("/proc/self/io"); ok {
		if wb, valid := parseProcIOWriteBytes(raw); valid {
			snap.ProcIOWriteBytes = &wb
		}
	}
	return snap
}

// ComputeCgroupCPUPercent computes process CPU utilization against effective cgroup CPU quota (user_hz = 100).
func ComputeCgroupCPUPercent(prevTicks, currTicks int64, wallSec float64, cgroupCores float64) (float64, bool) {
	if wallSec <= 0 || cgroupCores <= 0 || currTicks < prevTicks {
		return 0, false
	}
	procSec := float64(currTicks-prevTicks) / 100.0
	pct := (procSec / wallSec / cgroupCores) * 100.0
	if pct < 0 {
		pct = 0
	}
	if pct > 100.0 {
		// Linux cgroup burst/jiffy rounding can slightly exceed 100.0; clamp without fabricating lower peaks elsewhere.
		pct = 100.0
	}
	return pct, true
}

func formatOptionalUint64(v *uint64) string {
	if v == nil {
		return "unavailable"
	}
	return fmt.Sprintf("%d", *v)
}
