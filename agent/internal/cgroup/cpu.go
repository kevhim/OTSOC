package cgroup

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

const (
	defaultV2Mount    = "/sys/fs/cgroup"
	defaultV1CPUSet   = "/sys/fs/cgroup/cpuset"
	procSelfCgroup    = "/proc/self/cgroup"
	procSelfMountinfo = "/proc/self/mountinfo"

	// Guard against absurd synthetic ranges causing excessive allocation.
	maxCPUIDSupported = 65535
)

var defaultV1CPUMounts = []string{
	"/sys/fs/cgroup/cpu,cpuacct",
	"/sys/fs/cgroup/cpu",
}

// CapacityConfidence classifies how trustworthy the resolved CPU normalization denominator is.
type CapacityConfidence string

const (
	// CapacityKnown means effective cgroup quota and/or affinity constraints were read cleanly
	// without unreadable or malformed ancestor quota limits blocking assessment.
	CapacityKnown CapacityConfidence = "known"
	// CapacityEstimated means cgroup quota confirmation failed or was unavailable and a conservative
	// validated secondary signal (such as container-aware GOMAXPROCS < host affinity, or a partial
	// ancestor bound despite a failed sibling/child read) bounded the denominator.
	CapacityEstimated CapacityConfidence = "estimated"
	// CapacityUnknown means cgroup capacity could not be determined and no narrower validated
	// secondary reference exists beyond sched_getaffinity/logical CPU fallback.
	CapacityUnknown CapacityConfidence = "unknown"
)

// ReadFileFunc reads file contents from a Linux sysfs/procfs-style path.
type ReadFileFunc func(filePath string) ([]byte, error)

// ResolveOptions configures cgroup CPU capacity detection for testing or runtime use.
type ResolveOptions struct {
	ReadFile         ReadFileFunc
	FallbackCPUs     int
	GOMAXPROCS       int    // Optional runtime GOMAXPROCS(0) value; 0 skips GOMAXPROCS estimation in unit tests unless set.
	GOMAXPROCSEnv    string // Optional raw GOMAXPROCS env value.
	HasGOMAXPROCSEnv bool   // True if GOMAXPROCS environment variable is set.
}

// Resolution captures the normalized CPU denominator and diagnostic provenance.
type Resolution struct {
	Cores           float64
	Source          string
	Confidence      CapacityConfidence
	EstimateReason  string
	CgroupVersion   string
	HasQuota        bool
	QuotaCores      float64
	QuotaUnlimited  bool
	HasCPUSet       bool
	CPUSetCores     int
	CPUSetEffective string
	UsedFallback    bool
	Malformed       []string
}

// DetectEffectiveCPUs resolves the current Linux process's effective CPU capacity
// across cgroup v2/v1 CPU quota and cpuset constraints, falling back conservatively
// through validated GOMAXPROCS estimation before host logical CPU affinity.
func DetectEffectiveCPUs() (Resolution, error) {
	envVal, hasEnv := os.LookupEnv("GOMAXPROCS")
	return ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:         os.ReadFile,
		FallbackCPUs:     runtime.NumCPU(),
		GOMAXPROCS:       runtime.GOMAXPROCS(0),
		GOMAXPROCSEnv:    envVal,
		HasGOMAXPROCSEnv: hasEnv,
	})
}

// ResolveEffectiveCPUs computes effective CPU capacity using injectable file readers and fallback count.
// Unreadable or malformed quota/period/cpuset inputs are never treated as unlimited; instead, errors are
// returned alongside the tightest validated bound and explicit confidence ("known", "estimated", or "unknown").
func ResolveEffectiveCPUs(opts ResolveOptions) (Resolution, error) {
	readFile := opts.ReadFile
	if readFile == nil {
		readFile = os.ReadFile
	}
	fallbackCPUs := opts.FallbackCPUs
	if fallbackCPUs <= 0 {
		fallbackCPUs = 1
	}

	var diag []string
	procCG, procCGFound, err := readOptionalTrimmed(readFile, procSelfCgroup)
	if err != nil {
		diag = append(diag, fmt.Sprintf("%s: %v", procSelfCgroup, err))
	}
	procMI, procMIFound, err := readOptionalTrimmed(readFile, procSelfMountinfo)
	if err != nil {
		diag = append(diag, fmt.Sprintf("%s: %v", procSelfMountinfo, err))
	}

	cgPaths := parseProcCgroupPaths(procCG, procCGFound)
	mounts := parseMountinfo(procMI, procMIFound)

	v2Eval := evaluateV2(readFile, cgPaths.v2RelPath, mounts.v2Mount)

	// Evaluate v1 if v2 yielded no quota/cpuset OR if hybrid indicators exist
	// (explicit v1 /proc/self/cgroup entry, v1 mountinfo mount, or missing v2 quota).
	shouldCheckV1 := !v2Eval.hasData() || !v2Eval.hasQuota || cgPaths.hasV1CPU || cgPaths.hasV1CPUSet ||
		mounts.v1CPUMount.mountPoint != "" || mounts.v1CPUSetMount.mountPoint != ""

	var combined controllerEval
	version := "none"

	if shouldCheckV1 {
		v1Eval := evaluateV1(readFile, cgPaths, mounts)
		if v2Eval.hasData() && v1Eval.hasData() {
			combined = mergeControllerEvals(v2Eval, v1Eval)
			version = "hybrid"
		} else if v2Eval.hasData() {
			combined = v2Eval
			version = "v2"
		} else if v1Eval.hasData() {
			combined = v1Eval
			version = "v1"
		} else {
			combined = mergeControllerEvals(v2Eval, v1Eval)
		}
	} else if v2Eval.hasData() {
		combined = v2Eval
		version = "v2"
	}

	allMalformed := make([]string, 0, len(diag)+len(combined.malformed))
	allMalformed = append(allMalformed, diag...)
	allMalformed = append(allMalformed, combined.malformed...)

	return finalizeResolution(combined, version, fallbackCPUs, opts, allMalformed)
}

type controllerEval struct {
	sawQuotaEntry bool
	hasQuota      bool
	minQuota      float64
	quotaUnlim    bool
	quotaReadErr  bool
	hasCPUSet     bool
	cpuSet        []int
	cpuSetStr     string
	cpusetReadErr bool
	malformed     []string
}

func (e controllerEval) hasData() bool {
	return e.sawQuotaEntry || e.hasQuota || e.quotaUnlim || e.hasCPUSet || len(e.malformed) > 0
}

func mergeControllerEvals(a, b controllerEval) controllerEval {
	out := controllerEval{
		sawQuotaEntry: a.sawQuotaEntry || b.sawQuotaEntry,
		quotaReadErr:  a.quotaReadErr || b.quotaReadErr,
		cpusetReadErr: a.cpusetReadErr || b.cpusetReadErr,
	}
	out.malformed = append(out.malformed, a.malformed...)
	out.malformed = append(out.malformed, b.malformed...)

	if a.hasQuota && b.hasQuota {
		out.hasQuota = true
		out.minQuota = math.Min(a.minQuota, b.minQuota)
	} else if a.hasQuota {
		out.hasQuota = true
		out.minQuota = a.minQuota
	} else if b.hasQuota {
		out.hasQuota = true
		out.minQuota = b.minQuota
	} else if (a.quotaUnlim || b.quotaUnlim) && !out.quotaReadErr {
		out.quotaUnlim = true
	}

	if a.hasCPUSet && b.hasCPUSet {
		inter := intersectSortedInts(a.cpuSet, b.cpuSet)
		if len(inter) == 0 {
			out.malformed = append(out.malformed, "merged v2/v1 cpuset constraints have empty intersection")
			out.cpusetReadErr = true
			// Retain the tighter non-empty set rather than failing open to infinity.
			if len(a.cpuSet) <= len(b.cpuSet) {
				out.hasCPUSet = true
				out.cpuSet = a.cpuSet
			} else {
				out.hasCPUSet = true
				out.cpuSet = b.cpuSet
			}
			out.cpuSetStr = formatCPUSet(out.cpuSet)
		} else {
			out.hasCPUSet = true
			out.cpuSet = inter
			out.cpuSetStr = formatCPUSet(inter)
		}
	} else if a.hasCPUSet {
		out.hasCPUSet = true
		out.cpuSet = a.cpuSet
		out.cpuSetStr = formatCPUSet(a.cpuSet)
	} else if b.hasCPUSet {
		out.hasCPUSet = true
		out.cpuSet = b.cpuSet
		out.cpuSetStr = formatCPUSet(b.cpuSet)
	}

	return out
}

func finalizeResolution(eval controllerEval, version string, fallbackCPUs int, opts ResolveOptions, allMalformed []string) (Resolution, error) {
	res := Resolution{
		Cores:           float64(fallbackCPUs),
		CgroupVersion:   version,
		QuotaUnlimited:  eval.quotaUnlim && !eval.quotaReadErr && len(allMalformed) == 0,
		HasCPUSet:       eval.hasCPUSet,
		CPUSetEffective: eval.cpuSetStr,
		Malformed:       append([]string(nil), allMalformed...),
	}
	if eval.hasCPUSet {
		res.CPUSetCores = len(eval.cpuSet)
	}
	if eval.hasQuota {
		res.HasQuota = true
		res.QuotaCores = eval.minQuota
	}

	// Authoritative cgroup quota status: true when finite quota is resolved, OR when cgroup quota
	// files were readable and unanimously reported unlimited without read/parse errors.
	quotaAuthoritative := !eval.quotaReadErr && len(allMalformed) == 0 && (eval.hasQuota || eval.quotaUnlim)

	limit := float64(fallbackCPUs)
	if eval.hasQuota && eval.minQuota > 0 && eval.minQuota < limit {
		limit = eval.minQuota
	}
	if eval.hasCPUSet && len(eval.cpuSet) > 0 && float64(len(eval.cpuSet)) < limit {
		limit = float64(len(eval.cpuSet))
	}

	if quotaAuthoritative {
		res.Cores = limit
		res.Confidence = CapacityKnown
		switch {
		case eval.hasQuota && eval.hasCPUSet:
			res.UsedFallback = false
			res.Source = fmt.Sprintf("cgroup_%s_quota_and_cpuset", version)
		case eval.hasQuota:
			res.UsedFallback = false
			res.Source = fmt.Sprintf("cgroup_%s_quota", version)
		case eval.hasCPUSet:
			res.UsedFallback = false
			res.Source = fmt.Sprintf("cgroup_%s_unlimited_with_cpuset", version)
		default:
			res.UsedFallback = true
			res.Source = fmt.Sprintf("cgroup_%s_unlimited_affinity", version)
		}
		return res, nil
	}

	// When cgroup quota could not be authoritatively confirmed (missing, permission-denied, or
	// malformed ancestor quota), consult validated GOMAXPROCS conservatively if strictly tighter.
	usedGOMAXPROCS := false
	gomaxProcsSource := ""
	gomaxReason := ""
	if gmp, gmpKind, gmpReason, ok := validateGOMAXPROCSFallback(opts, fallbackCPUs); ok && float64(gmp) < limit {
		limit = float64(gmp)
		usedGOMAXPROCS = true
		gomaxProcsSource = gmpKind
		gomaxReason = gmpReason
	}

	if limit <= 0 || math.IsNaN(limit) || math.IsInf(limit, 0) {
		limit = float64(fallbackCPUs)
	}
	res.Cores = limit
	res.UsedFallback = true

	switch {
	case usedGOMAXPROCS:
		res.Confidence = CapacityEstimated
		res.Source = gomaxProcsSource
		res.EstimateReason = gomaxReason
	case eval.hasQuota && len(allMalformed) > 0:
		// Finite quota found at one hierarchy level while another level had error/malformed data.
		res.Confidence = CapacityEstimated
		res.Source = fmt.Sprintf("cgroup_%s_partial_quota_estimated", version)
		res.EstimateReason = "partial cgroup hierarchy error; retained tightest readable finite quota"
	case len(allMalformed) > 0:
		res.Confidence = CapacityUnknown
		res.Source = "malformed_cgroup_fallback"
		res.EstimateReason = "cgroup metadata unreadable or malformed; using host affinity fallback"
	case eval.hasCPUSet:
		// Cpuset exists without any quota controller info (unknown whether CPU bandwidth quota exists).
		res.Confidence = CapacityUnknown
		res.Source = fmt.Sprintf("cgroup_%s_cpuset_only_unknown_quota", version)
		res.EstimateReason = "cpuset resolved without CPU quota metadata; cannot confirm bandwidth limits"
	default:
		res.Confidence = CapacityUnknown
		res.Source = "runtime_num_cpu_fallback"
		res.EstimateReason = "no cgroup CPU limits found; using logical/affinity CPU fallback"
	}

	if len(allMalformed) > 0 {
		return res, errors.New(strings.Join(allMalformed, "; "))
	}
	return res, nil
}

// validateGOMAXPROCSFallback validates GOMAXPROCS strictly as a conservative fallback estimate,
// distinguishing runtime-derived container awareness from explicit env/programmatic overrides.
// Values <= 0 or >= fallbackCPUs are rejected as unusable estimates.
func validateGOMAXPROCSFallback(opts ResolveOptions, fallbackCPUs int) (cores int, source string, reason string, ok bool) {
	if opts.HasGOMAXPROCSEnv {
		trimmed := strings.TrimSpace(opts.GOMAXPROCSEnv)
		envVal, err := strconv.Atoi(trimmed)
		if err != nil || envVal <= 0 {
			// Invalid explicit env value: fall back safely to runtime value only if strictly valid & narrower.
			if opts.GOMAXPROCS > 0 && opts.GOMAXPROCS < fallbackCPUs {
				return opts.GOMAXPROCS, "gomaxprocs_runtime_estimated_fallback", "invalid GOMAXPROCS env ignored; runtime GOMAXPROCS is tighter than host affinity", true
			}
			return 0, "", "", false
		}
		// Never allow an oversized explicit GOMAXPROCS override (> host affinity) to inflate capacity.
		if envVal >= fallbackCPUs {
			return 0, "", "", false
		}
		if opts.GOMAXPROCS > 0 && opts.GOMAXPROCS < envVal {
			return opts.GOMAXPROCS, "gomaxprocs_override_estimated_fallback", "validated programmatic/explicit GOMAXPROCS override narrower than host affinity", true
		}
		return envVal, "gomaxprocs_override_estimated_fallback", "validated explicit GOMAXPROCS env override narrower than host affinity", true
	}

	if opts.GOMAXPROCS > 0 && opts.GOMAXPROCS < fallbackCPUs {
		return opts.GOMAXPROCS, "gomaxprocs_runtime_estimated_fallback", "cgroup metadata unavailable; using validated runtime GOMAXPROCS (< host affinity, origin unverified) as conservative cap", true
	}
	return 0, "", "", false
}

func evaluateV2(readFile ReadFileFunc, relPath string, mount cgroupMount) controllerEval {
	var eval controllerEval
	mountPoint := mount.mountPoint
	if mountPoint == "" {
		mountPoint = defaultV2Mount
	}
	subPath := resolveMountSubpath(mount.mountRoot, relPath)
	dirs := ancestorDirs(mountPoint, subPath)

	var effectiveSet []int
	hasEffectiveSet := false
	sawQuota := false
	sawFiniteQuota := false
	minQuota := math.Inf(1)

	for _, dir := range dirs {
		cpuMaxPath := path.Join(dir, "cpu.max")
		if raw, found, err := readOptionalTrimmed(readFile, cpuMaxPath); err != nil {
			eval.quotaReadErr = true
			eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", cpuMaxPath, err))
		} else if found {
			sawQuota = true
			cores, unlim, parseErr := ParseV2CPUMax(raw)
			if parseErr != nil {
				eval.quotaReadErr = true
				eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", cpuMaxPath, parseErr))
			} else if !unlim {
				sawFiniteQuota = true
				if cores < minQuota {
					minQuota = cores
				}
			}
		}

		set, _, setFound, setErr := readCPUSetAtDir(readFile, dir, []string{"cpuset.cpus.effective", "cpuset.cpus"})
		if setErr != nil {
			eval.cpusetReadErr = true
			eval.malformed = append(eval.malformed, setErr.Error())
		} else if setFound && len(set) > 0 {
			if !hasEffectiveSet {
				effectiveSet = set
				hasEffectiveSet = true
			} else {
				inter := intersectSortedInts(effectiveSet, set)
				effectiveSet = inter
			}
		}
	}

	eval.sawQuotaEntry = sawQuota
	if sawFiniteQuota {
		eval.hasQuota = true
		eval.minQuota = minQuota
	} else if sawQuota && !eval.quotaReadErr {
		eval.quotaUnlim = true
	}

	if hasEffectiveSet {
		if len(effectiveSet) == 0 {
			eval.cpusetReadErr = true
			eval.malformed = append(eval.malformed, "cgroup v2 ancestor cpuset constraints have empty intersection")
		} else {
			eval.hasCPUSet = true
			eval.cpuSet = effectiveSet
			eval.cpuSetStr = formatCPUSet(effectiveSet)
		}
	}

	return eval
}

func evaluateV1(readFile ReadFileFunc, cgPaths procCgroupPaths, mounts mountinfoMap) controllerEval {
	var eval controllerEval

	cpuMount := mounts.v1CPUMount
	if cpuMount.mountPoint == "" {
		cpuMount.mountPoint = detectDefaultV1CPUMount(readFile, cgPaths.v1CPURelPath)
	}
	if cpuMount.mountPoint != "" {
		cpuSub := resolveMountSubpath(cpuMount.mountRoot, cgPaths.v1CPURelPath)
		cpuDirs := ancestorDirs(cpuMount.mountPoint, cpuSub)

		sawQuota := false
		sawFiniteQuota := false
		minQuota := math.Inf(1)

		for _, dir := range cpuDirs {
			quotaPath := path.Join(dir, "cpu.cfs_quota_us")
			periodPath := path.Join(dir, "cpu.cfs_period_us")

			quotaRaw, qFound, qErr := readOptionalTrimmed(readFile, quotaPath)
			if qErr != nil {
				eval.quotaReadErr = true
				eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", quotaPath, qErr))
			}
			periodRaw, pFound, pErr := readOptionalTrimmed(readFile, periodPath)
			if pErr != nil {
				eval.quotaReadErr = true
				eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", periodPath, pErr))
			}
			if qErr != nil || pErr != nil {
				continue
			}
			if !qFound && !pFound {
				continue
			}
			sawQuota = true
			if !qFound {
				if _, err := ParseV1CPUPeriod(periodRaw); err != nil {
					eval.quotaReadErr = true
					eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", periodPath, err))
				}
				continue
			}
			cores, unlim, parseErr := ParseV1CPUQuota(quotaRaw, periodRaw, pFound)
			if parseErr != nil {
				eval.quotaReadErr = true
				eval.malformed = append(eval.malformed, fmt.Sprintf("%s: %v", quotaPath, parseErr))
			} else if !unlim {
				sawFiniteQuota = true
				if cores < minQuota {
					minQuota = cores
				}
			}
		}

		eval.sawQuotaEntry = sawQuota
		if sawFiniteQuota {
			eval.hasQuota = true
			eval.minQuota = minQuota
		} else if sawQuota && !eval.quotaReadErr {
			eval.quotaUnlim = true
		}
	}

	cpusetMount := mounts.v1CPUSetMount
	if cpusetMount.mountPoint == "" {
		cpusetMount.mountPoint = defaultV1CPUSet
	}
	cpusetSub := resolveMountSubpath(cpusetMount.mountRoot, cgPaths.v1CPUSetRelPath)
	cpusetDirs := ancestorDirs(cpusetMount.mountPoint, cpusetSub)

	var effectiveSet []int
	hasEffectiveSet := false
	for _, dir := range cpusetDirs {
		set, _, setFound, setErr := readCPUSetAtDir(readFile, dir, []string{"cpuset.effective_cpus", "cpuset.cpus.effective", "cpuset.cpus"})
		if setErr != nil {
			eval.cpusetReadErr = true
			eval.malformed = append(eval.malformed, setErr.Error())
		} else if setFound && len(set) > 0 {
			if !hasEffectiveSet {
				effectiveSet = set
				hasEffectiveSet = true
			} else {
				effectiveSet = intersectSortedInts(effectiveSet, set)
			}
		}
	}
	if hasEffectiveSet {
		if len(effectiveSet) == 0 {
			eval.cpusetReadErr = true
			eval.malformed = append(eval.malformed, "cgroup v1 ancestor cpuset constraints have empty intersection")
		} else {
			eval.hasCPUSet = true
			eval.cpuSet = effectiveSet
			eval.cpuSetStr = formatCPUSet(effectiveSet)
		}
	}

	return eval
}

func detectDefaultV1CPUMount(readFile ReadFileFunc, relPath string) string {
	sub := normalizeCleanRel(relPath)
	for _, base := range defaultV1CPUMounts {
		for _, dir := range ancestorDirs(base, sub) {
			if _, err := readFile(path.Join(dir, "cpu.cfs_quota_us")); err == nil || (!errors.Is(err, fs.ErrNotExist) && !os.IsNotExist(err)) {
				return base
			}
		}
	}
	return ""
}

func readCPUSetAtDir(readFile ReadFileFunc, dir string, filenames []string) ([]int, string, bool, error) {
	for _, name := range filenames {
		p := path.Join(dir, name)
		raw, found, err := readOptionalTrimmed(readFile, p)
		if err != nil {
			return nil, "", true, fmt.Errorf("%s: %w", p, err)
		}
		if !found {
			continue
		}
		if raw == "" {
			// Empty cpuset file yields no constraint at this filename; check next candidate.
			continue
		}
		cpus, parseErr := ParseCPUSet(raw)
		if parseErr != nil {
			return nil, raw, true, fmt.Errorf("%s: %w", p, parseErr)
		}
		return cpus, raw, true, nil
	}
	return nil, "", false, nil
}

// ParseV2CPUMax parses cgroup v2 `cpu.max` content (`<quota> <period>`).
// Returns (cores, unlimited, err) preserving fractional CPU capacity without rounding up.
func ParseV2CPUMax(raw string) (float64, bool, error) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) != 2 {
		return 0, false, fmt.Errorf("malformed cpu.max %q: expected 2 fields", strings.TrimSpace(raw))
	}
	period, err := ParseV1CPUPeriod(fields[1])
	if err != nil {
		return 0, false, fmt.Errorf("malformed cpu.max %q: %w", strings.TrimSpace(raw), err)
	}
	if fields[0] == "max" {
		return 0, true, nil
	}
	quota, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || quota <= 0 {
		return 0, false, fmt.Errorf("malformed cpu.max quota %q", fields[0])
	}
	return float64(quota) / float64(period), false, nil
}

// ParseV1CPUPeriod validates a positive integer cgroup period value in microseconds.
func ParseV1CPUPeriod(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	period, err := strconv.ParseInt(s, 10, 64)
	if err != nil || period <= 0 {
		return 0, fmt.Errorf("malformed period %q", s)
	}
	return period, nil
}

// ParseV1CPUQuota parses cgroup v1 `cpu.cfs_quota_us` and optional `cpu.cfs_period_us`.
// `-1` indicates unlimited; positive quota requires a valid positive period.
func ParseV1CPUQuota(quotaRaw, periodRaw string, hasPeriod bool) (float64, bool, error) {
	qTrim := strings.TrimSpace(quotaRaw)
	quota, err := strconv.ParseInt(qTrim, 10, 64)
	if err != nil || (quota <= 0 && quota != -1) {
		return 0, false, fmt.Errorf("malformed v1 quota %q", qTrim)
	}

	var period int64
	if hasPeriod {
		period, err = ParseV1CPUPeriod(periodRaw)
		if err != nil {
			return 0, false, err
		}
	}

	if quota == -1 {
		return 0, true, nil
	}
	if !hasPeriod {
		return 0, false, fmt.Errorf("missing v1 cpu.cfs_period_us for finite quota %d", quota)
	}
	return float64(quota) / float64(period), false, nil
}

// ParseCPUSet parses Linux cpuset range expressions such as "0-15", "0-1", "0-3,8,10-11", or "3".
// Returns sorted deduplicated CPU IDs.
func ParseCPUSet(raw string) ([]int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	seen := make(map[int]struct{})
	for _, token := range parts {
		tok := strings.TrimSpace(token)
		if tok == "" {
			return nil, fmt.Errorf("malformed empty token in cpuset %q", trimmed)
		}
		if dashIdx := strings.IndexByte(tok, '-'); dashIdx >= 0 {
			if strings.IndexByte(tok[dashIdx+1:], '-') >= 0 {
				return nil, fmt.Errorf("malformed range %q in cpuset %q", tok, trimmed)
			}
			startStr := strings.TrimSpace(tok[:dashIdx])
			endStr := strings.TrimSpace(tok[dashIdx+1:])
			start, err1 := strconv.Atoi(startStr)
			end, err2 := strconv.Atoi(endStr)
			if err1 != nil || err2 != nil || start < 0 || end < start || end > maxCPUIDSupported {
				return nil, fmt.Errorf("malformed range %q in cpuset %q", tok, trimmed)
			}
			for id := start; id <= end; id++ {
				seen[id] = struct{}{}
			}
		} else {
			id, err := strconv.Atoi(tok)
			if err != nil || id < 0 || id > maxCPUIDSupported {
				return nil, fmt.Errorf("malformed CPU ID %q in cpuset %q", tok, trimmed)
			}
			seen[id] = struct{}{}
		}
	}

	out := make([]int, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Ints(out)
	return out, nil
}

func formatCPUSet(cpus []int) string {
	if len(cpus) == 0 {
		return ""
	}
	var b strings.Builder
	start := cpus[0]
	prev := cpus[0]
	flush := func(s, e int) {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		if s == e {
			b.WriteString(strconv.Itoa(s))
		} else {
			b.WriteString(strconv.Itoa(s))
			b.WriteByte('-')
			b.WriteString(strconv.Itoa(e))
		}
	}
	for _, id := range cpus[1:] {
		if id == prev+1 {
			prev = id
			continue
		}
		flush(start, prev)
		start = id
		prev = id
	}
	flush(start, prev)
	return b.String()
}

type procCgroupPaths struct {
	v2RelPath       string
	v1CPURelPath    string
	v1CPUSetRelPath string
	hasV1CPU        bool
	hasV1CPUSet     bool
}

func parseProcCgroupPaths(raw string, found bool) procCgroupPaths {
	paths := procCgroupPaths{
		v2RelPath:       "/",
		v1CPURelPath:    "/",
		v1CPUSetRelPath: "/",
	}
	if !found || raw == "" {
		return paths
	}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// Format: <hierarchy-ID>:<controller-list>:<cgroup-path>
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		hierID := parts[0]
		controllers := parts[1]
		rel := normalizeCleanRel(parts[2])
		if hierID == "0" && controllers == "" {
			paths.v2RelPath = rel
			continue
		}
		for _, ctrl := range strings.Split(controllers, ",") {
			switch strings.TrimSpace(ctrl) {
			case "cpu":
				paths.v1CPURelPath = rel
				paths.hasV1CPU = true
			case "cpuset":
				paths.v1CPUSetRelPath = rel
				paths.hasV1CPUSet = true
			}
		}
	}
	return paths
}

type cgroupMount struct {
	mountRoot  string
	mountPoint string
}

type mountinfoMap struct {
	v2Mount       cgroupMount
	v1CPUMount    cgroupMount
	v1CPUSetMount cgroupMount
}

func parseMountinfo(raw string, found bool) mountinfoMap {
	var m mountinfoMap
	if !found || raw == "" {
		return m
	}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		sep := -1
		for i, f := range fields {
			if f == "-" {
				sep = i
				break
			}
		}
		if sep < 5 || sep+3 >= len(fields) {
			continue
		}
		mountRoot := normalizeCleanRel(unescapeMountField(fields[3]))
		mountPoint := path.Clean(unescapeMountField(fields[4]))
		fsType := fields[sep+1]
		superOpts := strings.Split(fields[sep+3], ",")

		switch fsType {
		case "cgroup2":
			// Prefer standard /sys/fs/cgroup mount over auxiliary bind/systemd mounts.
			if m.v2Mount.mountPoint == "" || mountPoint == defaultV2Mount {
				m.v2Mount = cgroupMount{mountRoot: mountRoot, mountPoint: mountPoint}
			}
		case "cgroup":
			for _, opt := range superOpts {
				switch strings.TrimSpace(opt) {
				case "cpu":
					if m.v1CPUMount.mountPoint == "" || strings.HasPrefix(mountPoint, "/sys/fs/cgroup/") {
						m.v1CPUMount = cgroupMount{mountRoot: mountRoot, mountPoint: mountPoint}
					}
				case "cpuset":
					if m.v1CPUSetMount.mountPoint == "" || strings.HasPrefix(mountPoint, "/sys/fs/cgroup/") {
						m.v1CPUSetMount = cgroupMount{mountRoot: mountRoot, mountPoint: mountPoint}
					}
				}
			}
		}
	}
	return m
}

func unescapeMountField(s string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(s)
}

func resolveMountSubpath(mountRoot, procRel string) string {
	mr := normalizeCleanRel(mountRoot)
	pr := normalizeCleanRel(procRel)
	if mr == "/" {
		return pr
	}
	if pr == mr || pr == "/" {
		return "/"
	}
	if strings.HasPrefix(pr, mr+"/") {
		return normalizeCleanRel(strings.TrimPrefix(pr, mr))
	}
	return pr
}

func normalizeCleanRel(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "." {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return path.Clean(p)
}

func ancestorDirs(mountPoint, subPath string) []string {
	mp := path.Clean(mountPoint)
	if mp == "." || mp == "" {
		mp = "/"
	}
	sub := normalizeCleanRel(subPath)
	dirs := []string{mp}
	if sub == "/" {
		return dirs
	}
	trimmed := strings.TrimPrefix(sub, "/")
	cur := mp
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." {
			continue
		}
		cur = path.Join(cur, seg)
		dirs = append(dirs, cur)
	}
	return dirs
}

func intersectSortedInts(a, b []int) []int {
	out := make([]int, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] == b[j] {
			out = append(out, a[i])
			i++
			j++
		} else if a[i] < b[j] {
			i++
		} else {
			j++
		}
	}
	return out
}

func readOptionalTrimmed(readFile ReadFileFunc, filePath string) (string, bool, error) {
	b, err := readFile(filePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	return strings.TrimSpace(string(b)), true, nil
}
