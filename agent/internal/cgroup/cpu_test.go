package cgroup

import (
	"errors"
	"io/fs"
	"math"
	"strings"
	"testing"
)

type fakeFS map[string]string

func (f fakeFS) read(p string) ([]byte, error) {
	v, ok := f[p]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return []byte(v), nil
}

func approxEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestResolveEffectiveCPUs_RequiredScenarios(t *testing.T) {
	tests := []struct {
		name            string
		files           fakeFS
		fallbackCPUs    int
		wantCores       float64
		wantErr         bool
		wantUnlimited   bool
		wantUsedFallbck bool
		wantVersion     string
	}{
		{
			name: "1. cgroup v2 quota 2 CPUs with cpuset 0-15",
			files: fakeFS{
				"/proc/self/cgroup":                    "0::/\n",
				"/sys/fs/cgroup/cpu.max":               "200000 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective": "0-15\n",
			},
			fallbackCPUs: 16,
			wantCores:    2.0,
			wantVersion:  "v2",
		},
		{
			name: "2. cgroup v2 quota 2 CPUs with cpuset 0-1",
			files: fakeFS{
				"/proc/self/cgroup":                    "0::/\n",
				"/sys/fs/cgroup/cpu.max":               "200000 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective": "0-1\n",
			},
			fallbackCPUs: 16,
			wantCores:    2.0,
			wantVersion:  "v2",
		},
		{
			name: "3. cgroup v2 fractional quota 1.5 CPUs preserved without rounding",
			files: fakeFS{
				"/proc/self/cgroup":                    "0::/\n",
				"/sys/fs/cgroup/cpu.max":               "150000 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective": "0-15\n",
			},
			fallbackCPUs: 16,
			wantCores:    1.5,
			wantVersion:  "v2",
		},
		{
			name: "4. cgroup v2 unlimited quota with four-CPU effective cpuset",
			files: fakeFS{
				"/proc/self/cgroup":                    "0::/\n",
				"/sys/fs/cgroup/cpu.max":               "max 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective": "0-3\n",
			},
			fallbackCPUs:  16,
			wantCores:     4.0,
			wantUnlimited: true,
			wantVersion:   "v2",
		},
		{
			name: "5. cgroup v1 finite fractional quota",
			files: fakeFS{
				"/proc/self/cgroup":                                      "4:cpu,cpuacct:/container\n3:cpuset:/container\n",
				"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us":            "-1\n",
				"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us":           "100000\n",
				"/sys/fs/cgroup/cpu,cpuacct/container/cpu.cfs_quota_us":  "250000\n",
				"/sys/fs/cgroup/cpu,cpuacct/container/cpu.cfs_period_us": "100000\n",
				"/sys/fs/cgroup/cpuset/container/cpuset.cpus":            "0-7\n",
			},
			fallbackCPUs: 16,
			wantCores:    2.5,
			wantVersion:  "v1",
		},
		{
			name: "6. cgroup v1 unlimited quota",
			files: fakeFS{
				"/proc/self/cgroup":                            "4:cpu,cpuacct:/\n",
				"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us":  "-1\n",
				"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us": "100000\n",
			},
			fallbackCPUs:    8,
			wantCores:       8.0,
			wantUnlimited:   true,
			wantUsedFallbck: true,
			wantVersion:     "v1",
		},
		{
			name: "7. multiple cpuset ranges with unlimited quota",
			files: fakeFS{
				"/proc/self/cgroup":                    "0::/\n",
				"/sys/fs/cgroup/cpu.max":               "max 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective": "0-3,8,10-11\n",
			},
			fallbackCPUs:  16,
			wantCores:     7.0,
			wantUnlimited: true,
			wantVersion:   "v2",
		},
		{
			name: "8a. malformed v2 cpu.max quota not treated as unlimited",
			files: fakeFS{
				"/proc/self/cgroup":      "0::/\n",
				"/sys/fs/cgroup/cpu.max": "corrupt 100000\n",
			},
			fallbackCPUs:    16,
			wantCores:       16.0,
			wantErr:         true,
			wantUnlimited:   false,
			wantUsedFallbck: true,
			wantVersion:     "v2",
		},
		{
			name: "8b. malformed v2 zero period not treated as unlimited",
			files: fakeFS{
				"/proc/self/cgroup":      "0::/\n",
				"/sys/fs/cgroup/cpu.max": "200000 0\n",
			},
			fallbackCPUs:    12,
			wantCores:       12.0,
			wantErr:         true,
			wantUnlimited:   false,
			wantUsedFallbck: true,
			wantVersion:     "v2",
		},
		{
			name: "8c. malformed v1 negative non-unlimited quota",
			files: fakeFS{
				"/proc/self/cgroup":                        "4:cpu:/app\n",
				"/sys/fs/cgroup/cpu/app/cpu.cfs_quota_us":  "-2\n",
				"/sys/fs/cgroup/cpu/app/cpu.cfs_period_us": "100000\n",
			},
			fallbackCPUs:    8,
			wantCores:       8.0,
			wantErr:         true,
			wantUnlimited:   false,
			wantUsedFallbck: true,
			wantVersion:     "v1",
		},
		{
			name:            "9 & 12. missing cgroup files uses safe fallback",
			files:           fakeFS{},
			fallbackCPUs:    6,
			wantCores:       6.0,
			wantErr:         false,
			wantUsedFallbck: true,
			wantVersion:     "none",
		},
		{
			name: "10. parent cgroup quota more restrictive than child quota",
			files: fakeFS{
				"/proc/self/cgroup":                                 "0::/system.slice/agent.service\n",
				"/sys/fs/cgroup/cpu.max":                            "max 100000\n",
				"/sys/fs/cgroup/system.slice/cpu.max":               "150000 100000\n",
				"/sys/fs/cgroup/system.slice/agent.service/cpu.max": "400000 100000\n",
				"/sys/fs/cgroup/cpuset.cpus.effective":              "0-15\n",
			},
			fallbackCPUs: 16,
			wantCores:    1.5,
			wantVersion:  "v2",
		},
		{
			name: "11. parent cpuset constraints intersect and restrict child",
			files: fakeFS{
				"/proc/self/cgroup":                                 "0::/parent/child\n",
				"/sys/fs/cgroup/cpu.max":                            "max 100000\n",
				"/sys/fs/cgroup/parent/cpuset.cpus.effective":       "0-3\n",
				"/sys/fs/cgroup/parent/child/cpuset.cpus.effective": "2-5\n", // intersection is {2,3} = 2 CPUs
			},
			fallbackCPUs:  16,
			wantCores:     2.0,
			wantUnlimited: true,
			wantVersion:   "v2",
		},
		{
			name:            "12b. zero fallback safety floor returns 1 core",
			files:           fakeFS{},
			fallbackCPUs:    0,
			wantCores:       1.0,
			wantUsedFallbck: true,
			wantVersion:     "none",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := ResolveEffectiveCPUs(ResolveOptions{
				ReadFile:     tc.files.read,
				FallbackCPUs: tc.fallbackCPUs,
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("ResolveEffectiveCPUs() err = %v, wantErr %v (res=%+v)", err, tc.wantErr, res)
			}
			if !approxEqual(res.Cores, tc.wantCores, 1e-6) {
				t.Fatalf("ResolveEffectiveCPUs() Cores = %v, want %v (res=%+v)", res.Cores, tc.wantCores, res)
			}
			if res.QuotaUnlimited != tc.wantUnlimited {
				t.Fatalf("QuotaUnlimited = %v, want %v (res=%+v)", res.QuotaUnlimited, tc.wantUnlimited, res)
			}
			if res.UsedFallback != tc.wantUsedFallbck {
				t.Fatalf("UsedFallback = %v, want %v (res=%+v)", res.UsedFallback, tc.wantUsedFallbck, res)
			}
			if res.CgroupVersion != tc.wantVersion {
				t.Fatalf("CgroupVersion = %q, want %q", res.CgroupVersion, tc.wantVersion)
			}
		})
	}
}

func TestResolveEffectiveCPUs_BindMountSubtreeAndHybridAndReadErrors(t *testing.T) {
	// 1. Mountinfo bind-mounted cgroup2 subtree (/docker/abc mounted at /sys/fs/cgroup)
	bindFS := fakeFS{
		"/proc/self/cgroup":                    "0::/docker/abc/sub\n",
		"/proc/self/mountinfo":                 "29 24 0:26 /docker/abc /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw\n",
		"/sys/fs/cgroup/cpu.max":               "200000 100000\n",
		"/sys/fs/cgroup/sub/cpu.max":           "125000 100000\n",
		"/sys/fs/cgroup/cpuset.cpus.effective": "0-7\n",
	}
	res, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: bindFS.read, FallbackCPUs: 16})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !approxEqual(res.Cores, 1.25, 1e-6) {
		t.Fatalf("expected 1.25 cores from bind-mounted subtree, got %v (%+v)", res.Cores, res)
	}

	// 2. Hybrid cgroup: v2 mounted at /sys/fs/cgroup/unified without cpu.max, v1 cpu holds finite quota
	hybridFS := fakeFS{
		"/proc/self/cgroup": "6:cpu,cpuacct:/workload\n4:cpuset:/workload\n0::/system.slice/foo\n",
		"/proc/self/mountinfo": strings.Join([]string{
			"30 24 0:26 / /sys/fs/cgroup/unified rw - cgroup2 cgroup2 rw",
			"31 24 0:27 / /sys/fs/cgroup/cpu,cpuacct rw - cgroup cgroup rw,cpu,cpuacct",
			"32 24 0:28 / /sys/fs/cgroup/cpuset rw - cgroup cgroup rw,cpuset",
		}, "\n"),
		"/sys/fs/cgroup/cpu,cpuacct/workload/cpu.cfs_quota_us":  "150000\n",
		"/sys/fs/cgroup/cpu,cpuacct/workload/cpu.cfs_period_us": "100000\n",
		"/sys/fs/cgroup/cpuset/workload/cpuset.effective_cpus":  "0-3\n",
	}
	res, err = ResolveEffectiveCPUs(ResolveOptions{ReadFile: hybridFS.read, FallbackCPUs: 16})
	if err != nil {
		t.Fatalf("unexpected hybrid error: %v", err)
	}
	if res.CgroupVersion != "v1" || !approxEqual(res.Cores, 1.5, 1e-6) {
		t.Fatalf("expected hybrid v1 1.5 cores, got %+v", res)
	}

	// 3. Parent quota valid (2.0), child cpu.max malformed -> preserve parent 2.0 AND report error
	partialMalformed := fakeFS{
		"/proc/self/cgroup":                    "0::/slice/app\n",
		"/sys/fs/cgroup/slice/cpu.max":         "200000 100000\n",
		"/sys/fs/cgroup/slice/app/cpu.max":     "invalid 100000\n",
		"/sys/fs/cgroup/cpuset.cpus.effective": "0-15\n",
	}
	res, err = ResolveEffectiveCPUs(ResolveOptions{ReadFile: partialMalformed.read, FallbackCPUs: 16})
	if err == nil {
		t.Fatal("expected error reporting malformed child cpu.max")
	}
	if !approxEqual(res.Cores, 2.0, 1e-6) {
		t.Fatalf("expected valid tighter parent quota 2.0 preserved over malformed child, got %v", res.Cores)
	}

	// 4. Non-ENOENT filesystem error reported
	ioErr := errors.New("EIO")
	_, err = ResolveEffectiveCPUs(ResolveOptions{
		ReadFile: func(p string) ([]byte, error) {
			if p == "/sys/fs/cgroup/cpu.max" {
				return nil, ioErr
			}
			return nil, fs.ErrNotExist
		},
		FallbackCPUs: 4,
	})
	if err == nil {
		t.Fatal("expected non-ENOENT error to be reported")
	}
}

func TestParseCPUSet_CasesAndMalformed(t *testing.T) {
	valid := []struct {
		raw  string
		want []int
	}{
		{"0", []int{0}},
		{"3", []int{3}},
		{"0-1", []int{0, 1}},
		{"0-3,8,10-11", []int{0, 1, 2, 3, 8, 10, 11}},
		{"0-3,2-4", []int{0, 1, 2, 3, 4}},
		{"", nil},
	}
	for _, tc := range valid {
		got, err := ParseCPUSet(tc.raw)
		if err != nil {
			t.Fatalf("ParseCPUSet(%q) unexpected err: %v", tc.raw, err)
		}
		if len(got) != len(tc.want) {
			t.Fatalf("ParseCPUSet(%q) = %v, want %v", tc.raw, got, tc.want)
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Fatalf("ParseCPUSet(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		}
	}

	malformed := []string{
		"-1",
		"5-2",
		"0-",
		"-3",
		"0,",
		",1",
		"0--3",
		"1-2-3",
		"abc",
		"0,bad,2",
		"0-99999999",
	}
	for _, raw := range malformed {
		if _, err := ParseCPUSet(raw); err == nil {
			t.Fatalf("ParseCPUSet(%q) expected error, got nil", raw)
		}
	}
}

func TestResolveEffectiveCPUs_PermissionsPartialEmptyAndExtremeCases(t *testing.T) {
	// 1. Permission-denied v2 cpu.max + unlimited? No -> never treats as unlimited; reports error & unknown without GOMAXPROCS
	_, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile: func(p string) ([]byte, error) {
			if p == "/proc/self/cgroup" {
				return []byte("0::/\n"), nil
			}
			if p == "/sys/fs/cgroup/cpu.max" {
				return nil, fs.ErrPermission
			}
			return nil, fs.ErrNotExist
		},
		FallbackCPUs: 16,
	})
	if err == nil {
		t.Fatal("expected permission error on unreadable cpu.max")
	}

	// 2. Permission-denied v1 cpu.cfs_quota_us WITHOUT mountinfo still detected & reported
	resV1Perm, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile: func(p string) ([]byte, error) {
			if p == "/proc/self/cgroup" {
				return []byte("4:cpu:/app\n"), nil
			}
			if p == "/sys/fs/cgroup/cpu/app/cpu.cfs_quota_us" {
				return nil, fs.ErrPermission
			}
			return nil, fs.ErrNotExist
		},
		FallbackCPUs: 16,
		GOMAXPROCS:   2,
	})
	if err == nil {
		t.Fatal("expected permission error on v1 cfs_quota_us")
	}
	if resV1Perm.Confidence != CapacityEstimated || resV1Perm.Cores != 2.0 {
		t.Fatalf("expected estimated 2.0 cores via runtime GOMAXPROCS on v1 permission error, got %+v", resV1Perm)
	}

	// 3. Partially readable ancestor: parent cpu.max EACCES + child "max 100000" + cpuset "0-15" + runtime GOMAXPROCS=2
	// Must NOT claim CapacityKnown or blindly return 16.0 cores!
	resPartialParentErr, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile: func(p string) ([]byte, error) {
			switch p {
			case "/proc/self/cgroup":
				return []byte("0::/slice/app\n"), nil
			case "/sys/fs/cgroup/slice/cpu.max":
				return nil, fs.ErrPermission
			case "/sys/fs/cgroup/slice/app/cpu.max":
				return []byte("max 100000\n"), nil
			case "/sys/fs/cgroup/cpuset.cpus.effective":
				return []byte("0-15\n"), nil
			default:
				return nil, fs.ErrNotExist
			}
		},
		FallbackCPUs: 16,
		GOMAXPROCS:   2,
	})
	if err == nil {
		t.Fatal("expected error for permission-denied ancestor cpu.max")
	}
	if resPartialParentErr.Confidence != CapacityEstimated || resPartialParentErr.Cores != 2.0 || resPartialParentErr.QuotaUnlimited {
		t.Fatalf("expected conservative estimated 2.0 with QuotaUnlimited=false, got %+v", resPartialParentErr)
	}

	// 4. Partially readable ancestor: parent cpu.max = 1.5 cores readable, child cpu.max EACCES -> retain tighter 1.5 parent bound as estimated
	resPartialChildErr, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile: func(p string) ([]byte, error) {
			switch p {
			case "/proc/self/cgroup":
				return []byte("0::/slice/app\n"), nil
			case "/sys/fs/cgroup/slice/cpu.max":
				return []byte("150000 100000\n"), nil
			case "/sys/fs/cgroup/slice/app/cpu.max":
				return nil, fs.ErrPermission
			case "/sys/fs/cgroup/cpuset.cpus.effective":
				return []byte("0-15\n"), nil
			default:
				return nil, fs.ErrNotExist
			}
		},
		FallbackCPUs: 16,
		GOMAXPROCS:   2,
	})
	if err == nil {
		t.Fatal("expected error for unreadable child cpu.max")
	}
	if !approxEqual(resPartialChildErr.Cores, 1.5, 1e-6) || resPartialChildErr.Confidence != CapacityEstimated {
		t.Fatalf("expected estimated 1.5 cores from readable parent quota, got %+v", resPartialChildErr)
	}

	// 5. Empty child cpuset inherits parent cpuset & intersects ancestors cleanly
	inheritedFS := fakeFS{
		"/proc/self/cgroup":                                 "0::/parent/child\n",
		"/sys/fs/cgroup/cpu.max":                            "max 100000\n",
		"/sys/fs/cgroup/parent/cpuset.cpus.effective":       "0-3\n",
		"/sys/fs/cgroup/parent/child/cpuset.cpus.effective": "\n",
	}
	resInh, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: inheritedFS.read, FallbackCPUs: 16})
	if err != nil {
		t.Fatalf("unexpected error on empty inherited cpuset: %v", err)
	}
	if resInh.Cores != 4.0 || resInh.CPUSetEffective != "0-3" || resInh.Confidence != CapacityKnown {
		t.Fatalf("expected inherited 0-3 (4.0 known), got %+v", resInh)
	}

	// 6. Cpuset-only without any readable CPU quota file must be marked CapacityUnknown (not known unlimited)
	cpusetOnlyFS := fakeFS{
		"/proc/self/cgroup":                    "0::/\n",
		"/sys/fs/cgroup/cpuset.cpus.effective": "0-7\n",
	}
	resSetOnly, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: cpusetOnlyFS.read, FallbackCPUs: 16})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resSetOnly.Cores != 8.0 || resSetOnly.Confidence != CapacityUnknown {
		t.Fatalf("expected 8.0 CapacityUnknown without quota confirmation, got %+v", resSetOnly)
	}

	// 7. Hybrid v2 cpuset + v1 finite quota
	hybridMixedFS := fakeFS{
		"/proc/self/cgroup":                                "4:cpu,cpuacct:/app\n0::/app\n",
		"/sys/fs/cgroup/app/cpuset.cpus.effective":         "0-7\n",
		"/sys/fs/cgroup/cpu,cpuacct/app/cpu.cfs_quota_us":  "150000\n",
		"/sys/fs/cgroup/cpu,cpuacct/app/cpu.cfs_period_us": "100000\n",
	}
	resHyb, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: hybridMixedFS.read, FallbackCPUs: 16})
	if err != nil {
		t.Fatalf("unexpected hybrid error: %v", err)
	}
	if resHyb.CgroupVersion != "hybrid" || !approxEqual(resHyb.Cores, 1.5, 1e-6) || resHyb.Confidence != CapacityKnown {
		t.Fatalf("expected hybrid 1.5 CapacityKnown, got %+v", resHyb)
	}

	// 8. Extreme valid quotas: tiny (0.001), non-100ms period (1.5), and huge bounded by cpuset/affinity
	tinyFS := fakeFS{
		"/proc/self/cgroup":      "0::/\n",
		"/sys/fs/cgroup/cpu.max": "1000 1000000\n",
	}
	resTiny, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: tinyFS.read, FallbackCPUs: 16})
	if err != nil || !approxEqual(resTiny.Cores, 0.001, 1e-9) || resTiny.Confidence != CapacityKnown {
		t.Fatalf("expected tiny valid 0.001 cores, got %+v (err=%v)", resTiny, err)
	}

	nonStdPeriodFS := fakeFS{
		"/proc/self/cgroup":      "0::/\n",
		"/sys/fs/cgroup/cpu.max": "7500 5000\n",
	}
	resNonStd, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: nonStdPeriodFS.read, FallbackCPUs: 16})
	if err != nil || !approxEqual(resNonStd.Cores, 1.5, 1e-6) {
		t.Fatalf("expected 1.5 cores from non-100ms period, got %+v (err=%v)", resNonStd, err)
	}

	hugeQuotaFS := fakeFS{
		"/proc/self/cgroup":                    "0::/\n",
		"/sys/fs/cgroup/cpu.max":               "9223372036854775807 100000\n",
		"/sys/fs/cgroup/cpuset.cpus.effective": "0-7\n",
	}
	resHuge, err := ResolveEffectiveCPUs(ResolveOptions{ReadFile: hugeQuotaFS.read, FallbackCPUs: 16})
	if err != nil || resHuge.Cores != 8.0 || resHuge.Confidence != CapacityKnown {
		t.Fatalf("expected huge valid quota bounded by 8-core cpuset, got %+v (err=%v)", resHuge, err)
	}
}

func TestResolveEffectiveCPUs_FallbackConfidenceAndGOMAXPROCS(t *testing.T) {
	// 1. Missing cgroups + Go runtime container GOMAXPROCS=2 on 16-CPU host -> Estimated 2.0 (avoids 8x skew!)
	resEst, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:     fakeFS{}.read,
		FallbackCPUs: 16,
		GOMAXPROCS:   2,
	})
	if err != nil {
		t.Fatalf("missing cgroups should not return fatal error: %v", err)
	}
	if resEst.Cores != 2.0 || resEst.Confidence != CapacityEstimated || !resEst.UsedFallback || resEst.Source != "gomaxprocs_runtime_estimated_fallback" {
		t.Fatalf("expected runtime GOMAXPROCS estimated 2.0, got %+v", resEst)
	}

	// 2. Missing cgroups + explicit GOMAXPROCS=2 override -> Estimated 2.0 (explicitly classified override, not known)
	resEnv, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:         fakeFS{}.read,
		FallbackCPUs:     16,
		GOMAXPROCS:       2,
		GOMAXPROCSEnv:    "2",
		HasGOMAXPROCSEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resEnv.Cores != 2.0 || resEnv.Confidence != CapacityEstimated || resEnv.Source != "gomaxprocs_override_estimated_fallback" {
		t.Fatalf("expected override estimated 2.0, got %+v", resEnv)
	}

	// 3. Oversized explicit GOMAXPROCS=64 > FallbackCPUs=16 -> ignored, returns Unknown 16.0
	resOver, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:         fakeFS{}.read,
		FallbackCPUs:     16,
		GOMAXPROCS:       64,
		GOMAXPROCSEnv:    "64",
		HasGOMAXPROCSEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resOver.Cores != 16.0 || resOver.Confidence != CapacityUnknown || resOver.Source != "runtime_num_cpu_fallback" {
		t.Fatalf("expected oversized GOMAXPROCS ignored with Unknown 16.0, got %+v", resOver)
	}

	// 4. Invalid GOMAXPROCS="abc" -> ignored cleanly
	resBadEnv, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:         fakeFS{}.read,
		FallbackCPUs:     16,
		GOMAXPROCS:       16,
		GOMAXPROCSEnv:    "abc",
		HasGOMAXPROCSEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resBadEnv.Cores != 16.0 || resBadEnv.Confidence != CapacityUnknown {
		t.Fatalf("expected Unknown 16.0 for invalid GOMAXPROCS env, got %+v", resBadEnv)
	}

	// 5. Known cgroup unlimited + cpuset 0-7 MUST NOT be overridden by explicit GOMAXPROCS=1
	knownFS := fakeFS{
		"/proc/self/cgroup":                    "0::/\n",
		"/sys/fs/cgroup/cpu.max":               "max 100000\n",
		"/sys/fs/cgroup/cpuset.cpus.effective": "0-7\n",
	}
	resKnown, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:         knownFS.read,
		FallbackCPUs:     16,
		GOMAXPROCS:       1,
		GOMAXPROCSEnv:    "1",
		HasGOMAXPROCSEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resKnown.Cores != 8.0 || resKnown.Confidence != CapacityKnown {
		t.Fatalf("expected Known 8.0 unaffected by GOMAXPROCS=1 override, got %+v", resKnown)
	}
}

func TestResolveEffectiveCPUs_GOMAXPROCSProvenanceNotOverclaimed(t *testing.T) {
	res, err := ResolveEffectiveCPUs(ResolveOptions{
		ReadFile:     fakeFS{}.read,
		FallbackCPUs: 16,
		GOMAXPROCS:   2,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Confidence != CapacityEstimated || res.Cores != 2.0 {
		t.Fatalf("expected CapacityEstimated with 2.0 cores, got %+v", res)
	}
	if strings.Contains(strings.ToLower(res.EstimateReason), "container limit estimate") {
		t.Fatalf("EstimateReason must not claim unverified container cgroup provenance: %q", res.EstimateReason)
	}
	if !strings.Contains(res.EstimateReason, "origin unverified") {
		t.Fatalf("expected EstimateReason to explicitly mark unverified origin, got %q", res.EstimateReason)
	}
}
