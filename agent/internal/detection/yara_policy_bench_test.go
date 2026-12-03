//go:build cgo

package detection

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	yara_x "github.com/VirusTotal/yara-x/go"
	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type consolidatedRuleMeta struct {
	id       string
	version  string
	severity string
	reason   string
}

type consolidatedBundle struct {
	rules    *yara_x.Rules
	metaByID map[string]consolidatedRuleMeta
	warnings []string
}

func compileConsolidatedBundle(entries []struct {
	meta consolidatedRuleMeta
	src  string
}) (*consolidatedBundle, error) {
	compiler, err := yara_x.NewCompiler(
		yara_x.EnableIncludes(false),
		yara_x.ErrorOnSlowPattern(true),
		yara_x.ErrorOnSlowLoop(true),
	)
	if err != nil {
		return nil, err
	}
	defer compiler.Destroy()

	bundle := &consolidatedBundle{
		metaByID: make(map[string]consolidatedRuleMeta, len(entries)),
	}
	for _, entry := range entries {
		compiler.NewNamespace(entry.meta.id)
		if addErr := compiler.AddSource(entry.src, yara_x.WithOrigin(entry.meta.id+".yar")); addErr != nil {
			bundle.warnings = append(bundle.warnings, fmt.Sprintf("isolated compile failure in %s: %v", entry.meta.id, addErr))
			continue
		}
		bundle.metaByID[entry.meta.id] = entry.meta
	}
	bundle.rules = compiler.Build()
	return bundle, nil
}

// TestExperiment_YaraXConsolidatedBundle_AttributionAndIsolation validates Section 3C
// feasibility invariants without modifying production YaraRule or LoadDynamicRules.
func TestExperiment_YaraXConsolidatedBundle_AttributionAndIsolation(t *testing.T) {
	type entrySpec struct {
		meta consolidatedRuleMeta
		src  string
	}
	var specs []struct {
		meta consolidatedRuleMeta
		src  string
	}

	for i := 0; i < 62; i++ {
		id := fmt.Sprintf("YARA-BUNDLE-%02d", i)
		specs = append(specs, entrySpec{
			meta: consolidatedRuleMeta{
				id:       id,
				version:  "1.0",
				severity: "CRITICAL",
				reason:   fmt.Sprintf("Bundle rule %02d", i),
			},
			src: fmt.Sprintf(`rule common_rule_name { strings: $a = "PAYLOAD_MARKER_%02d" condition: $a }`, i),
		})
	}
	// Inject 1 syntax-invalid rule and 1 slow-pattern rule to prove per-rule compile isolation
	specs = append(specs, entrySpec{
		meta: consolidatedRuleMeta{id: "YARA-BROKEN-SYNTAX", version: "1.0", severity: "CRITICAL"},
		src:  `rule broken_rule { strings: $bad = "unterminated condition: true }`,
	})
	specs = append(specs, entrySpec{
		meta: consolidatedRuleMeta{id: "YARA-SLOW-PATTERN", version: "1.0", severity: "CRITICAL"},
		src:  `rule slow_regex { strings: $a = /a.*/ condition: $a }`,
	})

	bundle, err := compileConsolidatedBundle(specs)
	if err != nil {
		t.Fatalf("compileConsolidatedBundle failed unexpectedly: %v", err)
	}
	defer bundle.rules.Destroy()

	// Both broken syntax and slow pattern must be isolated as warnings while 62 valid rules compile
	if len(bundle.warnings) != 2 {
		t.Fatalf("expected 2 isolated compile warnings, got %d (%v)", len(bundle.warnings), bundle.warnings)
	}
	if bundle.rules.Count() != 62 {
		t.Fatalf("expected 62 valid compiled rules in consolidated bundle despite broken/slow rules, got %d", bundle.rules.Count())
	}

	// Verify per-rule namespace attribution even when all rules share "rule common_rule_name"
	payload := []byte("prefix PAYLOAD_MARKER_05 middle PAYLOAD_MARKER_42 suffix")
	scanner := yara_x.NewScanner(bundle.rules)
	defer scanner.Destroy()
	scanner.SetTimeout(PerRuleScanTimeout)

	matches, err := scanner.Scan(payload)
	if err != nil {
		t.Fatalf("consolidated scan failed: %v", err)
	}

	gotIDs := make(map[string]bool)
	for _, mr := range matches.MatchingRules() {
		ns := mr.Namespace()
		meta, ok := bundle.metaByID[ns]
		if !ok {
			t.Fatalf("matched unknown namespace %q", ns)
		}
		if mr.Identifier() != "common_rule_name" {
			t.Fatalf("expected identifier common_rule_name, got %s", mr.Identifier())
		}
		gotIDs[meta.id] = true
	}
	if len(gotIDs) != 2 || !gotIDs["YARA-BUNDLE-05"] || !gotIDs["YARA-BUNDLE-42"] {
		t.Fatalf("expected exact attribution to YARA-BUNDLE-05 and YARA-BUNDLE-42, got %v", gotIDs)
	}
}

// TestExperiment_YaraXConventionalVsConsolidated_Readiness compares conventional (per-rule)
// vs consolidated (single-bundle) YARA-X execution on identical inputs across invalid rules,
// duplicate rule names, manifest/version attribution, and pathological runtime timeouts.
func TestExperiment_YaraXConventionalVsConsolidated_Readiness(t *testing.T) {
	// Identical rule inputs with:
	// - Valid rule 1
	// - Duplicate YARA identifier ("rule duplicate_rule_id") under distinct manifest IDs
	// - Invalid syntax rule
	// - Slow pattern rule rejected by ErrorOnSlowPattern(true)
	// - Valid rule 2
	type ruleInput struct {
		id      string
		version string
		src     string
	}
	inputs := []ruleInput{
		{id: "EXT-VALID-BEFORE", version: "1.2.0", src: `rule duplicate_rule_id { strings: $m = "MARKER_BEFORE" condition: $m }`},
		{id: "EXT-INVALID-SYNTAX", version: "1.0.0", src: `rule bad { strings: $x = "unclosed condition: true }`},
		{id: "EXT-SLOW-COMPILE", version: "1.0.0", src: `rule slow_c { strings: $r = /a.*/ condition: $r }`},
		{id: "EXT-VALID-AFTER", version: "2.3.4", src: `rule duplicate_rule_id { strings: $m = "MARKER_AFTER" condition: $m }`},
	}

	// --- Part 1: Compile Isolation, Duplicate Names, Versioning & Attribution ---
	var convRules []Rule
	var convWarnings []string
	for _, in := range inputs {
		r, err := NewYaraRule(in.id, in.version, "CRITICAL", 99.0, "test reason", nil, nil, in.src)
		if err != nil {
			convWarnings = append(convWarnings, err.Error())
			continue
		}
		convRules = append(convRules, r)
	}

	var specs []struct {
		meta consolidatedRuleMeta
		src  string
	}
	for _, in := range inputs {
		specs = append(specs, struct {
			meta consolidatedRuleMeta
			src  string
		}{
			meta: consolidatedRuleMeta{id: in.id, version: in.version, severity: "CRITICAL", reason: "test reason"},
			src:  in.src,
		})
	}
	bundle, err := compileConsolidatedBundle(specs)
	if err != nil {
		t.Fatalf("compileConsolidatedBundle failed: %v", err)
	}
	defer bundle.rules.Destroy()

	if len(convRules) != 2 || len(convWarnings) != 2 {
		t.Fatalf("conventional expected 2 compiled / 2 warnings, got rules=%d warn=%d", len(convRules), len(convWarnings))
	}
	if bundle.rules.Count() != 2 || len(bundle.warnings) != 2 {
		t.Fatalf("consolidated expected 2 compiled / 2 warnings, got rules=%d warn=%d", bundle.rules.Count(), len(bundle.warnings))
	}

	artPath := filepath.Join(t.TempDir(), "readiness_probe.bin")
	if err := os.WriteFile(artPath, []byte("header MARKER_BEFORE middle MARKER_AFTER footer"), 0600); err != nil {
		t.Fatal(err)
	}

	convStore := &mockStorage{}
	convEng := NewEngine(convStore, convRules)
	ev := makeTestEvent("readiness-cmp-01")
	ev.Metadata = map[string]interface{}{"file_path": artPath}
	convRes := convEng.Evaluate(context.Background(), ev)
	if convRes == nil || convRes.Status != StatusCompleteWithFindings || convRes.FindingsCount != 2 {
		t.Fatalf("conventional mismatch: %+v", convRes)
	}

	rawArt, err := os.ReadFile(artPath)
	if err != nil {
		t.Fatal(err)
	}
	bScanner := yara_x.NewScanner(bundle.rules)
	bScanner.SetTimeout(PerRuleScanTimeout)
	bMatches, err := bScanner.Scan(rawArt)
	bScanner.Destroy()
	if err != nil {
		t.Fatalf("consolidated scan failed: %v", err)
	}
	if len(bMatches.MatchingRules()) != 2 {
		t.Fatalf("expected 2 matching rules in consolidated bundle, got %d", len(bMatches.MatchingRules()))
	}
	// Verify exact deterministic attribution (Namespace -> manifest RuleID & preserved Version)
	seenVersions := make(map[string]string)
	for _, mr := range bMatches.MatchingRules() {
		meta := bundle.metaByID[mr.Namespace()]
		seenVersions[meta.id] = meta.version
	}
	if seenVersions["EXT-VALID-BEFORE"] != "1.2.0" || seenVersions["EXT-VALID-AFTER"] != "2.3.4" {
		t.Fatalf("manifest rule ID/version attribution mismatch: %+v", seenVersions)
	}

	// --- Part 2: Pathological Runtime Rule Timeout Boundary Comparison ---
	// Craft a valid-compiling nested pattern count loop that executes heavily on repeated "AB" bytes
	// while still compiling cleanly with ErrorOnSlowPattern(true) & ErrorOnSlowLoop(true).
	// Use constant bounds that pass ErrorOnSlowLoop while executing > 2s at scan time.
	slowSrc := `rule pathological_runtime {
		strings:
			$a = "AB"
		condition:
			for all i in (1..2000): (
				for all j in (1..2000): (
					for all k in (1..100): (
						(@a[1] + i + j + k) >= 0
					)
				)
			) and @a[1] == 999999999
	}`
	if _, testErr := NewYaraRule("TEST-CHECK-SLOW-COMPILE", "1.0", "HIGH", 90.0, "slow", nil, nil, slowSrc); testErr != nil {
		t.Fatalf("crafted pathological rule unexpectedly failed compiler invariants: %v", testErr)
	}

	// Create 20,000 "AB" occurrences -> #a = 20,000 -> O(#a^2) = 400M iterations (> 1s timeout)
	slowArtPath := filepath.Join(t.TempDir(), "slow_ab.bin")
	var slowPayload []byte
	slowPayload = append(slowPayload, []byte("MARKER_BEFORE ")...)
	for i := 0; i < 20000; i++ {
		slowPayload = append(slowPayload, 'A', 'B')
	}
	slowPayload = append(slowPayload, []byte(" MARKER_AFTER")...)
	if err := os.WriteFile(slowArtPath, slowPayload, 0600); err != nil {
		t.Fatal(err)
	}

	// Build IDENTICAL 3-rule sequence [VALID-BEFORE, PATHOLOGICAL-RUNTIME, VALID-AFTER]
	seqSpecs := []ruleInput{
		{id: "SEQ-VALID-BEFORE", version: "1.0", src: `rule r_before { strings: $m = "MARKER_BEFORE" condition: $m }`},
		{id: "SEQ-SLOW-MIDDLE", version: "1.0", src: slowSrc},
		{id: "SEQ-VALID-AFTER", version: "1.0", src: `rule r_after { strings: $m = "MARKER_AFTER" condition: $m }`},
	}

	// 2A. Conventional separate YaraRules wrapped in custom PerRule timeout test engine (using 1s timeout to keep test fast)
	// First run Engine.Evaluate cleanly with real compiled YaraRules; note YaraRule uses PerRuleScanTimeout (2s)
	// and DefaultMaxCumulativeScanDuration (2.5s), so observe exact Engine behavior on [BEFORE, SLOW, AFTER]:
	var convSeq []Rule
	for _, sp := range seqSpecs {
		r, rErr := NewYaraRule(sp.id, sp.version, "CRITICAL", 99.0, "seq", nil, nil, sp.src)
		if rErr != nil {
			t.Fatal(rErr)
		}
		convSeq = append(convSeq, r)
	}
	seqStore := &mockStorage{}
	seqEng := NewEngine(seqStore, convSeq)
	seqEv := makeTestEvent("seq-timeout-cmp-01")
	seqEv.Metadata = map[string]interface{}{"file_path": slowArtPath}
	seqRes := seqEng.Evaluate(context.Background(), seqEv)
	if seqRes == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	t.Logf("CONVENTIONAL [BEFORE, SLOW, AFTER]: status=%s evaluated=%d skipped=%d timedOut=%d findings=%d reasons=%v duration=%v",
		seqRes.Status, seqRes.RulesEvaluated, seqRes.RulesSkipped, seqRes.RulesTimedOut, seqRes.FindingsCount, seqRes.PartialReasons, seqRes.ScanDuration)

	if seqRes.RulesTimedOut != 1 {
		t.Fatalf("expected conventional SEQ-SLOW-MIDDLE to trigger RulesTimedOut=1, got %+v", seqRes)
	}
	if seqRes.FindingsCount < 1 {
		t.Fatalf("expected at least SEQ-VALID-BEFORE finding preserved, got FindingsCount=%d", seqRes.FindingsCount)
	}

	// 2B. Consolidated single bundle with IDENTICAL 3 rules and PerRuleScanTimeout (2s)
	var bSpecs []struct {
		meta consolidatedRuleMeta
		src  string
	}
	for _, sp := range seqSpecs {
		bSpecs = append(bSpecs, struct {
			meta consolidatedRuleMeta
			src  string
		}{
			meta: consolidatedRuleMeta{id: sp.id, version: sp.version, severity: "CRITICAL", reason: "seq"},
			src:  sp.src,
		})
	}
	seqBundle, err := compileConsolidatedBundle(bSpecs)
	if err != nil {
		t.Fatal(err)
	}
	defer seqBundle.rules.Destroy()

	cScan := yara_x.NewScanner(seqBundle.rules)
	cScan.SetTimeout(PerRuleScanTimeout)
	cMatches, cErr := cScan.Scan(slowPayload)
	cScan.Destroy()
	matchedNS := make([]string, 0)
	if cMatches != nil {
		for _, m := range cMatches.MatchingRules() {
			matchedNS = append(matchedNS, m.Namespace())
		}
	}
	t.Logf("CONSOLIDATED [BEFORE, SLOW, AFTER]: scanErr=%v matchedNamespacesOnTimeout=%v (errorIsTimeout=%v)",
		cErr, matchedNS, errors.Is(cErr, yara_x.ErrTimeout))

	if !errors.Is(cErr, yara_x.ErrTimeout) {
		t.Fatalf("expected consolidated bundle to return yara_x.ErrTimeout when middle rule stalls, got err=%v matches=%v", cErr, matchedNS)
	}
}

func measureMemorySample(ctx context.Context, prov governor.OSResourceProvider) (rssMiB, heapAllocMiB, heapInuseMiB, nonHeapEstMiB, goSysMiB float64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	s, _, err := prov.SampleMemory(ctx)
	if err == nil && s.Valid {
		rssMiB = float64(s.Value) / (1024 * 1024)
	}
	heapAllocMiB = float64(ms.HeapAlloc) / (1024 * 1024)
	heapInuseMiB = float64(ms.HeapInuse) / (1024 * 1024)
	goSysMiB = float64(ms.Sys) / (1024 * 1024)
	if rssMiB > heapInuseMiB {
		nonHeapEstMiB = rssMiB - heapInuseMiB
	}
	return
}

// BenchmarkPhase4_YaraX_ConsolidationAndMemoryScenarios performs the Section 3C & 3D
// experiments comparing:
// 1. Conventional 64 separate YaraRule objects (production baseline).
// 2. Consolidated 64-rule single yara_x.Rules bundle with Per-Rule Namespaces.
// Across multiple artifact sizes (1 MiB, 8 MiB, 16 MiB, 25 MiB, 50 MiB) and pinned concurrency.
func BenchmarkPhase4_YaraX_ConsolidationAndMemoryScenarios(b *testing.B) {
	ctx := context.Background()
	tmpDir := b.TempDir()
	dbPath := filepath.Join(tmpDir, "mem_scenarios.db")
	st := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	_ = eventqueue.New(200)

	prov, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		b.Fatal(err)
	}

	logSnap := func(label string, activePinned, cachedUnpinned int64) float64 {
		rss, ha, hi, nonHeap, sys := measureMemorySample(ctx, prov)
		b.Logf("%-46s | RSS=%.2f MiB (%.2f MB) | HeapAlloc=%.2f MiB | HeapInuse=%.2f MiB | NonGoHeapEst=%.2f MiB | GoSys=%.2f MiB | PinnedBuf=%d MiB | CachedBuf=%d MiB",
			label, rss, rss*1.048576, ha, hi, nonHeap, sys, activePinned/(1024*1024), cachedUnpinned/(1024*1024))
		return rss
	}

	writeTestArtifact := func(name string, sz int, match bool) string {
		p := filepath.Join(tmpDir, name)
		buf := make([]byte, sz)
		if match {
			copy(buf, []byte("CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD_00"))
		} else {
			copy(buf, []byte("BENIGN_PLC_TELEMETRY_HEADER"))
		}
		if err := os.WriteFile(p, buf, 0600); err != nil {
			b.Fatal(err)
		}
		return p
	}

	sizes := []int{
		1 * 1024 * 1024,
		8 * 1024 * 1024,
		16 * 1024 * 1024,
		25 * 1024 * 1024,
		50 * 1024 * 1024,
	}
	artifactPaths := make(map[int]string)
	for _, sz := range sizes {
		artifactPaths[sz] = writeTestArtifact(fmt.Sprintf("art_%dm.bin", sz/(1024*1024)), sz, true)
	}
	harmless5M := writeTestArtifact("harmless_5m.bin", 5*1024*1024, false)

	// Prepare 64 YARA-X rules matching distinct suffixes or rule 00
	type rawEntry struct {
		meta consolidatedRuleMeta
		src  string
	}
	var entries []struct {
		meta consolidatedRuleMeta
		src  string
	}
	for i := 0; i < 64; i++ {
		entries = append(entries, rawEntry{
			meta: consolidatedRuleMeta{
				id:       fmt.Sprintf("YARA-SCEN-%02d", i),
				version:  "1.0",
				severity: "CRITICAL",
				reason:   "OT test pattern",
			},
			src: fmt.Sprintf(`rule rule_ot_%02d { strings: $s = "CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD_%02d" condition: $s }`, i, i),
		})
	}

	debug.FreeOSMemory()
	baseRSS := logSnap("0. Baseline (Storage + EventQueue)", 0, 0)
	_ = baseRSS

	// --- PHASE A: Conventional 64 Separate Rules ---
	compStart := time.Now()
	convRules := make([]Rule, 64)
	for i, e := range entries {
		r, err := NewYaraRule(e.meta.id, e.meta.version, e.meta.severity, 99.0, e.meta.reason, nil, nil, e.src)
		if err != nil {
			b.Fatal(err)
		}
		convRules[i] = r
	}
	convCompileDur := time.Since(compStart)
	logSnap(fmt.Sprintf("1A. Conv 64 Rules Compiled Pre-GC (%v)", convCompileDur.Round(time.Millisecond)), 0, 0)
	debug.FreeOSMemory()
	logSnap("1B. Conv 64 Rules Compiled Post-FreeOS", 0, 0)

	convEngine := NewEngine(st, convRules)

	// Scan harmless 5 MiB latency measurement (10 iterations)
	harmlessEv := &events.CanonicalEvent{
		EventID: "lat-conv-harmless", TenantID: "t1", SiteID: "s1", AssetID: "a1",
		Category: "filesystem", Source: "fs", Severity: "INFO", OccurredAt: time.Now().UTC(),
		SchemaVersion: events.CurrentSchemaVersion, Metadata: map[string]interface{}{"file_path": harmless5M},
	}
	latStart := time.Now()
	for iter := 0; iter < 5; iter++ {
		harmlessEv.EventID = fmt.Sprintf("lat-conv-%d", iter)
		_ = convEngine.Evaluate(ctx, harmlessEv)
	}
	convScan5MAvg := time.Since(latStart) / 5
	b.Logf("LATENCY_CONV_5M_64RULES_AVG=%v (compile=%v)", convScan5MAvg, convCompileDur)

	for _, sz := range sizes {
		ResetArtifactCache()
		debug.FreeOSMemory()
		ev := &events.CanonicalEvent{
			EventID: fmt.Sprintf("conv-sz-%d", sz), TenantID: "t1", SiteID: "s1", AssetID: "a1",
			Category: "filesystem", Source: "fs", Severity: "INFO", OccurredAt: time.Now().UTC(),
			SchemaVersion: events.CurrentSchemaVersion, Metadata: map[string]interface{}{"file_path": artifactPaths[sz]},
		}
		sStart := time.Now()
		res := convEngine.Evaluate(ctx, ev)
		dur := time.Since(sStart)
		logSnap(fmt.Sprintf("2. Conv Eval %d MiB (%s, %v)", sz/(1024*1024), res.Status, dur.Round(time.Millisecond)), 0, 0)
	}

	// Simulate held buffers under cache eviction for Conventional
	b1, _ := GetArtifactBytes("t-lease", "e-16m-1", artifactPaths[16*1024*1024])
	logSnap("3A. Conv Holding 1x 16 MiB (cached)", 16*1024*1024, 16*1024*1024)
	b2, _ := GetArtifactBytes("t-lease", "e-16m-2", artifactPaths[16*1024*1024])
	logSnap("3B. Conv Holding 2x 16 MiB (cached)", 32*1024*1024, 32*1024*1024)
	ClearArtifactCache("t-lease", "e-16m-1")
	ClearArtifactCache("t-lease", "e-16m-2")
	runtime.GC()
	logSnap("3C. Conv Cache Cleared Slices LIVE + GC", 32*1024*1024, 0)
	runtime.KeepAlive(b1)
	runtime.KeepAlive(b2)
	b1, b2 = nil, nil
	debug.FreeOSMemory()
	logSnap("3D. Conv Slices Released + FreeOS", 0, 0)

	// Explicitly destroy separate conventional rules before measuring Consolidated Bundle
	for _, r := range convRules {
		if yr, ok := r.(*YaraRule); ok && yr.compiledRules != nil {
			yr.compiledRules.Destroy()
		}
	}
	convRules = nil
	convEngine = nil
	ResetArtifactCache()
	debug.FreeOSMemory()
	logSnap("4. After Destroying Conv Rules + FreeOS", 0, 0)

	// --- PHASE B: Consolidated Single Bundle (64 Rules in 1 yara_x.Rules) ---
	consStart := time.Now()
	bundle, err := compileConsolidatedBundle(entries)
	if err != nil {
		b.Fatal(err)
	}
	defer bundle.rules.Destroy()
	consCompileDur := time.Since(consStart)
	logSnap(fmt.Sprintf("5A. Bundle 64 Rules Compiled Pre-GC (%v)", consCompileDur.Round(time.Millisecond)), 0, 0)
	debug.FreeOSMemory()
	logSnap("5B. Bundle 64 Rules Compiled Post-FreeOS", 0, 0)

	// Latency check (5 MiB harmless)
	harmlessBytes, err := os.ReadFile(harmless5M)
	if err != nil {
		b.Fatal(err)
	}
	bLatStart := time.Now()
	for iter := 0; iter < 5; iter++ {
		sc := yara_x.NewScanner(bundle.rules)
		sc.SetTimeout(PerRuleScanTimeout)
		_, scanErr := sc.Scan(harmlessBytes)
		sc.Destroy()
		if scanErr != nil {
			b.Fatal(scanErr)
		}
	}
	harmlessBytes = nil
	bundleScan5MAvg := time.Since(bLatStart) / 5
	b.Logf("LATENCY_BUNDLE_5M_64RULES_AVG=%v (compile=%v)", bundleScan5MAvg, consCompileDur)

	for _, sz := range sizes {
		ResetArtifactCache()
		debug.FreeOSMemory()
		tStart := time.Now()
		buf, readErr := GetArtifactBytes("t-bundle", fmt.Sprintf("ev-%d", sz), artifactPaths[sz])
		if readErr != nil {
			b.Fatal(readErr)
		}
		sc := yara_x.NewScanner(bundle.rules)
		sc.SetTimeout(PerRuleScanTimeout)
		mRes, scanErr := sc.Scan(buf)
		sc.Destroy()
		if scanErr != nil {
			b.Fatal(scanErr)
		}
		ClearArtifactCache("t-bundle", fmt.Sprintf("ev-%d", sz))
		dur := time.Since(tStart)
		logSnap(fmt.Sprintf("6. Bundle Eval %d MiB (matches=%d, %v)", sz/(1024*1024), len(mRes.MatchingRules()), dur.Round(time.Millisecond)), int64(sz), 0)
		runtime.KeepAlive(buf)
		buf = nil
	}

	// Simulate held buffers under cache eviction for Consolidated Bundle (16 MiB and 25 MiB)
	debug.FreeOSMemory()
	bb1, _ := GetArtifactBytes("t-blease", "eb-16m-1", artifactPaths[16*1024*1024])
	sc1 := yara_x.NewScanner(bundle.rules)
	_, _ = sc1.Scan(bb1)
	logSnap("7A. Bundle Active 1x 16 MiB (cached+scanned)", 16*1024*1024, 16*1024*1024)
	bb2, _ := GetArtifactBytes("t-blease", "eb-16m-2", artifactPaths[16*1024*1024])
	sc2 := yara_x.NewScanner(bundle.rules)
	_, _ = sc2.Scan(bb2)
	logSnap("7B. Bundle Active 2x 16 MiB (cached+scanned)", 32*1024*1024, 32*1024*1024)
	ClearArtifactCache("t-blease", "eb-16m-1")
	ClearArtifactCache("t-blease", "eb-16m-2")
	runtime.GC()
	logSnap("7C. Bundle Cache Cleared Slices LIVE + GC", 32*1024*1024, 0)
	sc1.Destroy()
	sc2.Destroy()
	runtime.KeepAlive(bb1)
	runtime.KeepAlive(bb2)
	bb1, bb2 = nil, nil
	debug.FreeOSMemory()
	logSnap("7D. Bundle Slices Released + FreeOS", 0, 0)
}

// BenchmarkPhase4_YaraX_ConsolidatedBundle_CleanStart measures the consolidated 64-rule
// bundle in a clean process without prior native allocator arenas from compiling 64 separate Rules.
func BenchmarkPhase4_YaraX_ConsolidatedBundle_CleanStart(b *testing.B) {
	ctx := context.Background()
	tmpDir := b.TempDir()
	dbPath := filepath.Join(tmpDir, "clean_bundle.db")
	st := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	_ = eventqueue.New(200)

	prov, err := governor.NewSQLiteResourceProvider(dbPath, time.Now)
	if err != nil {
		b.Fatal(err)
	}

	snap := func(label string, activePinned, cachedUnpinned int64) {
		rss, ha, hi, nonHeap, sys := measureMemorySample(ctx, prov)
		b.Logf("%-46s | RSS=%.2f MiB (%.2f MB) | HeapAlloc=%.2f MiB | HeapInuse=%.2f MiB | NonGoHeapEst=%.2f MiB | GoSys=%.2f MiB | PinnedBuf=%d MiB | CachedBuf=%d MiB",
			label, rss, rss*1.048576, ha, hi, nonHeap, sys, activePinned/(1024*1024), cachedUnpinned/(1024*1024))
	}

	sizes := []int{1 * 1024 * 1024, 8 * 1024 * 1024, 16 * 1024 * 1024, 25 * 1024 * 1024, 50 * 1024 * 1024}
	paths := make(map[int]string)
	for _, sz := range sizes {
		p := filepath.Join(tmpDir, fmt.Sprintf("art_%dm.bin", sz/(1024*1024)))
		buf := make([]byte, sz)
		copy(buf, []byte("CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD_00"))
		if err := os.WriteFile(p, buf, 0600); err != nil {
			b.Fatal(err)
		}
		paths[sz] = p
	}

	entries := make([]struct {
		meta consolidatedRuleMeta
		src  string
	}, 64)
	for i := 0; i < 64; i++ {
		entries[i].meta = consolidatedRuleMeta{id: fmt.Sprintf("YARA-CLEAN-%02d", i), version: "1.0", severity: "CRITICAL"}
		entries[i].src = fmt.Sprintf(`rule r_%02d { strings: $s = "CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD_%02d" condition: $s }`, i, i)
	}

	debug.FreeOSMemory()
	snap("0. Clean Baseline (Storage + EventQueue)", 0, 0)

	t0 := time.Now()
	bundle, err := compileConsolidatedBundle(entries)
	if err != nil {
		b.Fatal(err)
	}
	defer bundle.rules.Destroy()
	compDur := time.Since(t0)
	snap(fmt.Sprintf("1. Clean Bundle 64 Rules Pre-GC (%v)", compDur.Round(time.Millisecond)), 0, 0)
	debug.FreeOSMemory()
	snap("2. Clean Bundle 64 Rules Post-FreeOS", 0, 0)

	for _, sz := range sizes {
		ResetArtifactCache()
		debug.FreeOSMemory()
		tEval := time.Now()
		buf, rErr := GetArtifactBytes("t-clean", fmt.Sprintf("ev-%d", sz), paths[sz])
		if rErr != nil {
			b.Fatal(rErr)
		}
		sc := yara_x.NewScanner(bundle.rules)
		sc.SetTimeout(PerRuleScanTimeout)
		mRes, sErr := sc.Scan(buf)
		sc.Destroy()
		if sErr != nil {
			b.Fatal(sErr)
		}
		snap(fmt.Sprintf("3. Clean Bundle Eval %d MiB (m=%d, %v)", sz/(1024*1024), len(mRes.MatchingRules()), time.Since(tEval).Round(time.Millisecond)), int64(sz), int64(sz))
		ClearArtifactCache("t-clean", fmt.Sprintf("ev-%d", sz))
		runtime.KeepAlive(buf)
		buf = nil
	}

	// Held evicted 16 MiB and 25 MiB slices
	b1, _ := GetArtifactBytes("t-clean-hold", "e1", paths[16*1024*1024])
	b2, _ := GetArtifactBytes("t-clean-hold", "e2", paths[16*1024*1024])
	snap("4A. Clean Bundle Holding 2x 16 MiB (cached)", 32*1024*1024, 32*1024*1024)
	ClearArtifactCache("t-clean-hold", "e1")
	ClearArtifactCache("t-clean-hold", "e2")
	runtime.GC()
	snap("4B. Clean Bundle Cleared LIVE 2x16 + GC", 32*1024*1024, 0)
	runtime.KeepAlive(b1)
	runtime.KeepAlive(b2)
	b1, b2 = nil, nil
	debug.FreeOSMemory()
	snap("4C. Clean Bundle Released + FreeOS", 0, 0)
}
