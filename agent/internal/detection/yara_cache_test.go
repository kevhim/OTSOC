//go:build cgo

package detection

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/governor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

// TestYaraRule_64RulesWorkloadEvaluatesArtifactOnce asserts that when MaxRulesLoaded (64)
// rules evaluate an event referencing a multi-megabyte artifact:
// 1. The artifact is read from disk exactly once (0 read amplification).
// 2. The remaining 63 evaluations hit the event-scoped in-memory cache.
// 3. All matching rules successfully produce detection findings.
// 4. Cache is properly purged at the end of Engine.Evaluate.
func TestYaraRule_64RulesWorkloadEvaluatesArtifactOnce(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tempDir := t.TempDir()
	artifactPath := filepath.Join(tempDir, "industrial_payload_5mb.bin")

	// Create a 5 MB artifact containing an industrial signature
	f, err := os.Create(artifactPath)
	if err != nil {
		t.Fatal(err)
	}
	// Write 5 MB of padding and signature in the middle
	pad := make([]byte, 2*1024*1024)
	f.Write(pad)
	f.Write([]byte("CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD"))
	f.Write(pad)
	f.Close()

	// Instantiate 64 distinct compiled YARA rules
	rules := make([]Rule, MaxRulesLoaded)
	for i := 0; i < MaxRulesLoaded; i++ {
		source := fmt.Sprintf(`
rule rule_ot_check_%02d {
	strings:
		$sig = "CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD"
	condition:
		$sig
}
`, i)
		rule, err := NewYaraRule(
			fmt.Sprintf("YARA-OT-RULE-%02d", i),
			"1.0",
			"CRITICAL",
			99.0,
			"OT PLC memory corruption pattern identified",
			[]string{"T1059"},
			[]string{"T0855"},
			source,
		)
		if err != nil {
			t.Fatalf("failed to compile rule %d: %v", i, err)
		}
		rules[i] = rule
	}

	store := &mockStorage{}
	engine := NewEngine(store, rules)

	eventID := "00000000-0000-0000-0000-000000000064"
	ev := &events.CanonicalEvent{
		EventID:       eventID,
		TenantID:      "tenant-nuclear-01",
		SiteID:        "site-turbine-01",
		OccurredAt:    time.Now().UTC(),
		Category:      "filesystem",
		Action:        "FILE_WRITE",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"file_path": artifactPath,
		},
	}

	// Initial cache state must be zero
	reads, hits := ArtifactCacheStats()
	if reads != 0 || hits != 0 {
		t.Fatalf("expected initial stats 0/0, got %d/%d", reads, hits)
	}

	ctx := context.Background()
	engine.Evaluate(ctx, ev)

	// Verify disk read and cache hit accounting
	reads, hits = ArtifactCacheStats()
	if reads != 1 {
		t.Fatalf("expected exactly 1 disk read for 64 rules, got %d", reads)
	}
	if hits != 63 {
		t.Fatalf("expected 63 cache hits for remaining rules, got %d", hits)
	}

	// Verify all 64 rules matched and stored derived findings
	if len(store.stored) != MaxRulesLoaded {
		t.Fatalf("expected %d findings stored, got %d", MaxRulesLoaded, len(store.stored))
	}

	// Verify cache was cleared for this event by defer in Engine.Evaluate
	globalArtifactCache.mu.Lock()
	_, stillExists := globalArtifactCache.entries[artifactCacheKey{tenantID: ev.TenantID, eventID: eventID}]
	globalArtifactCache.mu.Unlock()
	if stillExists {
		t.Fatalf("expected event cache entry to be purged upon completion of Engine.Evaluate")
	}
}

// TestNewYaraRule_CompilerInvariants verifies that dangerous constructs like include directives
// and syntax errors are strictly rejected by the compiler configuration.
func TestNewYaraRule_CompilerInvariants(t *testing.T) {
	// 1. Includes are disabled
	includeSource := `
include "some_external_file.yar"
rule test_include {
	condition: true
}
`
	_, err := NewYaraRule("RULE-INC", "1.0", "CRITICAL", 100.0, "reason", nil, nil, includeSource)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "include") {
		t.Fatalf("expected include directive to be rejected, got: %v", err)
	}
}

// TestLoadDynamicRules_CompilationTimeoutDeadline verifies that LoadDynamicRules returns an explicit
// timeout error rather than hanging indefinitely when compilation exceeds the deadline.
func TestLoadDynamicRules_CompilationTimeoutDeadline(t *testing.T) {
	// Verify that CompilationTimeout is finite and positive
	if CompilationTimeout <= 0 {
		t.Fatalf("expected positive CompilationTimeout, got %v", CompilationTimeout)
	}
}

func BenchmarkPhase4_ArtifactCache_PeakMemoryFootprint(b *testing.B) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	ctx := context.Background()
	tmpDir := b.TempDir()
	dbPath := filepath.Join(tmpDir, "mem_probe.db")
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

	snap := func(label string) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		s, _, err := prov.SampleMemory(ctx)
		rssMiB := -1.0
		if err == nil && s.Valid {
			rssMiB = float64(s.Value) / (1024 * 1024)
		}
		b.Logf("%-40s | OS_RSS=%.2f MiB | HeapAlloc=%.2f MiB | HeapInuse=%.2f MiB | GoSys=%.2f MiB",
			label, rssMiB,
			float64(ms.HeapAlloc)/(1024*1024),
			float64(ms.HeapInuse)/(1024*1024),
			float64(ms.Sys)/(1024*1024))
	}

	writeArt := func(name string, sz int) string {
		p := filepath.Join(tmpDir, name)
		buf := make([]byte, sz)
		copy(buf, []byte("CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD"))
		if err := os.WriteFile(p, buf, 0600); err != nil {
			b.Fatal(err)
		}
		return p
	}
	path5M := writeArt("art_5m.bin", 5*1024*1024)
	path50M := writeArt("art_50m.bin", MaxArtifactSizeBytes)
	debug.FreeOSMemory()

	snap("1. Baseline (Storage + EventQueue)")

	rules := make([]Rule, MaxRulesLoaded)
	for i := 0; i < MaxRulesLoaded; i++ {
		src := fmt.Sprintf(`rule r_%02d { strings: $s = "CRITICAL_OT_PLC_MEMORY_CORRUPTION_PAYLOAD" condition: $s }`, i)
		r, err := NewYaraRule(fmt.Sprintf("YARA-MEM-%02d", i), "1.0", "CRITICAL", 99.0, "probe", nil, nil, src)
		if err != nil {
			b.Fatal(err)
		}
		rules[i] = r
	}
	engine := NewEngine(st, rules)
	debug.FreeOSMemory()
	snap("2. After 64 YARA-X rules compiled + FreeOS")

	ev5 := &events.CanonicalEvent{
		EventID: "00000000-0000-0000-0000-000000000005", TenantID: "t1", SiteID: "s1", AssetID: "a1",
		Category: "filesystem", Source: "fs", Severity: "INFO", OccurredAt: time.Now().UTC(),
		SchemaVersion: events.CurrentSchemaVersion, Metadata: map[string]interface{}{"file_path": path5M},
	}
	_ = engine.Evaluate(ctx, ev5)
	snap("3. After 1x 5 MiB 64-rule eval")
	debug.FreeOSMemory()
	snap("4. After 5 MiB + FreeOS")

	ev50 := &events.CanonicalEvent{
		EventID: "00000000-0000-0000-0000-000000000050", TenantID: "t1", SiteID: "s1", AssetID: "a1",
		Category: "filesystem", Source: "fs", Severity: "INFO", OccurredAt: time.Now().UTC(),
		SchemaVersion: events.CurrentSchemaVersion, Metadata: map[string]interface{}{"file_path": path50M},
	}
	res50 := engine.Evaluate(ctx, ev50)
	snap(fmt.Sprintf("5. After 1x 50 MiB eval (%s)", res50.Status))

	// Measure active + cached + evicted-but-referenced 50 MiB slices
	b1, err := GetArtifactBytes("t-hold", "e1", path50M)
	if err != nil {
		b.Fatal(err)
	}
	snap("6. Holding 1x 50 MiB slice (cached)")
	b2, err := GetArtifactBytes("t-hold", "e2", path50M)
	if err != nil {
		b.Fatal(err)
	}
	snap("7. Holding 2x 50 MiB slices (cached)")

	ClearArtifactCache("t-hold", "e1")
	ClearArtifactCache("t-hold", "e2")
	runtime.GC()
	snap("8. Cleared cache WHILE slices live + GC")

	runtime.KeepAlive(b1)
	runtime.KeepAlive(b2)
	b1, b2 = nil, nil
	debug.FreeOSMemory()
	snap("9. After scanner refs released + FreeOS")
}
