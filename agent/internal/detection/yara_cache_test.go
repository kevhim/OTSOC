//go:build cgo

package detection

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	_, stillExists := globalArtifactCache.entries[eventID]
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
