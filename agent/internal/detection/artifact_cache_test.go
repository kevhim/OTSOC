package detection

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redcyberfox/pkg/events"
)

type dummyRule struct {
	id       string
	sleepDur time.Duration
	match    bool
}

func (r *dummyRule) ID() string                { return r.id }
func (r *dummyRule) Version() string           { return "1.0" }
func (r *dummyRule) Severity() string          { return "CRITICAL" }
func (r *dummyRule) Confidence() float64       { return 90.0 }
func (r *dummyRule) Reason() string            { return "dummy rule" }
func (r *dummyRule) AttckEnterprise() []string { return nil }
func (r *dummyRule) AttckICS() []string        { return nil }
func (r *dummyRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	if r.sleepDur > 0 {
		time.Sleep(r.sleepDur)
	}
	return r.match, nil
}

func TestArtifactCache_BasicCachingAndHits(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tempDir := t.TempDir()
	filePath := filepath.Join(tempDir, "artifact.bin")
	content := []byte("INDUSTRIAL_CONTROLLER_FIRMWARE_PAYLOAD_TEST")
	if err := os.WriteFile(filePath, content, 0600); err != nil {
		t.Fatal(err)
	}

	eventID := "evt-1234-abcd"

	// 1. First retrieval -> disk read
	data1, err := GetArtifactBytes(eventID, filePath)
	if err != nil {
		t.Fatalf("unexpected error on first read: %v", err)
	}
	if string(data1) != string(content) {
		t.Fatalf("expected content %q, got %q", string(content), string(data1))
	}

	reads, hits := ArtifactCacheStats()
	if reads != 1 || hits != 0 {
		t.Fatalf("expected reads=1, hits=0, got reads=%d, hits=%d", reads, hits)
	}

	// 2. Second retrieval with same eventID -> cache hit, 0 disk reads
	data2, err := GetArtifactBytes(eventID, filePath)
	if err != nil {
		t.Fatalf("unexpected error on second read: %v", err)
	}
	if string(data2) != string(content) {
		t.Fatalf("expected content %q, got %q", string(content), string(data2))
	}

	reads, hits = ArtifactCacheStats()
	if reads != 1 || hits != 1 {
		t.Fatalf("expected reads=1, hits=1, got reads=%d, hits=%d", reads, hits)
	}

	// 3. Clear cache for eventID
	ClearArtifactCache(eventID)

	// 4. Third retrieval after clear -> disk read
	data3, err := GetArtifactBytes(eventID, filePath)
	if err != nil {
		t.Fatalf("unexpected error on third read: %v", err)
	}
	if string(data3) != string(content) {
		t.Fatalf("expected content %q, got %q", string(content), string(data3))
	}

	reads, hits = ArtifactCacheStats()
	if reads != 2 || hits != 1 {
		t.Fatalf("expected reads=2, hits=1, got reads=%d, hits=%d", reads, hits)
	}
}

func TestArtifactCache_EmptyPathAndOversizedFile(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	// Empty path error
	_, err := GetArtifactBytes("evt-1", "")
	if err == nil || !strings.Contains(err.Error(), "empty artifact path") {
		t.Fatalf("expected empty artifact path error, got: %v", err)
	}

	// Nonexistent path
	_, err = GetArtifactBytes("evt-1", "nonexistent/file/path/here.bin")
	if err == nil || !strings.Contains(err.Error(), "failed to stat artifact") {
		t.Fatalf("expected stat error for missing file, got: %v", err)
	}

	// Oversized file (> 50 MB)
	tempDir := t.TempDir()
	oversizedPath := filepath.Join(tempDir, "oversized.bin")
	f, err := os.Create(oversizedPath)
	if err != nil {
		t.Fatal(err)
	}
	// Truncate to MaxArtifactSizeBytes + 1024
	if err := f.Truncate(MaxArtifactSizeBytes + 1024); err != nil {
		t.Fatal(err)
	}
	f.Close()

	_, err = GetArtifactBytes("evt-1", oversizedPath)
	if err == nil || !strings.Contains(err.Error(), "oversized artifact") {
		t.Fatalf("expected oversized artifact error, got: %v", err)
	}
}

func TestEngine_CumulativeScanBudgetInterruption(t *testing.T) {
	store := &mockStorage{}

	// Create 10 dummy rules that each sleep 50ms (total 500ms)
	rules := make([]Rule, 10)
	for i := 0; i < 10; i++ {
		rules[i] = &dummyRule{
			id:       filepath.Base(t.Name()),
			sleepDur: 50 * time.Millisecond,
			match:    true,
		}
	}

	engine := NewEngine(store, rules)
	// Set cumulative budget to 120ms (allows ~2 rules to complete before halting)
	engine.SetMaxCumulativeScanDuration(120 * time.Millisecond)

	ev := &events.CanonicalEvent{
		EventID:       "evt-budget-test-001",
		TenantID:      "tenant-alpha",
		SiteID:        "site-alpha",
		OccurredAt:    time.Now().UTC(),
		Category:      "filesystem",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata:      map[string]interface{}{},
	}

	start := time.Now()
	engine.Evaluate(context.Background(), ev)
	elapsed := time.Since(start)

	// If budget was ignored, all 10 rules would take >= 500ms.
	// With 120ms budget, it should stop well before 400ms.
	if elapsed >= 400*time.Millisecond {
		t.Fatalf("expected cumulative scan budget to halt execution early, took: %v", elapsed)
	}

	// Stored findings must be strictly less than 10 because remaining rules were skipped
	if len(store.stored) >= 10 {
		t.Fatalf("expected some rules to be skipped by budget, but all %d executed", len(store.stored))
	}
	if len(store.stored) == 0 {
		t.Fatalf("expected at least 1 rule to have executed and produced a finding")
	}
}
