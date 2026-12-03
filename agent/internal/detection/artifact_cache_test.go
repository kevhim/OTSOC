package detection

import (
	"bytes"
	"context"
	"errors"
	"io"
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

	tenantID := "tenant-test-01"
	eventID := "evt-1234-abcd"

	// 1. First retrieval -> disk read
	data1, err := GetArtifactBytes(tenantID, eventID, filePath)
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

	// 2. Second retrieval with same tenantID and eventID -> cache hit, 0 disk reads
	data2, err := GetArtifactBytes(tenantID, eventID, filePath)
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

	// 3. Clear cache for tenantID and eventID
	ClearArtifactCache(tenantID, eventID)

	// 4. Third retrieval after clear -> disk read
	data3, err := GetArtifactBytes(tenantID, eventID, filePath)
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
	_, err := GetArtifactBytes("tenant-1", "evt-1", "")
	if err == nil || !strings.Contains(err.Error(), "empty artifact path") {
		t.Fatalf("expected empty artifact path error, got: %v", err)
	}

	// Nonexistent path
	_, err = GetArtifactBytes("tenant-1", "evt-1", "nonexistent/file/path/here.bin")
	if err == nil || !strings.Contains(err.Error(), "failed to open artifact") || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected open/not-exist error for missing file, got: %v", err)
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

	_, err = GetArtifactBytes("tenant-1", "evt-1", oversizedPath)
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

type mockArtifactFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func (m mockArtifactFileInfo) Name() string       { return m.name }
func (m mockArtifactFileInfo) Size() int64        { return m.size }
func (m mockArtifactFileInfo) Mode() os.FileMode  { return m.mode }
func (m mockArtifactFileInfo) ModTime() time.Time { return m.modTime }
func (m mockArtifactFileInfo) IsDir() bool        { return m.mode.IsDir() }
func (m mockArtifactFileInfo) Sys() interface{}   { return nil }

type scriptedArtifactReader struct {
	io.Reader
	stats []mockArtifactFileInfo
	idx   int
}

func (s *scriptedArtifactReader) Stat() (os.FileInfo, error) {
	if s.idx >= len(s.stats) {
		return s.stats[len(s.stats)-1], nil
	}
	info := s.stats[s.idx]
	s.idx++
	return info, nil
}

func TestArtifactCache_EmptyArtifact_AndCacheHit(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	emptyPath := filepath.Join(t.TempDir(), "empty.bin")
	if err := os.WriteFile(emptyPath, nil, 0600); err != nil {
		t.Fatal(err)
	}

	data1, err := GetArtifactBytes("tenant-empty", "evt-empty-1", emptyPath)
	if err != nil {
		t.Fatalf("unexpected error reading empty artifact: %v", err)
	}
	if len(data1) != 0 {
		t.Fatalf("expected 0 bytes, got %d", len(data1))
	}

	data2, err := GetArtifactBytes("tenant-empty", "evt-empty-1", emptyPath)
	if err != nil {
		t.Fatalf("unexpected error on second empty read: %v", err)
	}
	if len(data2) != 0 {
		t.Fatalf("expected 0 bytes on cache hit, got %d", len(data2))
	}

	reads, hits := ArtifactCacheStats()
	if reads != 1 || hits != 1 {
		t.Fatalf("expected reads=1, hits=1 for empty artifact, got reads=%d, hits=%d", reads, hits)
	}
}

func TestArtifactCache_IncompleteAndConcurrentModificationRejected(t *testing.T) {
	now := time.Now().UTC()

	t.Run("shorter than expected unexpected EOF", func(t *testing.T) {
		r := &scriptedArtifactReader{
			Reader: bytes.NewReader([]byte("partial-data")),
			stats: []mockArtifactFileInfo{
				{name: "trunc.bin", size: 64, mode: 0600, modTime: now},
			},
		}
		data, err := readBoundedArtifact("trunc.bin", r)
		if err == nil || !strings.Contains(err.Error(), "incomplete artifact read") {
			t.Fatalf("expected incomplete artifact read error, got data=%v err=%v", data, err)
		}
		if data != nil {
			t.Fatalf("expected nil data on incomplete read, got %d bytes", len(data))
		}
	})

	t.Run("zero bytes read when descriptor reports non-zero size", func(t *testing.T) {
		r := &scriptedArtifactReader{
			Reader: bytes.NewReader(nil),
			stats: []mockArtifactFileInfo{
				{name: "zero-eof.bin", size: 16, mode: 0600, modTime: now},
			},
		}
		data, err := readBoundedArtifact("zero-eof.bin", r)
		if err == nil || !strings.Contains(err.Error(), "incomplete artifact read") {
			t.Fatalf("expected incomplete artifact read error on immediate EOF, got data=%v err=%v", data, err)
		}
	})

	t.Run("grows beyond MaxArtifactSizeBytes during read", func(t *testing.T) {
		oversizedStream := make([]byte, MaxArtifactSizeBytes+1)
		r := &scriptedArtifactReader{
			Reader: bytes.NewReader(oversizedStream),
			stats: []mockArtifactFileInfo{
				{name: "growing.bin", size: MaxArtifactSizeBytes, mode: 0600, modTime: now},
			},
		}
		data, err := readBoundedArtifact("growing.bin", r)
		if err == nil || !strings.Contains(err.Error(), "oversized artifact detected during read") {
			t.Fatalf("expected oversized artifact detected during read error, got data=%v err=%v", len(data), err)
		}
	})

	t.Run("concurrent metadata change detected post-read", func(t *testing.T) {
		payload := []byte("0123456789abcdef")
		r := &scriptedArtifactReader{
			Reader: bytes.NewReader(payload),
			stats: []mockArtifactFileInfo{
				{name: "mutated.bin", size: int64(len(payload)), mode: 0600, modTime: now},
				{name: "mutated.bin", size: int64(len(payload)), mode: 0600, modTime: now.Add(time.Second)},
			},
		}
		data, err := readBoundedArtifact("mutated.bin", r)
		if err == nil || !strings.Contains(err.Error(), "modified concurrently") {
			t.Fatalf("expected concurrent modification error, got data=%v err=%v", data, err)
		}
	})
}

func TestArtifactCache_ReadFailureDoesNotCreateCacheEntry(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tenantID := "tenant-fail-cache"
	eventID := "evt-fail-cache-1"
	dirPath := t.TempDir()

	// Directory is not a regular file -> fails readBoundedArtifact
	if _, err := GetArtifactBytes(tenantID, eventID, dirPath); err == nil {
		t.Fatalf("expected directory read failure")
	}

	// Missing file -> fails openAndReadArtifact
	if _, err := GetArtifactBytes(tenantID, eventID, filepath.Join(dirPath, "missing.bin")); err == nil {
		t.Fatalf("expected missing file read failure")
	}

	reads, hits := ArtifactCacheStats()
	if reads != 0 || hits != 0 {
		t.Fatalf("expected 0 reads and 0 hits after failures, got reads=%d hits=%d", reads, hits)
	}

	globalArtifactCache.mu.Lock()
	_, exists := globalArtifactCache.entries[artifactCacheKey{tenantID: tenantID, eventID: eventID}]
	count := len(globalArtifactCache.entries)
	globalArtifactCache.mu.Unlock()

	if exists || count != 0 {
		t.Fatalf("expected no cache entries after failed reads, exists=%v count=%d", exists, count)
	}
}
