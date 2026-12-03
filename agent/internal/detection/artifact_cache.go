package detection

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// MaxArtifactSizeBytes is the provisional boundary for artifact evaluation (50 MB).
// Bounded input enforcement is strictly maintained to preserve low-spec gateway stability.
const MaxArtifactSizeBytes = 50 * 1024 * 1024

// artifactCacheKey uniquely identifies an event evaluation context across tenants.
type artifactCacheKey struct {
	tenantID string
	eventID  string
}

// CachedArtifact holds pre-read artifact bytes scoped to event evaluation.
type CachedArtifact struct {
	Data      []byte
	CreatedAt time.Time
}

type artifactCache struct {
	mu      sync.Mutex
	entries map[artifactCacheKey]map[string]*CachedArtifact // (tenantID, eventID) -> path -> CachedArtifact
	reads   int
	hits    int
}

var globalArtifactCache = &artifactCache{
	entries: make(map[artifactCacheKey]map[string]*CachedArtifact),
}

type artifactReader interface {
	io.Reader
	Stat() (os.FileInfo, error)
}

// GetArtifactBytes returns the artifact bytes for a given path within a tenant and event context.
// When tenantID and eventID are provided, subsequent calls for the same tenant, eventID, and path retrieve
// the cached slice, avoiding repeated 50 MB disk I/O and heap allocations across multiple rules.
//
// File reading opens the path first, obtains expected size and metadata from the opened descriptor,
// rejects incomplete reads/short EOF or post-stat growth/metadata mutation, and never caches failed reads.
// This reduces TOCTOU races but does not provide an atomic filesystem snapshot on unsynchronized hosts.
func GetArtifactBytes(tenantID, eventID, path string) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("empty artifact path")
	}

	cleanPath := filepath.Clean(path)
	cacheKey := artifactCacheKey{tenantID: tenantID, eventID: eventID}
	useCache := tenantID != "" && eventID != ""

	// 1. Fast-path cache lookup under lock
	if useCache {
		globalArtifactCache.mu.Lock()
		if eventMap, ok := globalArtifactCache.entries[cacheKey]; ok {
			if cached, ok := eventMap[cleanPath]; ok {
				globalArtifactCache.hits++
				data := cached.Data
				globalArtifactCache.mu.Unlock()
				return data, nil
			}
		}
		globalArtifactCache.mu.Unlock()
	}

	// 2. Cache miss: open descriptor first, validate bounds/completeness, and read fully
	data, err := openAndReadArtifact(cleanPath)
	if err != nil {
		return nil, err
	}

	// 3. Cache store (only reached on verified complete reads)
	if useCache {
		globalArtifactCache.mu.Lock()
		// Evict if cache has accumulated too many un-cleared events (defensive bound: 32 events)
		if len(globalArtifactCache.entries) > 32 {
			globalArtifactCache.evictOldestLocked()
		}
		if _, ok := globalArtifactCache.entries[cacheKey]; !ok {
			globalArtifactCache.entries[cacheKey] = make(map[string]*CachedArtifact)
		}
		globalArtifactCache.entries[cacheKey][cleanPath] = &CachedArtifact{
			Data:      data,
			CreatedAt: time.Now(),
		}
		globalArtifactCache.reads++
		globalArtifactCache.mu.Unlock()
	}

	return data, nil
}

func openAndReadArtifact(cleanPath string) ([]byte, error) {
	f, err := os.Open(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open artifact at %s: %w", cleanPath, err)
	}
	defer f.Close()

	return readBoundedArtifact(cleanPath, f)
}

func readBoundedArtifact(cleanPath string, r artifactReader) ([]byte, error) {
	beforeInfo, err := r.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to stat artifact at %s: %w", cleanPath, err)
	}
	if beforeInfo.IsDir() || !beforeInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("artifact at %s is not a regular file (mode: %v)", cleanPath, beforeInfo.Mode())
	}

	expectedSize := beforeInfo.Size()
	if expectedSize < 0 {
		return nil, fmt.Errorf("invalid negative artifact size for %s: %d", cleanPath, expectedSize)
	}
	if expectedSize > MaxArtifactSizeBytes {
		return nil, fmt.Errorf("oversized artifact: %s (size %d bytes exceeds provisional limit of %d bytes)",
			cleanPath, expectedSize, MaxArtifactSizeBytes)
	}

	// Preallocate exact buffer based on opened descriptor size
	data := make([]byte, expectedSize)
	if expectedSize > 0 {
		n, err := io.ReadFull(r, data)
		if err != nil || int64(n) != expectedSize {
			return nil, fmt.Errorf("incomplete artifact read at %s (read %d of %d bytes): %w", cleanPath, n, expectedSize, err)
		}
	}

	// Check if file grew past expected size or provisional limit during read
	var probe [1]byte
	probeN, probeErr := r.Read(probe[:])
	if probeN > 0 {
		if expectedSize >= MaxArtifactSizeBytes {
			return nil, fmt.Errorf("oversized artifact detected during read: %s", cleanPath)
		}
		return nil, fmt.Errorf("oversized artifact or concurrent growth detected during read: %s (expected %d bytes)", cleanPath, expectedSize)
	}
	if probeErr != nil && !errors.Is(probeErr, io.EOF) {
		return nil, fmt.Errorf("failed trailing read check for artifact at %s: %w", cleanPath, probeErr)
	}

	// Compare file metadata before and after reading to detect concurrent modification
	afterInfo, err := r.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to re-stat artifact after read at %s: %w", cleanPath, err)
	}
	if afterInfo.Size() != beforeInfo.Size() || !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Mode() != beforeInfo.Mode() {
		return nil, fmt.Errorf("artifact modified concurrently during read at %s (size %d->%d, modtime %v->%v, mode %v->%v)",
			cleanPath, beforeInfo.Size(), afterInfo.Size(),
			beforeInfo.ModTime(), afterInfo.ModTime(),
			beforeInfo.Mode(), afterInfo.Mode())
	}

	return data, nil
}

// ClearArtifactCache evicts all cached artifact buffers associated with a tenant and event ID.
// This is called via defer at the completion of Engine.Evaluate.
func ClearArtifactCache(tenantID, eventID string) {
	if tenantID == "" || eventID == "" {
		return
	}
	key := artifactCacheKey{tenantID: tenantID, eventID: eventID}
	globalArtifactCache.mu.Lock()
	delete(globalArtifactCache.entries, key)
	globalArtifactCache.mu.Unlock()
}

// ResetArtifactCache resets cache entries and statistics. Intended for testing.
func ResetArtifactCache() {
	globalArtifactCache.mu.Lock()
	globalArtifactCache.entries = make(map[artifactCacheKey]map[string]*CachedArtifact)
	globalArtifactCache.reads = 0
	globalArtifactCache.hits = 0
	globalArtifactCache.mu.Unlock()
}

// ArtifactCacheStats returns total disk reads and cache hits.
func ArtifactCacheStats() (reads, hits int) {
	globalArtifactCache.mu.Lock()
	r, h := globalArtifactCache.reads, globalArtifactCache.hits
	globalArtifactCache.mu.Unlock()
	return r, h
}

func (c *artifactCache) evictOldestLocked() {
	var oldestKey artifactCacheKey
	var oldestTime time.Time
	first := true

	for key, m := range c.entries {
		for _, entry := range m {
			if first || entry.CreatedAt.Before(oldestTime) {
				oldestTime = entry.CreatedAt
				oldestKey = key
				first = false
			}
			break
		}
	}

	if oldestKey != (artifactCacheKey{}) {
		delete(c.entries, oldestKey)
	}
}
