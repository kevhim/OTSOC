package detection

import (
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

// CachedArtifact holds pre-read artifact bytes scoped to event evaluation.
type CachedArtifact struct {
	Data      []byte
	CreatedAt time.Time
}

type artifactCache struct {
	mu      sync.Mutex
	entries map[string]map[string]*CachedArtifact // eventID -> path -> CachedArtifact
	reads   int
	hits    int
}

var globalArtifactCache = &artifactCache{
	entries: make(map[string]map[string]*CachedArtifact),
}

// GetArtifactBytes returns the artifact bytes for a given path.
// When eventID is provided, subsequent calls for the same eventID and path retrieve
// the cached slice, avoiding repeated 50 MB disk I/O and heap allocations across multiple rules.
func GetArtifactBytes(eventID, path string) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("empty artifact path")
	}

	cleanPath := filepath.Clean(path)

	// 1. Fast-path cache lookup under lock
	if eventID != "" {
		globalArtifactCache.mu.Lock()
		if eventMap, ok := globalArtifactCache.entries[eventID]; ok {
			if cached, ok := eventMap[cleanPath]; ok {
				globalArtifactCache.hits++
				data := cached.Data
				globalArtifactCache.mu.Unlock()
				return data, nil
			}
		}
		globalArtifactCache.mu.Unlock()
	}

	// 2. Cache miss: Stat artifact with size validation
	fileInfo, err := os.Stat(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("failed to stat artifact at %s: %w", cleanPath, err)
	}

	if fileInfo.Size() > MaxArtifactSizeBytes {
		return nil, fmt.Errorf("oversized artifact: %s (size %d bytes exceeds provisional limit of %d bytes)",
			cleanPath, fileInfo.Size(), MaxArtifactSizeBytes)
	}

	f, err := os.Open(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open artifact at %s: %w", cleanPath, err)
	}
	defer f.Close()

	// Preallocate exact buffer based on file size to eliminate slice growth allocations
	data := make([]byte, fileInfo.Size())
	if fileInfo.Size() > 0 {
		n, err := io.ReadFull(io.LimitReader(f, MaxArtifactSizeBytes+1), data)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return nil, fmt.Errorf("failed to read artifact at %s: %w", cleanPath, err)
		}
		if int64(n) < fileInfo.Size() {
			data = data[:n]
		}
	}

	// Check if file grew past limit concurrently
	var probe [1]byte
	if n, _ := f.Read(probe[:]); n > 0 {
		return nil, fmt.Errorf("oversized artifact detected during read: %s", cleanPath)
	}

	// 3. Cache store
	if eventID != "" {
		globalArtifactCache.mu.Lock()
		// Evict if cache has accumulated too many un-cleared events (defensive bound: 32 events)
		if len(globalArtifactCache.entries) > 32 {
			globalArtifactCache.evictOldestLocked()
		}
		if _, ok := globalArtifactCache.entries[eventID]; !ok {
			globalArtifactCache.entries[eventID] = make(map[string]*CachedArtifact)
		}
		globalArtifactCache.entries[eventID][cleanPath] = &CachedArtifact{
			Data:      data,
			CreatedAt: time.Now(),
		}
		globalArtifactCache.reads++
		globalArtifactCache.mu.Unlock()
	}

	return data, nil
}

// ClearArtifactCache evicts all cached artifact buffers associated with an event ID.
// This is called via defer at the completion of Engine.Evaluate.
func ClearArtifactCache(eventID string) {
	if eventID == "" {
		return
	}
	globalArtifactCache.mu.Lock()
	delete(globalArtifactCache.entries, eventID)
	globalArtifactCache.mu.Unlock()
}

// ResetArtifactCache resets cache entries and statistics. Intended for testing.
func ResetArtifactCache() {
	globalArtifactCache.mu.Lock()
	globalArtifactCache.entries = make(map[string]map[string]*CachedArtifact)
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
	var oldestID string
	var oldestTime time.Time
	first := true

	for id, m := range c.entries {
		for _, entry := range m {
			if first || entry.CreatedAt.Before(oldestTime) {
				oldestTime = entry.CreatedAt
				oldestID = id
				first = false
			}
			break
		}
	}

	if oldestID != "" {
		delete(c.entries, oldestID)
	}
}
