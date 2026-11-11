//go:build !cgo

package detection

import (
	"fmt"
	"log"
)

// LoadDynamicRules validates the manifest in rulesDir when CGO is disabled.
// Since native YARA-X compilation requires CGO, no rules are compiled, and an explicit
// warning is returned so the agent never silently claims dynamic YARA-X rules are active.
// Bundle-level validation (manifest schema, SHA-256 integrity, path sandboxing) still runs
// to ensure invalid or tampered directories are rejected.
func LoadDynamicRules(rulesDir string) ([]Rule, []string, error) {
	if rulesDir == "" {
		return nil, nil, nil
	}

	manifest, sources, err := LoadAndValidateManifest(rulesDir)
	if err != nil {
		return nil, nil, fmt.Errorf("YARA-X rule bundle validation failed: %w", err)
	}

	_ = manifest

	log.Printf("[Detection Loader] Rule bundle integrity verified via SHA-256 (%d rules in %s). Cryptographic publisher authentication is deferred to Phase 9 PKI.",
		len(sources), rulesDir)

	warning := fmt.Sprintf("YARA-X dynamic rules directory configured (%s), but CGO/native YARA-X is disabled in this binary. Dynamic rules skipped.", rulesDir)
	return nil, []string{warning}, nil
}
