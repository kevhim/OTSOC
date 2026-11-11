//go:build cgo

package detection

import (
	"fmt"
	"time"
)

// LoadDynamicRules compiles validated YARA-X rules from the manifest in rulesDir.
// If rulesDir is empty, it returns nil, nil, nil.
// If the bundle manifest or files are invalid, untrusted, or tampered, an error is returned (bundle rejection).
// If individual rules have compilation errors, they are isolated and skipped with warnings logged,
// while remaining valid rules in the bundle are loaded (degraded startup policy).
// The compilation batch is bounded by CompilationTimeout.
func LoadDynamicRules(rulesDir string) ([]Rule, []string, error) {
	if rulesDir == "" {
		return nil, nil, nil
	}

	manifest, sources, err := LoadAndValidateManifest(rulesDir)
	if err != nil {
		return nil, nil, fmt.Errorf("YARA-X rule bundle validation failed: %w", err)
	}

	_ = manifest

	type compileResult struct {
		rules    []Rule
		warnings []string
		err      error
	}

	done := make(chan compileResult, 1)

	go func() {
		var res compileResult
		for _, src := range sources {
			rule, compileErr := NewYaraRule(
				src.Entry.ID,
				src.Entry.Version,
				src.Entry.Severity,
				src.Entry.Confidence,
				src.Entry.Reason,
				src.Entry.AttckEnterprise,
				src.Entry.AttckICS,
				src.Source,
			)
			if compileErr != nil {
				warn := fmt.Sprintf("failed to compile dynamic rule %s (%s): %v", src.Entry.ID, src.Entry.File, compileErr)
				res.warnings = append(res.warnings, warn)
				continue
			}
			res.rules = append(res.rules, rule)
		}
		done <- res
	}()

	select {
	case res := <-done:
		return res.rules, res.warnings, res.err
	case <-time.After(CompilationTimeout):
		return nil, nil, fmt.Errorf("YARA-X rule compilation exceeded maximum timeout (%v)", CompilationTimeout)
	}
}
