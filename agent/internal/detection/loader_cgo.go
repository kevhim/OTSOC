//go:build cgo

package detection

import (
	"fmt"
	"log"
	"time"
)

// LoadDynamicRules compiles validated YARA-X rules from the manifest in rulesDir.
// If rulesDir is empty, it returns nil, nil, nil.
// If the bundle manifest or files are invalid, untrusted, or tampered, an error is returned (bundle rejection).
// If individual rules have compilation errors, they are isolated and skipped with warnings logged,
// while remaining valid rules in the bundle are loaded (degraded startup policy).
// The compilation batch is bounded by CompilationTimeout.
//
// CGO / Native Compilation Non-Preemption Boundary:
// Foreign C/Rust functions (yrx_compiler_add_source, yrx_compiler_build) execute on an unmanaged
// OS thread via CGO. The Go runtime cannot asynchronously preempt or terminate an in-flight
// foreign function without violating memory safety and corrupting the C runtime.
// To prevent resource exhaustion:
//  1. NewYaraRule enables ErrorOnSlowPattern and ErrorOnSlowLoop, causing the native compiler to
//     reject pathological or catastrophic regexes/loops before compilation can stall.
//  2. CompilationTimeout serves as an authoritative wait deadline for the caller. If compilation
//     exceeds this deadline, LoadDynamicRules returns an explicit timeout error rather than hanging endpoint startup.
//  3. The done channel is buffered (capacity 1) ensuring late completion does not block or leak the worker goroutine.
func LoadDynamicRules(rulesDir string) ([]Rule, []string, error) {
	if rulesDir == "" {
		return nil, nil, nil
	}

	manifest, sources, err := LoadAndValidateManifest(rulesDir)
	if err != nil {
		return nil, nil, fmt.Errorf("YARA-X rule bundle validation failed: %w", err)
	}

	_ = manifest

	// Informational notice regarding trust boundary: SHA-256 confirms file integrity against
	// manifest declarations, but publisher authentication is deferred to Phase 9 PKI.
	log.Printf("[Detection Loader] Rule bundle integrity verified via SHA-256 (%d rules in %s). Cryptographic publisher authentication is deferred to Phase 9 PKI.",
		len(sources), rulesDir)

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
