//go:build cgo

package detection

import (
	"errors"
	"fmt"
	"time"

	yara_x "github.com/VirusTotal/yara-x/go"
	"redcyberfox/pkg/events"
)

// PerRuleScanTimeout sets a best-effort scanner timeout per individual rule evaluation.
// YARA-X (github.com/VirusTotal/yara-x/go v1.20.0) rounds durations up to whole seconds
// and checks timeouts against a coarse 1 Hz global heartbeat tick; this does not guarantee
// a hard real-time execution deadline or a specific minimum execution floor. Setting 2s
// avoids immediate aliasing onto a single 1s heartbeat tick under multi-rule cache workloads
// while remaining below DefaultMaxCumulativeScanDuration (2.5s).
const PerRuleScanTimeout = 2 * time.Second

// YaraRule is a local detection rule that evaluates artifacts using YARA-X.
//
// Lifecycle:
// 1. Rule definition (source code) is provided.
// 2. The rule is compiled exactly once during instantiation (NewYaraRule).
// 3. The compiled yara_x.Rules representation is retained.
// 4. For each telemetry event, Evaluate creates a lightweight Scanner and evaluates the bounded artifact.
type YaraRule struct {
	id              string
	version         string
	severity        string
	confidence      float64
	reason          string
	attckEnterprise []string
	attckICS        []string

	compiledRules *yara_x.Rules
}

// NewYaraRule compiles the provided YARA source and returns a deterministic, reusable YaraRule.
// Slow patterns and slow loops are rejected by the compiler to prevent catastrophic scanning denial of service.
// Include directives are disabled to enforce file-sandboxing invariants.
func NewYaraRule(id, version, severity string, confidence float64, reason string, attckEnt, attckICS []string, yaraSource string) (*YaraRule, error) {
	compiler, err := yara_x.NewCompiler(
		yara_x.EnableIncludes(false),
		yara_x.ErrorOnSlowPattern(true),
		yara_x.ErrorOnSlowLoop(true),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create YARA-X compiler: %w", err)
	}

	err = compiler.AddSource(yaraSource)
	if err != nil {
		return nil, fmt.Errorf("failed to compile YARA rule source: %w", err)
	}

	rules := compiler.Build()

	return &YaraRule{
		id:              id,
		version:         version,
		severity:        severity,
		confidence:      confidence,
		reason:          reason,
		attckEnterprise: attckEnt,
		attckICS:        attckICS,
		compiledRules:   rules,
	}, nil
}

func (r *YaraRule) ID() string {
	return r.id
}

func (r *YaraRule) Version() string {
	return r.version
}

func (r *YaraRule) Severity() string {
	return r.severity
}

func (r *YaraRule) Confidence() float64 {
	return r.confidence
}

func (r *YaraRule) Reason() string {
	return r.reason
}

func (r *YaraRule) AttckEnterprise() []string {
	return r.attckEnterprise
}

func (r *YaraRule) AttckICS() []string {
	return r.attckICS
}

func (r *YaraRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	if ev.Metadata == nil {
		return false, nil
	}

	var artifactPath string

	// Artifact sources - Deterministic Precedence:
	// 1. file_path (primary)
	// 2. executable_path (fallback)
	// Maximum artifacts evaluated per event remains strictly bounded to 1.
	if path, ok := ev.Metadata["file_path"].(string); ok && path != "" {
		artifactPath = path
	} else if path, ok := ev.Metadata["executable_path"].(string); ok && path != "" {
		artifactPath = path
	} else {
		// No actionable artifact path
		return false, nil
	}

	return r.evaluateFile(ev.TenantID, ev.EventID, artifactPath)
}

func (r *YaraRule) evaluateFile(tenantID, eventID, path string) (bool, error) {
	data, err := GetArtifactBytes(tenantID, eventID, path)
	if err != nil {
		return false, err
	}

	scanner := yara_x.NewScanner(r.compiledRules)
	defer scanner.Destroy()
	scanner.SetTimeout(PerRuleScanTimeout)

	matches, err := scanner.Scan(data)
	if err != nil {
		return false, mapYaraScanError(path, err)
	}

	// Any match yields a finding for this single rule
	if matches != nil && len(matches.MatchingRules()) > 0 {
		return true, nil
	}

	return false, nil
}

func mapYaraScanError(path string, err error) error {
	if errors.Is(err, yara_x.ErrTimeout) {
		return fmt.Errorf("%w: YARA-X scanner aborted on artifact %s: %w", ErrRuleScanTimeout, path, err)
	}
	return fmt.Errorf("YARA-X evaluation failed on artifact %s: %w", path, err)
}
