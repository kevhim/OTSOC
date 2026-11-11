//go:build cgo

package detection

import (
	"testing"
)

func TestLoadDynamicRules_DegradedStartupOnCompileError(t *testing.T) {
	dir := t.TempDir()

	// Valid rule
	c1 := []byte("rule ValidOne { condition: true }")
	h1 := writeRuleFile(t, dir, "valid.yar", c1)

	// Syntax error rule
	c2 := []byte("rule InvalidSyntax { strings: $a = /unclosed condition: true }")
	h2 := writeRuleFile(t, dir, "invalid.yar", c2)

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:     "RULE-VALID",
				File:   "valid.yar",
				SHA256: h1,
			},
			{
				ID:     "RULE-INVALID",
				File:   "invalid.yar",
				SHA256: h2,
			},
		},
	})

	rules, warnings, err := LoadDynamicRules(dir)
	if err != nil {
		t.Fatalf("expected bundle not to fail fatally on isolated compile error, got: %v", err)
	}

	if len(rules) != 1 {
		t.Fatalf("expected exactly 1 valid rule loaded, got %d", len(rules))
	}
	if rules[0].ID() != "RULE-VALID" {
		t.Fatalf("expected RULE-VALID to be loaded, got %s", rules[0].ID())
	}
	if len(warnings) != 1 {
		t.Fatalf("expected 1 warning for failed rule compilation, got %d", len(warnings))
	}
}
