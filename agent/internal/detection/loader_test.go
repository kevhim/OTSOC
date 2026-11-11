package detection

import (
	"strings"
	"testing"
)

func TestLoadDynamicRules_EmptyDir(t *testing.T) {
	rules, warnings, err := LoadDynamicRules("")
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
	if rules != nil || warnings != nil {
		t.Fatalf("expected nil rules and warnings")
	}
}

func TestLoadDynamicRules_InaccessibleDir(t *testing.T) {
	_, _, err := LoadDynamicRules("nonexistent_directory_99999")
	if err == nil {
		t.Fatalf("expected error for nonexistent directory")
	}
	if !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("expected bundle validation failure, got: %v", err)
	}
}

func TestLoadDynamicRules_ValidBundle(t *testing.T) {
	dir := t.TempDir()
	c1 := []byte("rule TestValid { condition: true }")
	h1 := writeRuleFile(t, dir, "test.yar", c1)

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:       "RULE-TEST-01",
				File:     "test.yar",
				SHA256:   h1,
				Severity: "HIGH",
			},
		},
	})

	rules, warnings, err := LoadDynamicRules(dir)
	if err != nil {
		t.Fatalf("expected no bundle-level error, got: %v", err)
	}

	// In CGO builds: 1 rule loaded, 0 warnings.
	// In non-CGO builds: 0 rules loaded, 1 warning explaining CGO is disabled.
	if len(rules) == 0 {
		if len(warnings) == 0 {
			t.Fatalf("expected warning when 0 rules loaded in non-CGO build")
		}
		if !strings.Contains(warnings[0], "CGO/native YARA-X is disabled") {
			t.Fatalf("expected CGO disabled warning, got: %v", warnings[0])
		}
	} else {
		if len(rules) != 1 {
			t.Fatalf("expected 1 compiled rule, got %d", len(rules))
		}
		if rules[0].ID() != "RULE-TEST-01" {
			t.Fatalf("expected rule ID RULE-TEST-01, got %s", rules[0].ID())
		}
	}
}
