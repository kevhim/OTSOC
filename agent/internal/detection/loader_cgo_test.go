//go:build cgo

package detection

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/pkg/events"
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

func TestLoadDynamicRules_EndToEndNativeExecution(t *testing.T) {
	rulesDir := t.TempDir()

	// 1. Write a real YARA-X rule looking for an industrial payload signature
	ruleSource := []byte(`
rule OT_Malicious_Modbus_Override {
    meta:
        description = "Detects malicious Modbus function code override strings"
    strings:
        $payload = "MODBUS_FORCE_COIL_CRITICAL_OVERRIDE"
    condition:
        $payload
}
`)
	hash := writeRuleFile(t, rulesDir, "ot_modbus.yar", ruleSource)

	writeManifest(t, rulesDir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:              "YARA-ICS-MODBUS-001",
				Version:         "1.0",
				Severity:        "CRITICAL",
				Confidence:      98.5,
				File:            "ot_modbus.yar",
				SHA256:          hash,
				Reason:          "Malicious Modbus override pattern observed in artifact",
				AttckEnterprise: []string{"T1059"},
				AttckICS:        []string{"T0855"},
			},
		},
	})

	// 2. Load dynamic rules via loader
	rules, warnings, err := LoadDynamicRules(rulesDir)
	if err != nil {
		t.Fatalf("expected successful dynamic rule compilation, got: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings, got: %v", warnings)
	}
	if len(rules) != 1 {
		t.Fatalf("expected 1 rule compiled, got %d", len(rules))
	}

	// 3. Set up detection engine with both RealIOCExecRule and our dynamic YARA-X rule
	allRules := []Rule{
		&RealIOCExecRule{},
		rules[0],
	}
	store := &mockStorage{}
	engine := NewEngine(store, allRules)

	// 4. Create an artifact file containing the malicious payload
	artifactDir := t.TempDir()
	maliciousArtifact := filepath.Join(artifactDir, "payload.bin")
	if err := os.WriteFile(maliciousArtifact, []byte("PADDING_DATA_BEFORE_MODBUS_FORCE_COIL_CRITICAL_OVERRIDE_PADDING_AFTER"), 0600); err != nil {
		t.Fatalf("failed to create test artifact: %v", err)
	}

	// Harmless artifact
	harmlessArtifact := filepath.Join(artifactDir, "harmless.bin")
	if err := os.WriteFile(harmlessArtifact, []byte("STANDARD_PLC_TELEMETRY_DATA"), 0600); err != nil {
		t.Fatalf("failed to create harmless artifact: %v", err)
	}

	ctx := context.Background()

	// 5. Harmless event test -> should NOT generate finding
	harmlessEv := &events.CanonicalEvent{
		EventID:       "11111111-1111-1111-1111-111111111111",
		TenantID:      "tenant-test",
		SiteID:        "site-substation-1",
		OccurredAt:    time.Now().UTC(),
		Category:      "filesystem",
		Action:        "FILE_CREATE",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"file_path": harmlessArtifact,
		},
	}
	engine.Evaluate(ctx, harmlessEv)
	if len(store.stored) != 0 {
		t.Fatalf("expected 0 findings for harmless artifact, got %d", len(store.stored))
	}

	// 6. Malicious event test -> should evaluate artifact and generate finding
	maliciousEv := &events.CanonicalEvent{
		EventID:       "22222222-2222-2222-2222-222222222222",
		TenantID:      "tenant-test",
		SiteID:        "site-substation-1",
		OccurredAt:    time.Now().UTC(),
		Category:      "filesystem",
		Action:        "FILE_CREATE",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"file_path": maliciousArtifact,
		},
	}
	engine.Evaluate(ctx, maliciousEv)

	if len(store.stored) != 1 {
		t.Fatalf("expected exactly 1 finding stored, got %d", len(store.stored))
	}

	finding := store.stored[0]
	if finding.Category != "detection/finding" {
		t.Errorf("expected finding category 'detection/finding', got %s", finding.Category)
	}
	if finding.Severity != "CRITICAL" {
		t.Errorf("expected severity CRITICAL, got %s", finding.Severity)
	}
	if finding.RuleID != "YARA-ICS-MODBUS-001" {
		t.Errorf("expected RuleID YARA-ICS-MODBUS-001, got %v", finding.RuleID)
	}
	evidenceIDs, ok := finding.Metadata["evidence_event_ids"].([]string)
	if !ok || len(evidenceIDs) == 0 || evidenceIDs[0] != maliciousEv.EventID {
		t.Errorf("expected causal evidence linkage to event %s, got %v", maliciousEv.EventID, finding.Metadata["evidence_event_ids"])
	}
}
