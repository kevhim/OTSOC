package detection

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sha256Hex(data []byte) string {
	h := sha256.New()
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func writeRuleFile(t *testing.T, dir, filename string, content []byte) string {
	t.Helper()
	p := filepath.Join(dir, filename)
	if err := os.WriteFile(p, content, 0600); err != nil {
		t.Fatalf("failed to write rule file %s: %v", filename, err)
	}
	return sha256Hex(content)
}

func writeManifest(t *testing.T, dir string, m *RuleManifest) {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("failed to marshal manifest: %v", err)
	}
	p := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(p, data, 0600); err != nil {
		t.Fatalf("failed to write manifest.json: %v", err)
	}
}

func TestManifest_EmptyRulesDirReturnsNil(t *testing.T) {
	manifest, sources, err := LoadAndValidateManifest("")
	if err != nil {
		t.Fatalf("expected nil error for empty rulesDir, got: %v", err)
	}
	if manifest != nil || sources != nil {
		t.Fatalf("expected nil manifest and sources for empty rulesDir")
	}
}

func TestManifest_MissingOrInvalidDirectory(t *testing.T) {
	_, _, err := LoadAndValidateManifest("nonexistent_rules_dir_12345")
	if err == nil || !strings.Contains(err.Error(), "rules_dir inaccessible") {
		t.Fatalf("expected error for nonexistent directory, got: %v", err)
	}

	tmpFile := filepath.Join(t.TempDir(), "not_a_dir.txt")
	if err := os.WriteFile(tmpFile, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _, err = LoadAndValidateManifest(tmpFile)
	if err == nil || !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("expected error when path is not a directory, got: %v", err)
	}
}

func TestManifest_MissingOrMalformedManifestFile(t *testing.T) {
	dir := t.TempDir()
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "manifest.json missing") {
		t.Fatalf("expected error for missing manifest.json, got: %v", err)
	}

	// Malformed JSON
	mPath := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(mPath, []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _, err = LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "malformed manifest.json") {
		t.Fatalf("expected error for malformed manifest.json, got: %v", err)
	}
}

func TestManifest_UnsupportedVersionOrEmptyRules(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "2.0",
		Rules:           []RuleEntry{{ID: "R1"}},
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "unsupported manifest_version") {
		t.Fatalf("expected error for unsupported version, got: %v", err)
	}

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules:           []RuleEntry{},
	})
	_, _, err = LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "contains no rule declarations") {
		t.Fatalf("expected error for empty rules, got: %v", err)
	}
}

func TestManifest_ExceedsMaxRulesLoaded(t *testing.T) {
	dir := t.TempDir()
	rules := make([]RuleEntry, MaxRulesLoaded+1)
	for i := 0; i <= MaxRulesLoaded; i++ {
		rules[i] = RuleEntry{
			File: fmt.Sprintf("rule_%d.yar", i),
			ID:   fmt.Sprintf("RULE_%d", i),
		}
	}
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules:           rules,
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "exceeding maximum allowable limit") {
		t.Fatalf("expected error for exceeding MaxRulesLoaded, got: %v", err)
	}
}

func TestManifest_InvalidRuleIDOrDuplicates(t *testing.T) {
	dir := t.TempDir()
	ruleContent := []byte("rule Test { condition: true }")
	hash := writeRuleFile(t, dir, "test.yar", ruleContent)

	// Invalid characters in ID
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "INVALID ID WITH SPACES", File: "test.yar", SHA256: hash},
		},
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "invalid ID") {
		t.Fatalf("expected error for invalid ID, got: %v", err)
	}

	// Duplicate ID
	hash2 := writeRuleFile(t, dir, "test2.yar", ruleContent)
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "DUP-ID", File: "test.yar", SHA256: hash},
			{ID: "DUP-ID", File: "test2.yar", SHA256: hash2},
		},
	})
	_, _, err = LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "duplicate rule ID") {
		t.Fatalf("expected error for duplicate ID, got: %v", err)
	}
}

func TestManifest_PathTraversalAndIllegalPaths(t *testing.T) {
	traversals := []string{
		"../escape.yar",
		`..\escape.yar`,
		"/etc/passwd.yar",
		`C:\windows\system32\calc.yar`,
		"subdir/rule.yar",
		"subdir\\rule.yar",
		".",
		"..",
		"rule.txt",
	}

	for _, p := range traversals {
		t.Run("path_"+p, func(t *testing.T) {
			dir := t.TempDir()
			writeManifest(t, dir, &RuleManifest{
				ManifestVersion: "1.0",
				Rules: []RuleEntry{
					{
						ID:     "TRAVERSAL-001",
						File:   p,
						SHA256: strings.Repeat("0", 64),
					},
				},
			})
			_, _, err := LoadAndValidateManifest(dir)
			if err == nil {
				t.Fatalf("expected path traversal or invalid extension to be rejected for %q", p)
			}
		})
	}
}

func TestManifest_DuplicateFilesDeclared(t *testing.T) {
	dir := t.TempDir()
	content := []byte("rule Test { condition: true }")
	hash := writeRuleFile(t, dir, "test.yar", content)

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "RULE-A", File: "test.yar", SHA256: hash},
			{ID: "RULE-B", File: "test.yar", SHA256: hash},
		},
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "duplicate rule file") {
		t.Fatalf("expected error for duplicate rule file, got: %v", err)
	}
}

func TestManifest_InvalidSHA256OrTamperedContent(t *testing.T) {
	dir := t.TempDir()
	content := []byte("rule Test { condition: true }")
	hash := writeRuleFile(t, dir, "test.yar", content)

	// Bad length
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "RULE-1", File: "test.yar", SHA256: "tooshort"},
		},
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "invalid sha256 checksum length") {
		t.Fatalf("expected error for bad SHA256 length, got: %v", err)
	}

	// Non-hex string of length 64
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "RULE-1", File: "test.yar", SHA256: strings.Repeat("z", 64)},
		},
	})
	_, _, err = LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "non-hexadecimal sha256 checksum") {
		t.Fatalf("expected error for non-hexadecimal SHA256, got: %v", err)
	}

	// Corrupted hash / tampering
	corruptedHash := strings.Repeat("a", 64)
	if corruptedHash == hash {
		corruptedHash = strings.Repeat("b", 64)
	}
	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "RULE-1", File: "test.yar", SHA256: corruptedHash},
		},
	})
	_, _, err = LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "SHA-256 digest mismatch") {
		t.Fatalf("expected error for digest mismatch, got: %v", err)
	}
}

func TestManifest_OversizedRuleFile(t *testing.T) {
	dir := t.TempDir()
	oversized := make([]byte, MaxRuleFileSizeBytes+1)
	hash := writeRuleFile(t, dir, "oversized.yar", oversized)

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{ID: "RULE-OVERSIZE", File: "oversized.yar", SHA256: hash},
		},
	})
	_, _, err := LoadAndValidateManifest(dir)
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum limit") {
		t.Fatalf("expected error for oversized rule file, got: %v", err)
	}
}

func TestManifest_ValidSingleAndMultiRules(t *testing.T) {
	dir := t.TempDir()
	c1 := []byte("rule Mimikatz { strings: $a = \"mimikatz\" condition: $a }")
	h1 := writeRuleFile(t, dir, "mimikatz.yar", c1)

	c2 := []byte("rule Webshell { strings: $a = \"eval(base64_decode\" condition: $a }")
	h2 := writeRuleFile(t, dir, "webshell.yar", c2)

	writeManifest(t, dir, &RuleManifest{
		ManifestVersion: "1.0",
		Rules: []RuleEntry{
			{
				ID:              "RULE-MIMI-01",
				File:            "mimikatz.yar",
				SHA256:          h1,
				Severity:        "CRITICAL",
				Confidence:      95.0,
				AttckEnterprise: []string{"T1003"},
			},
			{
				ID:     "RULE-WEB-01",
				File:   "webshell.yar",
				SHA256: h2,
				// omit severity, confidence, version to verify defaults
			},
		},
	})

	m, sources, err := LoadAndValidateManifest(dir)
	if err != nil {
		t.Fatalf("expected successful validation, got: %v", err)
	}
	if len(m.Rules) != 2 || len(sources) != 2 {
		t.Fatalf("expected 2 rules and sources, got %d and %d", len(m.Rules), len(sources))
	}

	// Verify defaults
	if sources[1].Entry.Severity != "WARNING" {
		t.Errorf("expected default severity WARNING, got %s", sources[1].Entry.Severity)
	}
	if sources[1].Entry.Confidence != 100.0 {
		t.Errorf("expected default confidence 100.0, got %f", sources[1].Entry.Confidence)
	}
	if sources[1].Entry.Version != "1.0" {
		t.Errorf("expected default version 1.0, got %s", sources[1].Entry.Version)
	}
	if sources[0].Source != string(c1) || sources[1].Source != string(c2) {
		t.Fatalf("rule source content mismatch")
	}
}

func TestManifest_DirectorySymlinkRejection(t *testing.T) {
	dir := t.TempDir()
	subDir := filepath.Join(dir, "actual_rules")
	if err := os.Mkdir(subDir, 0700); err != nil {
		t.Fatal(err)
	}
	symlinkPath := filepath.Join(dir, "symlinked_rules")
	err := os.Symlink(subDir, symlinkPath)
	if err != nil {
		t.Skip("symlinks not supported without admin privileges on this environment")
	}

	_, _, err = LoadAndValidateManifest(symlinkPath)
	if err == nil || !strings.Contains(err.Error(), "cannot be a symbolic link") {
		t.Fatalf("expected symlinked directory to be rejected, got: %v", err)
	}
}
