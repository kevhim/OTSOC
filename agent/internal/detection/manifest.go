package detection

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	// MaxRulesLoaded bounds the total dynamic rules loaded into the engine.
	MaxRulesLoaded = 64

	// MaxRuleFileSizeBytes bounds individual rule file size to 256 KiB.
	MaxRuleFileSizeBytes = 256 * 1024

	// MaxManifestFileSizeBytes bounds the manifest.json file size to 512 KiB.
	MaxManifestFileSizeBytes = 512 * 1024

	// CompilationTimeout bounds the total compilation time for dynamic rules.
	CompilationTimeout = 5 * time.Second
)

var ruleIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// RuleManifest defines the cryptographic manifest file (manifest.json) required
// in any dynamic rules directory.
//
// Trust Boundary & Cryptographic Authentication Architecture:
// The SHA-256 digest in RuleEntry guarantees local file integrity against accidental
// corruption or unauthorized modification of rule files without manifest tampering.
// It does NOT provide cryptographic publisher authentication. An actor with write access
// to rules_dir can rewrite both manifest.json and the rule files. Cryptographic publisher
// authentication (e.g. Ed25519 signature verification against a trusted control-plane
// public key) is an explicit Phase 9 gate (RuleManifest.Signature).
// In Phase 4, dynamic rules directories must be owned by and restricted to root/Administrator
// filesystem permissions to prevent local privilege escalation or tampering.
type RuleManifest struct {
	ManifestVersion string      `json:"manifest_version"`
	GeneratedAt     string      `json:"generated_at,omitempty"`
	Signature       string      `json:"signature,omitempty"` // Reserved for Phase 9 PKI/Control Plane verification
	Rules           []RuleEntry `json:"rules"`
}

// RuleEntry defines an individual rule declaration within manifest.json.
type RuleEntry struct {
	File            string   `json:"file"`
	ID              string   `json:"id"`
	Version         string   `json:"version"`
	Severity        string   `json:"severity"`
	Confidence      float64  `json:"confidence"`
	SHA256          string   `json:"sha256"`
	Reason          string   `json:"reason,omitempty"`
	AttckEnterprise []string `json:"attck_enterprise,omitempty"`
	AttckICS        []string `json:"attck_ics,omitempty"`
}

// ValidatedRuleSource holds the validated rule metadata and source text ready for compilation.
type ValidatedRuleSource struct {
	Entry  RuleEntry
	Source string
}

// LoadAndValidateManifest inspects rulesDir, loads manifest.json, and validates all rule
// entries, sandboxing paths, enforcing size limits, and verifying SHA-256 digests.
// If manifest.json is missing, malformed, or has path traversal / duplicate IDs,
// the entire bundle is considered untrusted and rejected with an explicit error.
func LoadAndValidateManifest(rulesDir string) (*RuleManifest, []ValidatedRuleSource, error) {
	if rulesDir == "" {
		return nil, nil, nil
	}

	cleanDir := filepath.Clean(rulesDir)
	info, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, nil, fmt.Errorf("rules_dir inaccessible: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("rules_dir %s cannot be a symbolic link (rejected)", cleanDir)
	}
	if !info.IsDir() {
		return nil, nil, fmt.Errorf("rules_dir %s is not a directory", cleanDir)
	}

	manifestPath := filepath.Join(cleanDir, "manifest.json")
	mInfo, err := os.Lstat(manifestPath)
	if err != nil {
		return nil, nil, fmt.Errorf("manifest.json missing or inaccessible in %s: %w", cleanDir, err)
	}
	if mInfo.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("manifest.json in %s cannot be a symbolic link", cleanDir)
	}
	if mInfo.Size() > MaxManifestFileSizeBytes {
		return nil, nil, fmt.Errorf("manifest.json size (%d bytes) exceeds maximum allowable %d bytes", mInfo.Size(), MaxManifestFileSizeBytes)
	}

	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read manifest.json: %w", err)
	}

	var manifest RuleManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return nil, nil, fmt.Errorf("malformed manifest.json: %w", err)
	}

	if manifest.ManifestVersion != "1.0" {
		return nil, nil, fmt.Errorf("unsupported manifest_version %q (expected 1.0)", manifest.ManifestVersion)
	}

	if len(manifest.Rules) == 0 {
		return nil, nil, errors.New("manifest.json contains no rule declarations")
	}
	if len(manifest.Rules) > MaxRulesLoaded {
		return nil, nil, fmt.Errorf("manifest declares %d rules, exceeding maximum allowable limit of %d", len(manifest.Rules), MaxRulesLoaded)
	}

	seenIDs := make(map[string]bool)
	seenFiles := make(map[string]bool)
	validated := make([]ValidatedRuleSource, 0, len(manifest.Rules))

	for idx, r := range manifest.Rules {
		if r.ID == "" || !ruleIDPattern.MatchString(r.ID) {
			return nil, nil, fmt.Errorf("rule #%d has invalid ID %q (must be alphanumeric, hyphens, or underscores)", idx, r.ID)
		}
		if seenIDs[r.ID] {
			return nil, nil, fmt.Errorf("duplicate rule ID %q detected in manifest", r.ID)
		}
		seenIDs[r.ID] = true

		if r.File == "" {
			return nil, nil, fmt.Errorf("rule %s has empty file path", r.ID)
		}
		// Strict path sandboxing: only bare filenames within the directory are permitted.
		// Reject path traversal (..), forward/backward slashes, and volume separators.
		if filepath.IsAbs(r.File) || strings.ContainsAny(r.File, `/\:`) || r.File == "." || r.File == ".." {
			return nil, nil, fmt.Errorf("rule %s specifies illegal file path %q (path traversal forbidden)", r.ID, r.File)
		}
		if !strings.HasSuffix(strings.ToLower(r.File), ".yar") && !strings.HasSuffix(strings.ToLower(r.File), ".yara") {
			return nil, nil, fmt.Errorf("rule %s specifies file %q without .yar or .yara extension", r.ID, r.File)
		}
		if seenFiles[r.File] {
			return nil, nil, fmt.Errorf("duplicate rule file %q declared in manifest", r.File)
		}
		seenFiles[r.File] = true

		if len(r.SHA256) != 64 {
			return nil, nil, fmt.Errorf("rule %s specifies invalid sha256 checksum length (%d hex chars)", r.ID, len(r.SHA256))
		}
		if _, err := hex.DecodeString(r.SHA256); err != nil {
			return nil, nil, fmt.Errorf("rule %s specifies non-hexadecimal sha256 checksum %q: %w", r.ID, r.SHA256, err)
		}

		ruleFilePath := filepath.Join(cleanDir, r.File)
		fInfo, err := os.Lstat(ruleFilePath)
		if err != nil {
			return nil, nil, fmt.Errorf("rule file %s for rule %s inaccessible: %w", r.File, r.ID, err)
		}
		if fInfo.Mode()&os.ModeSymlink != 0 {
			return nil, nil, fmt.Errorf("rule file %s for rule %s is a symbolic link (rejected)", r.File, r.ID)
		}
		if fInfo.Size() > MaxRuleFileSizeBytes {
			return nil, nil, fmt.Errorf("rule file %s size (%d bytes) exceeds maximum limit of %d bytes", r.File, fInfo.Size(), MaxRuleFileSizeBytes)
		}

		content, err := os.ReadFile(ruleFilePath)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read rule file %s: %w", r.File, err)
		}

		hasher := sha256.New()
		hasher.Write(content)
		actualHash := hex.EncodeToString(hasher.Sum(nil))

		if !strings.EqualFold(actualHash, r.SHA256) {
			return nil, nil, fmt.Errorf("SHA-256 digest mismatch for rule %s (%s): declared %s, computed %s", r.ID, r.File, r.SHA256, actualHash)
		}

		if r.Severity == "" {
			r.Severity = "WARNING"
		}
		if r.Confidence <= 0 || r.Confidence > 100 {
			r.Confidence = 100.0
		}
		if r.Version == "" {
			r.Version = "1.0"
		}

		validated = append(validated, ValidatedRuleSource{
			Entry:  r,
			Source: string(content),
		})
	}

	return &manifest, validated, nil
}
