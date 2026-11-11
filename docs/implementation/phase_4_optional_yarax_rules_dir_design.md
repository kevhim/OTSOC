# Phase 4 — Optional Endpoint YARA-X Rule Loading Architecture & Design Specification (`--rules-dir`)

## 1. Executive Summary & Objective

The RedCyberFox endpoint agent currently evaluates hardcoded deterministic rules (`RealIOCExecRule`) compiled directly into the binary. While `agent/internal/integration/workload_detection_yarax_test.go` exercises native YARA-X compilation and scanning as a component-level test, the production binary `agent/cmd/endpoint/main.go` has no mechanism to ingest, compile, and execute dynamic YARA-X rule definitions from the local filesystem.

This document specifies the architecture, operational boundaries, security controls, and verification criteria for an opt-in CLI flag (`-rules-dir`) and configuration directive (`rules_dir`) in the production endpoint.

---

## 2. Architectural Boundaries & Non-Negotiable Invariants

1. **Passive OT Safety & Low-Spec Bounding**: Rule compilation occurs strictly once at agent startup. No dynamic runtime recompilation, JIT compilation, or file-watcher reloading occurs during event ingestion.
2. **Deterministic Baseline Preservation**: `RealIOCExecRule` (`LOCAL-IOC-EXEC-001`, pure Go) remains unconditionally active. Dynamic YARA-X rules supplement, but never replace or disable, built-in pure-Go deterministic rules.
3. **CGO & Non-CGO Portability**: Systems lacking 64-bit C toolchains or `libyara_x_capi` must compile cleanly with `CGO_ENABLED=0`. When CGO is disabled, `rules_dir` emits an explicit warning and skips YARA compilation without crashing or terminating the endpoint.
4. **Isolated Scan Root**: Rule files must reside exclusively within the configured directory. Path traversal (`..`) and symlink escapes outside the allowed directory are strictly rejected.
5. **Panic & Failure Containment**: A syntax or compilation failure in an optional dynamic rule must never cause the endpoint agent to crash or fail silently. The failure policy must be explicitly configured and testable.

---

## 3. Rule Directory Structure & Manifest Model

### Directory Layout
```
/etc/redcyberfox/rules.d/ (or C:\Program Files\RedCyberFox\rules.d\)
├── manifest.json            # Cryptographic integrity manifest (mandatory)
├── mimikatz.yar             # YARA-X rule definition
└── webshell_drop.yar        # YARA-X rule definition
```

### Manifest Schema (`manifest.json`)
```json
{
  "manifest_version": "1.0",
  "generated_at": "2026-11-11T12:00:00Z",
  "rules": [
    {
      "file": "mimikatz.yar",
      "id": "YARA-MIMIKATZ-001",
      "version": "1.0",
      "severity": "CRITICAL",
      "confidence": 95.0,
      "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      "attck_enterprise": ["T1003"],
      "attck_ics": []
    }
  ]
}
```

---

## 4. Security & Resource Bounding Controls

| Guardrail | Enforcement Limit | Rationale / Threat Mitigated |
| :--- | :--- | :--- |
| **Max Single Rule Size** | 256 KiB (`262,144` bytes) | Prevents runaway memory allocation during source parsing. |
| **Max Total Rules Loaded** | 64 rules | Bounds compiled `yara_x.Rules` memory footprint on low-spec edge nodes. |
| **Max Evaluated Artifact** | 50 MiB (`52,428,800` bytes) | Matches existing `yara_rule.go:MaxArtifactSizeBytes`. |
| **Integrity Verification** | Strict SHA-256 match | Prevents local tampering or unauthorized modification of rule definitions. |
| **Filesystem Traversal** | Rejects symlinks & `..` | Prevents unauthorized file access outside configured rule directory. |
| **Compilation Timeout** | 5.0 seconds total | Prevents startup lockup on catastrophic backtracking regex patterns. |

---

## 5. Decision Items Requiring Architectural Consensus

### Decision 1: Manifest Requirement vs. Ad-hoc `.yar` Scanning
- **Option A (Recommended)**: Require `manifest.json` with cryptographic SHA-256 hashes and explicit metadata (`severity`, `confidence`, `attck_enterprise`). Files not listed in the manifest or failing SHA-256 verification are rejected.
- **Option B (Ad-hoc)**: Scan directory for any `*.yar` file, deriving rule ID and metadata from comments or filenames.
- *Recommendation*: **Option A**. In industrial/OT environments, running unauthenticated detection rules on edge sensors violates integrity guarantees (NIST SP 800-82 / IEC 62443).

### Decision 2: Rule Compilation Failure Policy
- **Option A (Strict Fail-Stop)**: If any rule in `manifest.json` fails compilation or hash verification, the agent refuses to start and logs a fatal error.
- **Option B (Fail-Isolated / Degraded Start - Recommended)**: The agent logs an explicit error for the failed rule, skips it, loads all valid rules, and records an observable diagnostic health counter (`rules_failed_total`).
- *Recommendation*: **Option B with configurable flag**. Agent observability must not sacrifice endpoint process/network monitoring because a single rule has a syntax error.

### Decision 3: CLI Flag Precedence
- **Policy**: If both `agent.json:rules_dir` and CLI `-rules-dir` are provided, the CLI flag strictly overrides the configuration file.

---

## 6. Implementation Plan & File Additions

1. **Configuration**:
   - Update `agent/internal/config/config.go` to add `RulesDir string` with path validation.
2. **Rule Loader Module**:
   - Create `agent/internal/detection/loader.go`: Manifest deserialization, SHA-256 verification, and path boundary validation.
   - Create `agent/internal/detection/loader_cgo.go`: `//go:build cgo` implementation compiling validated sources into `*YaraRule`.
   - Create `agent/internal/detection/loader_nocgo.go`: `//go:build !cgo` stub returning `nil` and logging operational warnings.
3. **Endpoint Integration**:
   - Update `agent/cmd/endpoint/main.go` with flag `-rules-dir` and loader invocation.
4. **Unit & Integration Tests**:
   - `agent/internal/detection/loader_test.go`: Tests for missing manifest, mismatched SHA-256, oversized rule files, symlink escapes, syntax errors, and successful multi-rule compilation.

