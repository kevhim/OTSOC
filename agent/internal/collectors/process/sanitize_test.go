package process

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeCommandLineArgs_RedactsSecrets(t *testing.T) {
	args := []string{
		"/usr/bin/mysql",
		"-u", "root",
		"--password", "supersecret123",
		"--PASSWORD=caseSecret456",
		"-p", "shortFlagSecret789",
		"-pattachedSecret000",
		"--token=tok_abc_123",
		"PgPaSsWoRd=dbpass",
		"https://admin:mysecret@db.internal:5432/ot",
		"--label=hello 世界",
		"--verbose",
	}

	sanitized, redacted, truncated, origBytes := SanitizeCommandLineArgs(args)
	if !redacted {
		t.Fatalf("expected redacted=true")
	}
	if truncated {
		t.Fatalf("expected truncated=false")
	}
	if origBytes == 0 {
		t.Fatalf("expected origBytes > 0")
	}

	joined := strings.Join(sanitized, " ")
	for _, secret := range []string{"supersecret123", "caseSecret456", "shortFlagSecret789", "attachedSecret000", "tok_abc_123", "dbpass", "mysecret"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("secret %q leaked in sanitized args: %s", secret, joined)
		}
	}
	if !strings.Contains(joined, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder in %s", joined)
	}
	if !strings.Contains(joined, "hello 世界") {
		t.Fatalf("expected non-secret unicode arg to be preserved, got %s", joined)
	}
}

func TestSanitizeCommandLineArgs_PreservesNonSecretShortP(t *testing.T) {
	cases := [][]string{
		{"ssh", "-p", "22", "user@host"},
		{"ps", "-p", "1234"},
		{"docker", "run", "-p", "8080:80", "nginx:latest"},
	}
	for _, args := range cases {
		sanitized, redacted, _, _ := SanitizeCommandLineArgs(args)
		if redacted {
			t.Fatalf("expected non-secret command %v not to be redacted, got %v", args, sanitized)
		}
	}
}

func TestSanitizeCommandLineArgs_TruncatesOversizedUTF8Safely(t *testing.T) {
	bigArg := strings.Repeat("世", (MaxCommandLineBytes/3)+2048)
	args := []string{"/usr/bin/big", bigArg}

	sanitized, _, truncated, origBytes := SanitizeCommandLineArgs(args)
	if !truncated {
		t.Fatalf("expected truncated=true for oversized command line")
	}
	if origBytes <= MaxCommandLineBytes {
		t.Fatalf("expected origBytes > %d, got %d", MaxCommandLineBytes, origBytes)
	}
	b, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	if len(b) > MaxCommandLineBytes {
		t.Fatalf("expected serialized size <= %d, got %d", MaxCommandLineBytes, len(b))
	}
	if !utf8.Valid(b) {
		t.Fatalf("expected valid UTF-8 after truncation")
	}
}
