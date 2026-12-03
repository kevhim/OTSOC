package config

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
)

func TestParseQuarantineEncryptionKey(t *testing.T) {
	if key, err := ParseQuarantineEncryptionKey(""); err != nil || key != nil {
		t.Fatalf("expected nil key for empty env, got key=%v err=%v", key, err)
	}

	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i + 1)
	}

	hexKey, err := ParseQuarantineEncryptionKey(hex.EncodeToString(raw))
	if err != nil || !bytes.Equal(hexKey, raw) {
		t.Fatalf("hex key parse mismatch: err=%v eq=%v", err, bytes.Equal(hexKey, raw))
	}

	b64Key, err := ParseQuarantineEncryptionKey(base64.StdEncoding.EncodeToString(raw))
	if err != nil || !bytes.Equal(b64Key, raw) {
		t.Fatalf("base64 key parse mismatch: err=%v eq=%v", err, bytes.Equal(b64Key, raw))
	}

	const badSecret = "DO_NOT_LEAK_THIS_INVALID_SECRET_VALUE"
	if _, err := ParseQuarantineEncryptionKey(badSecret); err == nil {
		t.Fatal("expected invalid key rejection")
	} else if strings.Contains(err.Error(), badSecret) {
		t.Fatalf("ParseQuarantineEncryptionKey error leaked secret input: %v", err)
	}
}

func TestLoadConfig_QuarantineEncryptionFlags(t *testing.T) {
	t.Setenv("QUARANTINE_ENCRYPTION_KEY", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	t.Setenv("QUARANTINE_REQUIRE_ENCRYPTION", "true")

	cfg := LoadConfig()
	if !cfg.RequireQuarantineEncrypt || len(cfg.QuarantineEncryptionKey) != 64 {
		t.Fatalf("expected RequireQuarantineEncrypt=true and 64-char hex key, got req=%v len=%d",
			cfg.RequireQuarantineEncrypt, len(cfg.QuarantineEncryptionKey))
	}

	t.Setenv("QUARANTINE_REQUIRE_ENCRYPTION", "1")
	cfg = LoadConfig()
	if !cfg.RequireQuarantineEncrypt {
		t.Fatal("expected QUARANTINE_REQUIRE_ENCRYPTION=1 to enable strict encryption")
	}

	t.Setenv("QUARANTINE_REQUIRE_ENCRYPTION", "false")
	cfg = LoadConfig()
	if cfg.RequireQuarantineEncrypt {
		t.Fatal("expected QUARANTINE_REQUIRE_ENCRYPTION=false to disable strict flag")
	}
}
