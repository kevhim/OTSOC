package main

import (
	"testing"

	"redcyberfox/agent/internal/config"
)

func TestResolveGroupWriterEnabled_DefaultsFalseAndHonorsOverrides(t *testing.T) {
	if resolveGroupWriterEnabled(nil, false, false) {
		t.Fatalf("expected false for nil config and unset flag")
	}
	if resolveGroupWriterEnabled(&config.Config{}, false, false) {
		t.Fatalf("expected false by default when config and flag omit group writer")
	}
	if !resolveGroupWriterEnabled(&config.Config{SQLiteGroupWriterEnabled: true}, false, false) {
		t.Fatalf("expected true when config enables sqlite_group_writer_enabled and CLI flag is unset")
	}
	if resolveGroupWriterEnabled(&config.Config{SQLiteGroupWriterEnabled: true}, true, false) {
		t.Fatalf("expected explicit CLI -sqlite-group-writer=false override to disable config opt-in")
	}
	if !resolveGroupWriterEnabled(&config.Config{SQLiteGroupWriterEnabled: false}, true, true) {
		t.Fatalf("expected explicit CLI -sqlite-group-writer=true override to enable group writer")
	}
}
