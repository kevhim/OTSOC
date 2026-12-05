package detection

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestSlice4_LookupAndGetDurableScanStatus_OutcomeDistinction(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "det_slice4_outcomes.db")
	st := storage.NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	evScanned := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000005101",
		TenantID:      "tenant-det",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "proc",
		Category:      "process",
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	evInterrupted := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000005102",
		TenantID:      "tenant-det",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "proc",
		Category:      "process",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	for _, ev := range []*events.CanonicalEvent{evScanned, evInterrupted} {
		if err := st.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	if err := RecordDurableScanStatus(ctx, st, &ScanResult{
		Status:             StatusFailed,
		SourceEventID:      evScanned.EventID,
		TenantID:           evScanned.TenantID,
		DeviceID:           evScanned.DeviceID,
		StreamGenerationID: evScanned.StreamGenerationID,
		SeqNo:              evScanned.SeqNo,
		TotalRules:         2,
		RulesEvaluated:     1,
		ScanDuration:       5 * time.Millisecond,
		Errors:             []string{"eval failed"},
	}); err != nil {
		t.Fatal(err)
	}

	// Scanned status carries stream coordinates cleanly and survives source event RemoveEvent.
	if err := st.RemoveEvent(ctx, evScanned.EventID); err != nil {
		t.Fatal(err)
	}
	lkFound, err := LookupDurableScanStatus(ctx, st, "tenant-det", evScanned.EventID)
	if err != nil || lkFound.Outcome != interfaces.ScanStatusOutcomeFound || lkFound.StatusAcked {
		t.Fatalf("expected FOUND unacked status after RemoveEvent, got %+v err=%v", lkFound, err)
	}

	gotRes, err := GetDurableScanStatus(ctx, st, "tenant-det", evScanned.EventID)
	if err != nil || gotRes.Status != StatusFailed || gotRes.StreamGenerationID != evScanned.StreamGenerationID || gotRes.SeqNo != evScanned.SeqNo {
		t.Fatalf("unexpected GetDurableScanStatus result: %+v err=%v", gotRes, err)
	}

	// Interrupted pending event vs unseen UUID remain distinguishable via both Lookup and GetDurableScanStatus.
	lkInt, err := LookupDurableScanStatus(ctx, st, "tenant-det", evInterrupted.EventID)
	if err != nil || lkInt.Outcome != interfaces.ScanStatusOutcomePendingScan {
		t.Fatalf("expected PENDING_SCAN lookup outcome, got %+v err=%v", lkInt, err)
	}
	_, errGetInt := GetDurableScanStatus(ctx, st, "tenant-det", evInterrupted.EventID)
	if !errors.Is(errGetInt, ErrScanStatusMissingOrInterrupted) || !errors.Is(errGetInt, ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusMissingOrInterrupted + ErrScanStatusNotFound compatibility, got %v", errGetInt)
	}

	unseenID := "00000000-0000-4000-8000-000000005199"
	lkUnseen, err := LookupDurableScanStatus(ctx, st, "tenant-det", unseenID)
	if err != nil || lkUnseen.Outcome != interfaces.ScanStatusOutcomeNotFound {
		t.Fatalf("expected NOT_FOUND for unseen UUID, got %+v err=%v", lkUnseen, err)
	}
	_, errGetUnseen := GetDurableScanStatus(ctx, st, "tenant-det", unseenID)
	if !errors.Is(errGetUnseen, ErrScanStatusNotFound) || errors.Is(errGetUnseen, ErrScanStatusMissingOrInterrupted) {
		t.Fatalf("expected pure ErrScanStatusNotFound for unseen UUID, got %v", errGetUnseen)
	}
}

func TestSlice4_BoundsEnforcedAcrossCreationAndSQLFallbackPaths(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "det_bounds_fallback.db")
	st := storage.NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ev := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000005201",
		TenantID:      "tenant-det-bnd",
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "proc",
		Category:      "process",
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
	}

	// Exact boundary passes both CreateScanStatusEvent and StoreScanStatusSQL.
	exactRes := &ScanResult{
		Status:         StatusFailed,
		SourceEventID:  ev.EventID,
		TenantID:       ev.TenantID,
		TotalRules:     1,
		RulesEvaluated: 1,
		PartialReasons: []string{strings.Repeat("p", events.MaxScanStatusPartialReasonBytes)},
		Errors:         []string{strings.Repeat("e", events.MaxScanStatusErrorItemBytes)},
		ScanDuration:   5 * time.Millisecond,
	}
	if _, err := CreateScanStatusEvent(ev, exactRes); err != nil {
		t.Fatalf("expected exact-boundary CreateScanStatusEvent to succeed, got %v", err)
	}
	if err := StoreScanStatusSQL(ctx, st.GetDB(), exactRes); err != nil {
		t.Fatalf("expected exact-boundary StoreScanStatusSQL to succeed, got %v", err)
	}

	// Over-boundary (+1 byte / +1 element) rejects cleanly with ErrScanStatusOversized without truncation.
	overRes := *exactRes
	overRes.SourceEventID = "00000000-0000-4000-8000-000000005202"
	overRes.Errors = []string{strings.Repeat("e", events.MaxScanStatusErrorItemBytes+1)}
	evOver := *ev
	evOver.EventID = overRes.SourceEventID
	if _, err := CreateScanStatusEvent(&evOver, &overRes); err == nil || !errors.Is(err, events.ErrScanStatusOversized) {
		t.Fatalf("expected ErrScanStatusOversized from CreateScanStatusEvent, got %v", err)
	}
	if err := StoreScanStatusSQL(ctx, st.GetDB(), &overRes); err == nil || !errors.Is(err, events.ErrScanStatusOversized) {
		t.Fatalf("expected ErrScanStatusOversized from StoreScanStatusSQL, got %v", err)
	}
	if _, qErr := QueryScanStatusSQL(ctx, st.GetDB(), overRes.TenantID, overRes.SourceEventID); !errors.Is(qErr, ErrScanStatusNotFound) {
		t.Fatalf("rejected oversized status must not persist truncated row into SQLite, got %v", qErr)
	}
}
