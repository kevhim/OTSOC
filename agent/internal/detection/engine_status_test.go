package detection

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

type slowRule struct {
	id    string
	delay time.Duration
}

func (r *slowRule) ID() string                { return r.id }
func (r *slowRule) Version() string           { return "1.0" }
func (r *slowRule) Severity() string          { return "INFO" }
func (r *slowRule) Confidence() float64       { return 1.0 }
func (r *slowRule) Reason() string            { return "slow test rule" }
func (r *slowRule) AttckEnterprise() []string { return nil }
func (r *slowRule) AttckICS() []string        { return nil }
func (r *slowRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	time.Sleep(r.delay)
	return false, nil
}

type timeoutRule struct {
	id string
}

func (r *timeoutRule) ID() string                { return r.id }
func (r *timeoutRule) Version() string           { return "1.0" }
func (r *timeoutRule) Severity() string          { return "INFO" }
func (r *timeoutRule) Confidence() float64       { return 1.0 }
func (r *timeoutRule) Reason() string            { return "timeout test rule" }
func (r *timeoutRule) AttckEnterprise() []string { return nil }
func (r *timeoutRule) AttckICS() []string        { return nil }
func (r *timeoutRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	return false, fmt.Errorf("scanner timeout: %w", context.DeadlineExceeded)
}

func makeTestEvent(eventID string) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:       eventID,
		TenantID:      "tenant-alpha",
		SiteID:        "site-primary",
		AssetID:       "asset-test",
		Category:      "process",
		Source:        "linux_process",
		Severity:      "INFO",
		OccurredAt:    time.Now().UTC(),
		SchemaVersion: events.CurrentSchemaVersion,
		Metadata: map[string]interface{}{
			"test_ioc": "BENIGN",
		},
	}
}

func TestDetectionEngine_Status_CompleteNoFindings(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&TestIOCRule{},
	})

	ev := makeTestEvent("11111111-aaaa-1111-aaaa-111111111111")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusCompleteNoFindings {
		t.Fatalf("expected status %s, got %s", StatusCompleteNoFindings, result.Status)
	}
	if !result.IsComplete() {
		t.Errorf("expected IsComplete() to be true")
	}
	if result.TotalRules != 1 || result.RulesEvaluated != 1 || result.RulesSkipped != 0 {
		t.Errorf("accounting mismatch: total=%d, evaluated=%d, skipped=%d",
			result.TotalRules, result.RulesEvaluated, result.RulesSkipped)
	}
	if result.FindingsCount != 0 {
		t.Errorf("expected 0 findings, got %d", result.FindingsCount)
	}
	if len(result.PartialReasons) != 0 {
		t.Errorf("expected 0 partial reasons, got %v", result.PartialReasons)
	}

	// Verify durable status retrieval
	durable, err := GetDurableScanStatus(context.Background(), store, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to retrieve durable status: %v", err)
	}
	if durable.Status != StatusCompleteNoFindings {
		t.Errorf("durable status mismatch: got %s", durable.Status)
	}
	if ev.Metadata["detection_status"] != string(StatusCompleteNoFindings) {
		t.Errorf("in-memory metadata detection_status mismatch: %v", ev.Metadata["detection_status"])
	}
}

func TestDetectionEngine_Status_CompleteWithFindings(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&TestIOCRule{},
	})

	ev := makeTestEvent("22222222-bbbb-2222-bbbb-222222222222")
	ev.Metadata["test_ioc"] = "RF-TEST-MALICIOUS"

	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusCompleteWithFindings {
		t.Fatalf("expected status %s, got %s", StatusCompleteWithFindings, result.Status)
	}
	if !result.IsComplete() {
		t.Errorf("expected IsComplete() to be true")
	}
	if result.FindingsCount != 1 {
		t.Fatalf("expected 1 finding, got %d", result.FindingsCount)
	}

	durable, err := GetDurableScanStatus(context.Background(), store, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to retrieve durable status: %v", err)
	}
	if durable.Status != StatusCompleteWithFindings {
		t.Errorf("durable status mismatch: got %s", durable.Status)
	}
	if durable.FindingsCount != 1 {
		t.Errorf("durable findings count mismatch: got %d", durable.FindingsCount)
	}
}

func TestDetectionEngine_Status_PartialBudgetExceeded(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&slowRule{id: "SLOW-1", delay: 25 * time.Millisecond},
		&TestIOCRule{},
		&TestIOCRule{},
	})
	engine.SetMaxCumulativeScanDuration(15 * time.Millisecond)

	ev := makeTestEvent("33333333-cccc-3333-cccc-333333333333")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusPartialBudgetExceeded {
		t.Fatalf("expected status %s, got %s", StatusPartialBudgetExceeded, result.Status)
	}
	if !result.IsPartial() {
		t.Errorf("expected IsPartial() to be true")
	}
	if result.TotalRules != 3 {
		t.Errorf("expected total rules 3, got %d", result.TotalRules)
	}
	if result.RulesEvaluated != 1 {
		t.Errorf("expected 1 rule evaluated, got %d", result.RulesEvaluated)
	}
	if result.RulesSkipped != 2 {
		t.Errorf("expected 2 rules skipped, got %d", result.RulesSkipped)
	}
	if len(result.PartialReasons) != 1 || result.PartialReasons[0] != PartialReasonBudgetExceeded {
		t.Errorf("expected partial reason %s, got %v", PartialReasonBudgetExceeded, result.PartialReasons)
	}

	durable, err := GetDurableScanStatus(context.Background(), store, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to retrieve durable status: %v", err)
	}
	if durable.Status != StatusPartialBudgetExceeded {
		t.Errorf("durable status mismatch: got %s", durable.Status)
	}
	if durable.RulesSkipped != 2 {
		t.Errorf("durable skipped mismatch: got %d", durable.RulesSkipped)
	}
}

func TestDetectionEngine_Status_PartialRuleTimeout(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&timeoutRule{id: "TIMEOUT-1"},
		&TestIOCRule{},
	})
	engine.SetMaxCumulativeScanDuration(5 * time.Second)

	ev := makeTestEvent("44444444-dddd-4444-dddd-444444444444")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusPartialRuleTimeout {
		t.Fatalf("expected status %s, got %s", StatusPartialRuleTimeout, result.Status)
	}
	if !result.IsPartial() {
		t.Errorf("expected IsPartial() to be true")
	}
	if result.RulesTimedOut != 1 {
		t.Errorf("expected 1 rule timed out, got %d", result.RulesTimedOut)
	}
	if result.RulesEvaluated != 2 {
		t.Errorf("expected 2 rules evaluated, got %d", result.RulesEvaluated)
	}
	if result.RulesSkipped != 0 {
		t.Errorf("expected 0 rules skipped, got %d", result.RulesSkipped)
	}
	if len(result.PartialReasons) != 1 || result.PartialReasons[0] != PartialReasonRuleTimeout {
		t.Errorf("expected partial reason %s, got %v", PartialReasonRuleTimeout, result.PartialReasons)
	}
}

func TestDetectionEngine_Status_BothBudgetAndTimeoutPreserved(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&timeoutRule{id: "TIMEOUT-1"},
		&slowRule{id: "SLOW-1", delay: 25 * time.Millisecond},
		&TestIOCRule{},
	})
	engine.SetMaxCumulativeScanDuration(15 * time.Millisecond)

	ev := makeTestEvent("55555555-eeee-5555-eeee-555555555555")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusPartialBudgetExceeded {
		t.Fatalf("expected status %s, got %s", StatusPartialBudgetExceeded, result.Status)
	}
	if result.RulesTimedOut != 1 {
		t.Errorf("expected 1 rule timed out, got %d", result.RulesTimedOut)
	}
	if result.RulesSkipped != 1 {
		t.Errorf("expected 1 rule skipped, got %d", result.RulesSkipped)
	}

	// Verify BOTH reasons are preserved
	if len(result.PartialReasons) != 2 {
		t.Fatalf("expected 2 partial reasons, got %d: %v", len(result.PartialReasons), result.PartialReasons)
	}
	hasTimeout := false
	hasBudget := false
	for _, r := range result.PartialReasons {
		if r == PartialReasonRuleTimeout {
			hasTimeout = true
		}
		if r == PartialReasonBudgetExceeded {
			hasBudget = true
		}
	}
	if !hasTimeout || !hasBudget {
		t.Errorf("expected both %s and %s in reasons: %v", PartialReasonRuleTimeout, PartialReasonBudgetExceeded, result.PartialReasons)
	}

	durable, err := GetDurableScanStatus(context.Background(), store, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to retrieve durable status: %v", err)
	}
	if len(durable.PartialReasons) != 2 {
		t.Errorf("durable partial reasons length mismatch: %v", durable.PartialReasons)
	}
}

func TestDetectionEngine_Status_FailedOnPersistenceError(t *testing.T) {
	baseStore := &mockStorage{
		recordErr: fmt.Errorf("simulated scan status recording failure"),
	}
	engine := NewEngine(baseStore, []Rule{
		&TestIOCRule{},
	})

	ev := makeTestEvent("66666666-ffff-6666-ffff-666666666666")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusFailed {
		t.Fatalf("expected status %s, got %s", StatusFailed, result.Status)
	}
	if !result.IsFailed() {
		t.Errorf("expected IsFailed() to be true")
	}
	if len(result.Errors) == 0 {
		t.Errorf("expected error recorded in result.Errors")
	}
}

func TestDetectionEngine_Status_SQLiteDurabilityAcrossReopen(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := tempDir + "/durability_test.db"
	idPath := tempDir + "/id.json"

	ctx := context.Background()

	// 1. Initial run: create database and evaluate event
	db1 := storage.NewSQLiteStorage(dbPath, idPath, 1024*1024*10)
	if err := db1.Init(ctx); err != nil {
		t.Fatalf("failed to init db1: %v", err)
	}

	engine1 := NewEngine(db1, []Rule{
		&TestIOCRule{},
	})

	ev := makeTestEvent("77777777-1111-7777-1111-777777777777")
	ev.Metadata["test_ioc"] = "RF-TEST-MALICIOUS" // Trigger finding

	// Store source event first to simulate real pipeline
	if err := db1.Store(ctx, ev); err != nil {
		t.Fatalf("failed to store source event: %v", err)
	}

	res1 := engine1.Evaluate(ctx, ev)
	if res1 == nil || res1.Status != StatusCompleteWithFindings {
		t.Fatalf("expected %s, got %v", StatusCompleteWithFindings, res1)
	}

	// Verify status in db1
	stat1, err := GetDurableScanStatus(ctx, db1, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to get status from db1: %v", err)
	}
	if stat1.Status != StatusCompleteWithFindings || stat1.FindingsCount != 1 {
		t.Fatalf("unexpected stat1: %+v", stat1)
	}

	// 2. Explicitly close database
	if err := db1.Close(); err != nil {
		t.Fatalf("failed to close db1: %v", err)
	}

	// 3. Verify PRAGMA integrity_check directly
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open raw sqlite: %v", err)
	}
	var check string
	if err := rawDB.QueryRow("PRAGMA integrity_check;").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("PRAGMA integrity_check failed on closed DB: %v (result: %s)", err, check)
	}
	rawDB.Close()

	// 4. Reopen with fresh SQLiteStorage instance
	db2 := storage.NewSQLiteStorage(dbPath, idPath, 1024*1024*10)
	if err := db2.Init(ctx); err != nil {
		t.Fatalf("failed to init db2: %v", err)
	}
	defer db2.Close()

	// 5. Retrieve durable status from reopened database
	stat2, err := GetDurableScanStatus(ctx, db2, ev.TenantID, ev.EventID)
	if err != nil {
		t.Fatalf("failed to retrieve scan status from reopened db2: %v", err)
	}

	// 6. Verify exact field match
	if stat2.Status != res1.Status {
		t.Errorf("status mismatch: %s vs %s", stat2.Status, res1.Status)
	}
	if stat2.SourceEventID != res1.SourceEventID {
		t.Errorf("source_event_id mismatch: %s vs %s", stat2.SourceEventID, res1.SourceEventID)
	}
	if stat2.TenantID != res1.TenantID {
		t.Errorf("tenant_id mismatch: %s vs %s", stat2.TenantID, res1.TenantID)
	}
	if stat2.TotalRules != res1.TotalRules {
		t.Errorf("total_rules mismatch: %d vs %d", stat2.TotalRules, res1.TotalRules)
	}
	if stat2.RulesEvaluated != res1.RulesEvaluated {
		t.Errorf("rules_evaluated mismatch: %d vs %d", stat2.RulesEvaluated, res1.RulesEvaluated)
	}
	if stat2.RulesSkipped != res1.RulesSkipped {
		t.Errorf("rules_skipped mismatch: %d vs %d", stat2.RulesSkipped, res1.RulesSkipped)
	}
	if stat2.RulesTimedOut != res1.RulesTimedOut {
		t.Errorf("rules_timed_out mismatch: %d vs %d", stat2.RulesTimedOut, res1.RulesTimedOut)
	}
	if stat2.FindingsCount != res1.FindingsCount {
		t.Errorf("findings_count mismatch: %d vs %d", stat2.FindingsCount, res1.FindingsCount)
	}
}

func TestDetectionEngine_Status_Idempotency(t *testing.T) {
	tempDir := t.TempDir()
	dbPath := tempDir + "/idempotency_test.db"
	idPath := tempDir + "/id.json"

	ctx := context.Background()
	db := storage.NewSQLiteStorage(dbPath, idPath, 1024*1024*10)
	if err := db.Init(ctx); err != nil {
		t.Fatalf("failed to init db: %v", err)
	}
	defer db.Close()

	engine := NewEngine(db, []Rule{
		&TestIOCRule{},
	})

	ev := makeTestEvent("88888888-2222-8888-2222-888888888888")
	_ = db.Store(ctx, ev)

	// Evaluate event twice
	res1 := engine.Evaluate(ctx, ev)
	res2 := engine.Evaluate(ctx, ev)

	if res1 == nil || res2 == nil {
		t.Fatalf("expected non-nil results")
	}
	if res1.Status != res2.Status {
		t.Errorf("expected matching statuses, got %s vs %s", res1.Status, res2.Status)
	}

	// Verify only 1 row exists in detection_scan_status table
	var count int
	err := db.GetDB().QueryRow("SELECT COUNT(*) FROM detection_scan_status WHERE source_event_id = ?", ev.EventID).Scan(&count)
	if err != nil {
		t.Fatalf("failed to query count: %v", err)
	}
	if count != 1 {
		t.Errorf("expected exactly 1 scan status row for event, got %d", count)
	}
}

func TestDetectionEngine_CreateScanStatusEvent(t *testing.T) {
	ev := makeTestEvent("99999999-3333-9999-3333-999999999999")

	cases := []struct {
		status   ScanStatus
		severity string
		partial  []string
	}{
		{StatusCompleteNoFindings, "INFO", nil},
		{StatusCompleteWithFindings, "INFO", nil},
		{StatusPartialBudgetExceeded, "WARNING", []string{PartialReasonBudgetExceeded}},
		{StatusPartialRuleTimeout, "WARNING", []string{PartialReasonRuleTimeout}},
		{StatusFailed, "CRITICAL", nil},
	}

	for _, tc := range cases {
		t.Run(string(tc.status), func(t *testing.T) {
			res := &ScanResult{
				Status:         tc.status,
				SourceEventID:  ev.EventID,
				TenantID:       ev.TenantID,
				TotalRules:     5,
				RulesEvaluated: 3,
				RulesSkipped:   2,
				RulesTimedOut:  1,
				FindingsCount:  1,
				PartialReasons: tc.partial,
				ScanDuration:   120 * time.Millisecond,
			}

			statusEv, err := CreateScanStatusEvent(ev, res)
			if err != nil {
				t.Fatalf("failed to create scan status event: %v", err)
			}

			if err := statusEv.Validate(); err != nil {
				t.Fatalf("canonical validation failed: %v", err)
			}

			if statusEv.Severity != tc.severity {
				t.Errorf("expected severity %s, got %s", tc.severity, statusEv.Severity)
			}
			if statusEv.Category != "detection/scan_status" {
				t.Errorf("expected category 'detection/scan_status', got %s", statusEv.Category)
			}
			if statusEv.Metadata["scan_status"] != string(tc.status) {
				t.Errorf("metadata scan_status mismatch: %v", statusEv.Metadata["scan_status"])
			}
		})
	}
}

type panicIDRule struct {
	shouldPanic bool
}

func (r *panicIDRule) ID() string {
	if r.shouldPanic {
		panic("simulated outer panic in rule ID")
	}
	return "PANIC-ID-RULE"
}
func (r *panicIDRule) Version() string           { return "1.0" }
func (r *panicIDRule) Severity() string          { return "INFO" }
func (r *panicIDRule) Confidence() float64       { return 1.0 }
func (r *panicIDRule) Reason() string            { return "panic test rule" }
func (r *panicIDRule) AttckEnterprise() []string { return nil }
func (r *panicIDRule) AttckICS() []string        { return nil }
func (r *panicIDRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	r.shouldPanic = true
	return true, nil
}

func TestDetectionEngine_OuterPanicRecovery_ReturnsNonNilFailed(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&TestIOCRule{},
		&panicIDRule{},
		&TestIOCRule{},
	})

	ev := makeTestEvent("outer-panic-event-001")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult after recovered outer panic")
	}
	if result.Status != StatusFailed {
		t.Errorf("expected status %s, got %s", StatusFailed, result.Status)
	}
	if !result.IsFailed() {
		t.Errorf("expected IsFailed() true")
	}

	foundPanicError := false
	for _, e := range result.Errors {
		if containsSubstring(e, "panic in evaluate loop") {
			foundPanicError = true
			break
		}
	}
	if !foundPanicError {
		t.Errorf("expected panic error in result.Errors, got: %v", result.Errors)
	}

	// Both rule 0 (TestIOCRule) and attempted rule 1 (panicIDRule) must be counted;
	// only unattempted rule 2 is skipped.
	if result.TotalRules != 3 {
		t.Errorf("expected TotalRules 3, got %d", result.TotalRules)
	}
	if result.RulesEvaluated != 2 {
		t.Errorf("expected 2 rules attempted (including panicking rule 2), got %d", result.RulesEvaluated)
	}
	if result.RulesSkipped != 1 {
		t.Errorf("expected 1 unattempted rule skipped after panic, got %d", result.RulesSkipped)
	}
	if result.RulesEvaluated+result.RulesSkipped != result.TotalRules {
		t.Errorf("expected RulesEvaluated (%d) + RulesSkipped (%d) == TotalRules (%d)",
			result.RulesEvaluated, result.RulesSkipped, result.TotalRules)
	}
	if ev.Metadata["detection_status"] != string(StatusFailed) {
		t.Errorf("expected ev.Metadata[detection_status] to be FAILED, got %v", ev.Metadata["detection_status"])
	}

	// Verify status was persisted to storage
	persisted, ok := store.scanStatuses[ev.EventID]
	if !ok || persisted == nil {
		t.Fatalf("expected scan status persisted to storage on outer panic")
	}
	if persisted.Status != StatusFailed {
		t.Errorf("persisted status mismatch: %s", persisted.Status)
	}
}

func TestDetectionEngine_OuterPanicRecovery_PersistenceFailureExposed(t *testing.T) {
	store := &mockStorage{
		recordErr: fmt.Errorf("simulated disk I/O lock during panic persistence"),
	}
	engine := NewEngine(store, []Rule{
		&panicIDRule{},
	})

	ev := makeTestEvent("outer-panic-fail-persist-001")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusFailed {
		t.Errorf("expected status %s, got %s", StatusFailed, result.Status)
	}

	foundPanicErr := false
	foundPersistErr := false
	for _, e := range result.Errors {
		if containsSubstring(e, "panic in evaluate loop") {
			foundPanicErr = true
		}
		if containsSubstring(e, "failed to persist") && containsSubstring(e, "simulated disk I/O lock") {
			foundPersistErr = true
		}
	}
	if !foundPanicErr {
		t.Errorf("missing panic error in errors: %v", result.Errors)
	}
	if !foundPersistErr {
		t.Errorf("missing persistence error in errors: %v", result.Errors)
	}
}

type sleepingPanicRule struct {
	id    string
	delay time.Duration
}

func (r *sleepingPanicRule) ID() string                { return r.id }
func (r *sleepingPanicRule) Version() string           { return "1.0" }
func (r *sleepingPanicRule) Severity() string          { return "INFO" }
func (r *sleepingPanicRule) Confidence() float64       { return 1.0 }
func (r *sleepingPanicRule) Reason() string            { return "sleeping panic rule" }
func (r *sleepingPanicRule) AttckEnterprise() []string { return nil }
func (r *sleepingPanicRule) AttckICS() []string        { return nil }
func (r *sleepingPanicRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	time.Sleep(r.delay)
	panic("intentional rule panic after consuming budget duration")
}

func TestDetectionEngine_RulePanic_DurationAccountingAndBudgetInterruption(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&sleepingPanicRule{id: "PANIC-SLEEP-1", delay: 150 * time.Millisecond},
		&TestIOCRule{},
	})
	engine.SetMaxCumulativeScanDuration(120 * time.Millisecond)

	ev := makeTestEvent("panic-duration-event-001")
	result := engine.Evaluate(context.Background(), ev)

	if result == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if result.Status != StatusFailed {
		t.Errorf("expected status FAILED due to panic error, got %s", result.Status)
	}
	if result.RulesEvaluated != 1 {
		t.Errorf("expected 1 rule evaluated, got %d", result.RulesEvaluated)
	}
	if result.RulesSkipped != 1 {
		t.Errorf("expected rule 2 to be skipped due to cumulative budget, got %d", result.RulesSkipped)
	}

	foundBudgetExceeded := false
	for _, reason := range result.PartialReasons {
		if reason == PartialReasonBudgetExceeded {
			foundBudgetExceeded = true
			break
		}
	}
	if !foundBudgetExceeded {
		t.Errorf("expected PartialReasons to contain %s, got %v", PartialReasonBudgetExceeded, result.PartialReasons)
	}
}

func TestQueryScanStatusSQL_CorruptedJSON_ReturnsError(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := tmpDir + "/corrupt_json_test.db"
	idPath := tmpDir + "/identity.json"

	db := storage.NewSQLiteStorage(dbPath, idPath, 10*1024*1024)
	ctx := context.Background()
	if err := db.Init(ctx); err != nil {
		t.Fatalf("failed to init db: %v", err)
	}
	defer db.Close()

	sqlDB := db.GetDB()

	// 1. Insert row with corrupt partial_reasons JSON
	_, err := sqlDB.Exec(`
INSERT INTO detection_scan_status (
    status_id, source_event_id, tenant_id, scan_status,
    total_rules, rules_evaluated, rules_skipped, rules_timed_out,
    findings_count, partial_reasons, errors, duration_ms
) VALUES ('stat-corrupt-1', 'ev-corrupt-1', 'tenant-1', 'COMPLETE_NO_FINDINGS', 1, 1, 0, 0, 0, '{invalid-json', '[]', 10);
`)
	if err != nil {
		t.Fatalf("failed to insert corrupt partial_reasons: %v", err)
	}

	_, err = QueryScanStatusSQL(ctx, sqlDB, "tenant-1", "ev-corrupt-1")
	if err == nil {
		t.Fatalf("expected error querying scan status with corrupt partial_reasons JSON, got nil")
	}

	// 2. Insert row with corrupt errors JSON
	_, err = sqlDB.Exec(`
INSERT INTO detection_scan_status (
    status_id, source_event_id, tenant_id, scan_status,
    total_rules, rules_evaluated, rules_skipped, rules_timed_out,
    findings_count, partial_reasons, errors, duration_ms
) VALUES ('stat-corrupt-2', 'ev-corrupt-2', 'tenant-1', 'COMPLETE_NO_FINDINGS', 1, 1, 0, 0, 0, '[]', '{invalid-json', 10);
`)
	if err != nil {
		t.Fatalf("failed to insert corrupt errors: %v", err)
	}

	_, err = QueryScanStatusSQL(ctx, sqlDB, "tenant-1", "ev-corrupt-2")
	if err == nil {
		t.Fatalf("expected error querying scan status with corrupt errors JSON, got nil")
	}

	// 3. Absent row returns ErrScanStatusNotFound
	_, err = QueryScanStatusSQL(ctx, sqlDB, "tenant-1", "ev-non-existent")
	if err != ErrScanStatusNotFound {
		t.Errorf("expected ErrScanStatusNotFound, got %v", err)
	}
}

func TestDetectionEngine_IndexCleanup_NoRedundantIndex(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := tmpDir + "/index_cleanup_test.db"
	idPath := tmpDir + "/identity.json"

	db := storage.NewSQLiteStorage(dbPath, idPath, 10*1024*1024)
	ctx := context.Background()
	if err := db.Init(ctx); err != nil {
		t.Fatalf("failed to init db: %v", err)
	}
	defer db.Close()

	sqlDB := db.GetDB()

	// Verify index list on detection_scan_status
	rows, err := sqlDB.Query("PRAGMA index_list(detection_scan_status);")
	if err != nil {
		t.Fatalf("PRAGMA index_list failed: %v", err)
	}
	defer rows.Close()

	foundRedundantIndex := false
	foundUniqueAutoIndex := false
	for rows.Next() {
		var seq int
		var name string
		var unique int
		var origin string
		var partial int
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			t.Fatalf("failed to scan index row: %v", err)
		}
		if name == "idx_detection_scan_status_lookup" {
			foundRedundantIndex = true
		}
		if unique == 1 && origin == "u" {
			foundUniqueAutoIndex = true
		}
	}

	if foundRedundantIndex {
		t.Errorf("redundant index idx_detection_scan_status_lookup was not removed or cleaned up")
	}
	if !foundUniqueAutoIndex {
		t.Errorf("expected unique autoindex from UNIQUE(tenant_id, source_event_id) constraint")
	}

	// Verify query plan uses the unique index
	var id, parent, notused int
	var detail string
	err = sqlDB.QueryRow("EXPLAIN QUERY PLAN SELECT * FROM detection_scan_status WHERE tenant_id = ? AND source_event_id = ?;", "tenant-1", "ev-1").Scan(&id, &parent, &notused, &detail)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
	}
	if detail == "" || !containsSubstring(detail, "USING INDEX sqlite_autoindex_detection_scan_status") {
		t.Errorf("query plan not using unique autoindex: %s", detail)
	}
}

func containsSubstring(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || (len(s) > 0 && len(sub) > 0 && stringContains(s, sub)))
}

func stringContains(s, substr string) bool {
	return len(substr) <= len(s) && (s == substr || (len(substr) > 0 && searchSubstr(s, substr)))
}

func searchSubstr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

type barrierRule struct {
	id          string
	enteredCh   chan struct{}
	releaseCh   chan struct{}
	activeCount *int32
}

func (r *barrierRule) ID() string                { return r.id }
func (r *barrierRule) Version() string           { return "1.0" }
func (r *barrierRule) Severity() string          { return "INFO" }
func (r *barrierRule) Confidence() float64       { return 1.0 }
func (r *barrierRule) Reason() string            { return "barrier rule" }
func (r *barrierRule) AttckEnterprise() []string { return nil }
func (r *barrierRule) AttckICS() []string        { return nil }
func (r *barrierRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	if r.activeCount != nil {
		atomic.AddInt32(r.activeCount, 1)
	}
	if r.enteredCh != nil {
		r.enteredCh <- struct{}{}
	}
	if r.releaseCh != nil {
		<-r.releaseCh
	}
	if r.activeCount != nil {
		atomic.AddInt32(r.activeCount, -1)
	}
	return false, nil
}

type immediatePanicRule struct {
	id string
}

func (r *immediatePanicRule) ID() string                { return r.id }
func (r *immediatePanicRule) Version() string           { return "1.0" }
func (r *immediatePanicRule) Severity() string          { return "INFO" }
func (r *immediatePanicRule) Confidence() float64       { return 1.0 }
func (r *immediatePanicRule) Reason() string            { return "immediate panic rule" }
func (r *immediatePanicRule) AttckEnterprise() []string { return nil }
func (r *immediatePanicRule) AttckICS() []string        { return nil }
func (r *immediatePanicRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	panic("intentional immediate rule panic for test")
}

// 1. Two concurrent evaluations of the same tenant/event are serialized.
func TestConcurrency_TwoConcurrentEvaluations_Serialized(t *testing.T) {
	store := &mockStorage{}
	var activeCount int32
	enteredCh := make(chan struct{})
	releaseCh := make(chan struct{})

	engine := NewEngine(store, []Rule{
		&barrierRule{
			id:          "BARRIER-1",
			enteredCh:   enteredCh,
			releaseCh:   releaseCh,
			activeCount: &activeCount,
		},
	})

	ev := makeTestEvent("same-event-serialized-001")
	ev.TenantID = "tenant-concur-1"

	var wg sync.WaitGroup
	wg.Add(2)

	// Goroutine 1
	go func() {
		defer wg.Done()
		res := engine.Evaluate(context.Background(), ev)
		if res == nil || res.Status != StatusCompleteNoFindings {
			t.Errorf("G1 evaluate unexpected result: %v", res)
		}
	}()

	// Wait until Goroutine 1 enters rule
	<-enteredCh

	// Goroutine 1 is currently active inside the evaluation critical section
	if cur := atomic.LoadInt32(&activeCount); cur != 1 {
		t.Fatalf("expected activeCount == 1, got %d", cur)
	}

	// Goroutine 2 starts now for the exact same (tenant, event)
	go func() {
		defer wg.Done()
		res := engine.Evaluate(context.Background(), ev)
		if res == nil || res.Status != StatusCompleteNoFindings {
			t.Errorf("G2 evaluate unexpected result: %v", res)
		}
	}()

	// Confirm that the second evaluation has actually registered its lock reference
	// in the registry before the first evaluation is released.
	if err := engine.waitForEventRefCount(ev.TenantID, ev.EventID, 2, 2*time.Second); err != nil {
		t.Fatalf("failed waiting for G2 lock reference registration: %v", err)
	}

	// Verify that Goroutine 2 does NOT enter the rule while Goroutine 1 holds lock
	select {
	case <-enteredCh:
		t.Fatalf("concurrency violation: G2 entered rule while G1 was still executing!")
	default:
		// G2 is properly blocked waiting on the lock
	}

	if cur := atomic.LoadInt32(&activeCount); cur != 1 {
		t.Fatalf("concurrency violation: activeCount was %d while G1 had not released", cur)
	}

	// Release Goroutine 1
	releaseCh <- struct{}{}

	// Now Goroutine 2 must enter the rule
	<-enteredCh
	if cur := atomic.LoadInt32(&activeCount); cur != 1 {
		t.Fatalf("expected activeCount == 1 for G2, got %d", cur)
	}

	// Release Goroutine 2
	releaseCh <- struct{}{}

	wg.Wait()

	if cur := atomic.LoadInt32(&activeCount); cur != 0 {
		t.Fatalf("expected activeCount == 0 after all done, got %d", cur)
	}
	if count := engine.activeLockCount(); count != 0 {
		t.Errorf("expected 0 active lock entries, got %d", count)
	}
}

// 2. Three evaluations cannot split across old and newly created mutexes.
func TestConcurrency_ThreeEvaluations_NoMutexSplit(t *testing.T) {
	reg := newEventLockRegistry()
	key := eventLockKey{tenantID: "tenant-split", eventID: "event-split-1"}

	// 1. Eval 1 acquires lock
	unlock1 := reg.acquire(key)
	if count := reg.refCount(key); count != 1 {
		t.Fatalf("expected refCount 1, got %d", count)
	}

	reg.mu.Lock()
	entry1 := reg.locks[key]
	reg.mu.Unlock()
	if entry1 == nil {
		t.Fatalf("expected non-nil entry in registry")
	}

	// 2. Eval 2 starts acquire in background and registers interest
	g2Registered := make(chan struct{})
	g2Acquired := make(chan struct{})
	var unlock2 func()

	go func() {
		close(g2Registered)
		unlock2 = reg.acquire(key)
		close(g2Acquired)
	}()

	<-g2Registered
	if err := reg.waitForRefCount(key, 2, 2*time.Second); err != nil {
		t.Fatalf("failed waiting for Eval 2 refCount 2: %v", err)
	}

	// 3. Eval 1 releases lock
	unlock1()

	if count := reg.refCount(key); count < 1 {
		t.Fatalf("expected refCount >= 1 while Eval 2 is waiting/holding, got %d", count)
	}

	// Wait for Eval 2 to finish acquiring entry.mu
	<-g2Acquired

	// 4. Eval 3 attempts to acquire lock for the same key while Eval 2 holds it.
	// In the flawed implementation (unconditional delete after unlock), Eval 3 would get a newly allocated mutex!
	// Here, Eval 3 MUST acquire the SAME entry and be blocked behind Eval 2.
	g3Registered := make(chan struct{})
	g3Acquired := make(chan struct{})
	var unlock3 func()

	go func() {
		close(g3Registered)
		unlock3 = reg.acquire(key)
		close(g3Acquired)
	}()

	<-g3Registered
	if err := reg.waitForRefCount(key, 2, 2*time.Second); err != nil {
		t.Fatalf("failed waiting for Eval 3 refCount 2: %v", err)
	}

	// Verify that the entry in registry is STILL entry1 (no split mutex)
	reg.mu.Lock()
	entry3 := reg.locks[key]
	reg.mu.Unlock()
	if entry3 != entry1 {
		t.Fatalf("mutex split violation: Eval 3 got a different entry pointer: %p vs %p", entry3, entry1)
	}

	// While Eval 2 holds the lock, Eval 3 MUST be blocked and not acquire
	select {
	case <-g3Acquired:
		t.Fatalf("mutex split violation: Eval 3 acquired lock while Eval 2 was still holding it!")
	default:
		// Eval 3 is properly blocked behind Eval 2
	}

	// 5. Eval 2 releases lock
	unlock2()

	// Now Eval 3 can acquire the lock
	<-g3Acquired

	// 6. Eval 3 releases lock
	unlock3()

	// All evaluations finished; registry must be empty
	if reg.len() != 0 {
		t.Errorf("expected registry to be empty after all evaluations, got %d", reg.len())
	}
}

// 3. Different tenant/event keys can evaluate independently.
func TestConcurrency_DifferentKeys_EvaluateIndependently(t *testing.T) {
	store := &mockStorage{}

	enteredCh := make(chan struct{}, 3)
	releaseCh := make(chan struct{})

	engine := NewEngine(store, []Rule{
		&barrierRule{
			id:        "INDEP-BARRIER",
			enteredCh: enteredCh,
			releaseCh: releaseCh,
		},
	})

	evA := makeTestEvent("event-alpha")
	evA.TenantID = "tenant-1"

	evB := makeTestEvent("event-beta")
	evB.TenantID = "tenant-1" // same tenant, different event ID

	evC := makeTestEvent("event-alpha")
	evC.TenantID = "tenant-2" // different tenant, same event ID

	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		engine.Evaluate(context.Background(), evA)
	}()
	go func() {
		defer wg.Done()
		engine.Evaluate(context.Background(), evB)
	}()
	go func() {
		defer wg.Done()
		engine.Evaluate(context.Background(), evC)
	}()

	// All 3 distinct keys must be able to enter their rule simultaneously without blocking
	for i := 0; i < 3; i++ {
		select {
		case <-enteredCh:
			// OK
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout waiting for independent evaluation %d to enter rule", i)
		}
	}

	// Release all evaluations
	close(releaseCh)
	wg.Wait()

	if count := engine.activeLockCount(); count != 0 {
		t.Errorf("expected 0 active lock entries, got %d", count)
	}
}

// 4. A waiter cannot lose its lock entry during cleanup.
func TestConcurrency_WaiterDoesNotLoseLockEntryDuringCleanup(t *testing.T) {
	reg := newEventLockRegistry()
	key := eventLockKey{tenantID: "tenant-waiter", eventID: "event-waiter-1"}

	unlock1 := reg.acquire(key)

	g2Registered := make(chan struct{})
	g2Acquired := make(chan struct{})
	var unlock2 func()

	go func() {
		close(g2Registered)
		unlock2 = reg.acquire(key)
		close(g2Acquired)
	}()

	<-g2Registered
	if err := reg.waitForRefCount(key, 2, 2*time.Second); err != nil {
		t.Fatalf("failed waiting for Eval 2 refCount 2: %v", err)
	}

	// Capture the entry pointer before cleanup
	reg.mu.Lock()
	entryBeforeCleanup := reg.locks[key]
	reg.mu.Unlock()

	if entryBeforeCleanup == nil {
		t.Fatalf("expected non-nil entry before cleanup")
	}

	// Unlock Eval 1
	unlock1()

	// Wait for Eval 2 to acquire
	<-g2Acquired

	// Verify that the entry held by Eval 2 is still the exact same entry in registry
	reg.mu.Lock()
	entryAfterCleanup := reg.locks[key]
	reg.mu.Unlock()

	if entryAfterCleanup != entryBeforeCleanup {
		t.Fatalf("waiter lost its lock entry: before=%p, after=%p", entryBeforeCleanup, entryAfterCleanup)
	}
	if count := reg.refCount(key); count != 1 {
		t.Fatalf("expected refCount 1 for Eval 2, got %d", count)
	}

	unlock2()

	if reg.len() != 0 {
		t.Errorf("expected registry to be empty after Eval 2 cleanup, got %d", reg.len())
	}
}

// 5. Registry entries are eventually removed after all evaluations finish.
func TestConcurrency_RegistryEntriesEventuallyRemovedAfterAllEvaluations(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&TestIOCRule{},
	})

	totalGoroutines := 40
	var wg sync.WaitGroup
	wg.Add(totalGoroutines)

	for i := 0; i < totalGoroutines; i++ {
		eventIdx := i % 4 // 4 distinct events, 10 concurrent evaluations per event
		go func(idx int) {
			defer wg.Done()
			ev := makeTestEvent(fmt.Sprintf("event-shared-%d", idx))
			ev.TenantID = fmt.Sprintf("tenant-%d", idx%2)
			res := engine.Evaluate(context.Background(), ev)
			if res == nil {
				t.Errorf("got nil scan result")
			}
		}(eventIdx)
	}

	wg.Wait()

	if count := engine.activeLockCount(); count != 0 {
		t.Fatalf("expected 0 active locks in registry after all finished, got %d", count)
	}
}

// 6. Panic recovery does not leak a lock or reference.
func TestConcurrency_PanicRecoveryDoesNotLeakLockOrReference(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&immediatePanicRule{id: "PANIC-IMMEDIATE"},
	})

	ev := makeTestEvent("panic-leak-event-001")
	ev.TenantID = "tenant-panic"

	// 1. Evaluate event that panics
	res := engine.Evaluate(context.Background(), ev)
	if res == nil {
		t.Fatalf("expected non-nil ScanResult on panic")
	}
	if res.Status != StatusFailed {
		t.Fatalf("expected StatusFailed, got %s", res.Status)
	}

	// 2. Check lock count immediately after panic recovery
	if count := engine.activeLockCount(); count != 0 {
		t.Fatalf("lock was leaked after panic recovery! activeCount: %d", count)
	}

	// 3. Immediately evaluate the same event with safe rules
	engine.rules = []Rule{&TestIOCRule{}}

	res2 := engine.Evaluate(context.Background(), ev)
	if res2 == nil {
		t.Fatalf("expected non-nil ScanResult on re-evaluation")
	}
	if res2.Status != StatusCompleteNoFindings {
		t.Fatalf("expected StatusCompleteNoFindings, got %s", res2.Status)
	}
	if count := engine.activeLockCount(); count != 0 {
		t.Fatalf("lock count not 0 after second evaluation: %d", count)
	}
}

// 7. Repeated evaluations do not leave an unbounded number of lock entries.
func TestConcurrency_RepeatedEvaluations_NoUnboundedGrowth(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&TestIOCRule{},
	})

	iterations := 1000
	for i := 0; i < iterations; i++ {
		ev := makeTestEvent(fmt.Sprintf("unique-event-%d", i))
		ev.TenantID = "tenant-loop"
		res := engine.Evaluate(context.Background(), ev)
		if res == nil {
			t.Fatalf("iteration %d returned nil result", i)
		}
		if count := engine.activeLockCount(); count != 0 {
			t.Fatalf("iteration %d left active lock entry: %d", i, count)
		}
	}

	if count := engine.activeLockCount(); count != 0 {
		t.Fatalf("expected 0 active lock entries after 1000 iterations, got %d", count)
	}
}

func TestDetectionEngine_SameEvent_ConcurrentEvaluationSerialized(t *testing.T) {
	store := &mockStorage{}
	engine := NewEngine(store, []Rule{
		&slowRule{id: "SLOW-1", delay: 10 * time.Millisecond},
		&TestIOCRule{},
	})

	ev := makeTestEvent("same-event-concurrent-001")
	ev.Metadata["test_ioc"] = "RF-TEST-MALICIOUS"
	concurrency := 10
	errCh := make(chan error, concurrency)

	for i := 0; i < concurrency; i++ {
		go func() {
			res := engine.Evaluate(context.Background(), ev)
			if res == nil {
				errCh <- fmt.Errorf("got nil scan result")
				return
			}
			if res.Status != StatusCompleteWithFindings {
				errCh <- fmt.Errorf("expected COMPLETE_WITH_FINDINGS, got %s", res.Status)
				return
			}
			errCh <- nil
		}()
	}

	for i := 0; i < concurrency; i++ {
		if err := <-errCh; err != nil {
			t.Errorf("concurrent evaluate error: %v", err)
		}
	}

	if ev.Metadata["detection_status"] != string(StatusCompleteWithFindings) {
		t.Errorf("metadata detection_status mismatch: %v", ev.Metadata["detection_status"])
	}

	if count := engine.activeLockCount(); count != 0 {
		t.Errorf("expected 0 active lock entries after test, got %d", count)
	}
}

type artifactTrackingRule struct {
	id          string
	filePath    string
	enteredCh   chan struct{}
	releaseCh   chan struct{}
	contentRead []byte
	readErr     error
	mu          sync.Mutex
}

func (r *artifactTrackingRule) ID() string                { return r.id }
func (r *artifactTrackingRule) Version() string           { return "1.0" }
func (r *artifactTrackingRule) Severity() string          { return "INFO" }
func (r *artifactTrackingRule) Confidence() float64       { return 1.0 }
func (r *artifactTrackingRule) Reason() string            { return "artifact tracking rule" }
func (r *artifactTrackingRule) AttckEnterprise() []string { return nil }
func (r *artifactTrackingRule) AttckICS() []string        { return nil }
func (r *artifactTrackingRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	bytes, err := GetArtifactBytes(ev.TenantID, ev.EventID, r.filePath)
	r.mu.Lock()
	r.contentRead = bytes
	r.readErr = err
	r.mu.Unlock()

	if r.enteredCh != nil {
		r.enteredCh <- struct{}{}
	}
	if r.releaseCh != nil {
		<-r.releaseCh
	}
	return false, nil
}

func TestConcurrency_ArtifactCacheCleanup_NextEvaluationBoundary(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "artifact_boundary.bin")
	if err := os.WriteFile(filePath, []byte("INITIAL_VERSION"), 0600); err != nil {
		t.Fatal(err)
	}

	store := &mockStorage{}
	enteredCh1 := make(chan struct{})
	releaseCh1 := make(chan struct{})
	rule1 := &artifactTrackingRule{
		id:        "ART-RULE-1",
		filePath:  filePath,
		enteredCh: enteredCh1,
		releaseCh: releaseCh1,
	}

	engine := NewEngine(store, []Rule{rule1})

	ev := makeTestEvent("cache-boundary-event-001")
	ev.TenantID = "tenant-boundary-1"

	var wg sync.WaitGroup
	wg.Add(2)

	// Goroutine 1 starts evaluation 1
	go func() {
		defer wg.Done()
		res := engine.Evaluate(context.Background(), ev)
		if res == nil || res.Status != StatusCompleteNoFindings {
			t.Errorf("Eval 1 failed: %v", res)
		}
	}()

	// Wait until Eval 1 reads the artifact and enters rule
	<-enteredCh1

	// Verify Eval 1 read INITIAL_VERSION
	rule1.mu.Lock()
	if string(rule1.contentRead) != "INITIAL_VERSION" {
		t.Fatalf("expected Eval 1 to read INITIAL_VERSION, got %s", string(rule1.contentRead))
	}
	rule1.mu.Unlock()

	// Verify that the artifact is cached in globalArtifactCache during Eval 1
	cacheKey := artifactCacheKey{tenantID: ev.TenantID, eventID: ev.EventID}
	globalArtifactCache.mu.Lock()
	cachedEntries, hasEntries := globalArtifactCache.entries[cacheKey]
	cacheCount := len(cachedEntries)
	globalArtifactCache.mu.Unlock()
	if !hasEntries || cacheCount == 0 {
		t.Fatalf("expected artifact to be cached during Eval 1 execution")
	}

	// While Eval 1 is holding the lock, rewrite the disk file to UPDATED_VERSION
	if err := os.WriteFile(filePath, []byte("UPDATED_VERSION"), 0600); err != nil {
		t.Fatal(err)
	}

	// Prepare rule for Eval 2
	enteredCh2 := make(chan struct{})
	releaseCh2 := make(chan struct{})
	rule2 := &artifactTrackingRule{
		id:        "ART-RULE-2",
		filePath:  filePath,
		enteredCh: enteredCh2,
		releaseCh: releaseCh2,
	}
	engine.rules = []Rule{rule2}

	// Goroutine 2 starts evaluation 2 for the exact same event
	go func() {
		defer wg.Done()
		res := engine.Evaluate(context.Background(), ev)
		if res == nil || res.Status != StatusCompleteNoFindings {
			t.Errorf("Eval 2 failed: %v", res)
		}
	}()

	// Confirm Eval 2 is queued and registered in the lock registry
	if err := engine.waitForEventRefCount(ev.TenantID, ev.EventID, 2, 2*time.Second); err != nil {
		t.Fatalf("failed waiting for Eval 2 registration: %v", err)
	}

	// Release Eval 1
	releaseCh1 <- struct{}{}

	// Now Eval 2 enters rule2
	<-enteredCh2

	// Verify that Eval 2 reads UPDATED_VERSION from disk, proving that Eval 1's
	// ClearArtifactCache executed before Eval 2 was allowed to acquire the event lock
	rule2.mu.Lock()
	content2 := string(rule2.contentRead)
	rule2.mu.Unlock()

	if content2 != "UPDATED_VERSION" {
		t.Fatalf("cache isolation violation: Eval 2 read stale cached content %q instead of %q; cache cleanup was not completed before lock release", content2, "UPDATED_VERSION")
	}

	// Release Eval 2
	releaseCh2 <- struct{}{}
	wg.Wait()

	// Verify cache for ev.EventID is cleared after Eval 2 finishes as well
	globalArtifactCache.mu.Lock()
	cachedAfter := len(globalArtifactCache.entries[cacheKey])
	globalArtifactCache.mu.Unlock()
	if cachedAfter != 0 {
		t.Errorf("expected 0 cached entries for event after all evaluations, got %d", cachedAfter)
	}
}

func TestConcurrency_ArtifactCacheCleanup_OnPanicRecovery(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "artifact_panic.bin")
	if err := os.WriteFile(filePath, []byte("PANIC_ORIGINAL"), 0600); err != nil {
		t.Fatal(err)
	}

	store := &mockStorage{}
	rule1 := &artifactTrackingRule{
		id:       "ART-PANIC-1",
		filePath: filePath,
	}
	panicRule := &immediatePanicRule{id: "PANIC-IMMEDIATE"}

	engine := NewEngine(store, []Rule{rule1, panicRule})
	ev := makeTestEvent("cache-panic-event-001")
	ev.TenantID = "tenant-panic-cache"

	// 1. Evaluate with panic
	res := engine.Evaluate(context.Background(), ev)
	if res == nil || res.Status != StatusFailed {
		t.Fatalf("expected StatusFailed on panic, got %v", res)
	}

	// 2. Verify cache was cleared during panic recovery before lock was released
	cacheKey := artifactCacheKey{tenantID: ev.TenantID, eventID: ev.EventID}
	globalArtifactCache.mu.Lock()
	cachedAfterPanic := len(globalArtifactCache.entries[cacheKey])
	globalArtifactCache.mu.Unlock()
	if cachedAfterPanic != 0 {
		t.Fatalf("cache leak: expected 0 cached entries after panic recovery, got %d", cachedAfterPanic)
	}

	// 3. Update file on disk
	if err := os.WriteFile(filePath, []byte("PANIC_RECOVERED"), 0600); err != nil {
		t.Fatal(err)
	}

	// 4. Re-evaluate same event with clean rule
	ruleRecovered := &artifactTrackingRule{
		id:       "ART-RECOVERED",
		filePath: filePath,
	}
	engine.rules = []Rule{ruleRecovered}

	res2 := engine.Evaluate(context.Background(), ev)
	if res2 == nil || res2.Status != StatusCompleteNoFindings {
		t.Fatalf("expected StatusCompleteNoFindings on re-eval, got %v", res2)
	}

	ruleRecovered.mu.Lock()
	readContent := string(ruleRecovered.contentRead)
	ruleRecovered.mu.Unlock()

	if readContent != "PANIC_RECOVERED" {
		t.Fatalf("expected to read PANIC_RECOVERED from disk, got stale %q", readContent)
	}
}

func TestConcurrency_StaleUnlocker_CannotDeleteReplacementEntry(t *testing.T) {
	reg := newEventLockRegistry()
	key := eventLockKey{tenantID: "tenant-stale", eventID: "event-stale-1"}

	// 1. First evaluation acquires and releases
	unlock1 := reg.acquire(key)
	reg.mu.Lock()
	entry1 := reg.locks[key]
	reg.mu.Unlock()

	unlock1()

	if reg.len() != 0 {
		t.Fatalf("expected registry to be empty after unlock1")
	}

	// 2. Second evaluation acquires lock for the same key, creating a fresh replacement entry
	unlock2 := reg.acquire(key)
	reg.mu.Lock()
	entry2 := reg.locks[key]
	reg.mu.Unlock()

	if entry2 == nil || entry2 == entry1 {
		t.Fatalf("expected fresh replacement entry in registry")
	}

	// 3. Stale unlocker invocation (calling unlock1 again)
	unlock1()

	// Verify that entry2 was NOT deleted and is still in registry
	reg.mu.Lock()
	cur := reg.locks[key]
	reg.mu.Unlock()

	if cur != entry2 {
		t.Fatalf("stale unlocker deleted replacement entry! cur=%p, entry2=%p", cur, entry2)
	}

	// 4. Legitimate unlock of entry2
	unlock2()

	if reg.len() != 0 {
		t.Fatalf("expected registry to be empty after unlock2")
	}
}

// 1. Two tenants with the same event ID and artifact path cannot reuse each other's cached contents.
func TestArtifactCache_TwoTenants_SameEventIDAndPath_NoCrossTenantReuse(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "shared_path_artifact.bin")

	// Write Tenant A's content to disk
	if err := os.WriteFile(filePath, []byte("TENANT_A_CONTENT"), 0600); err != nil {
		t.Fatal(err)
	}

	sharedEventID := "shared-evt-id-001"

	// Tenant A reads artifact -> disk read
	dataA, err := GetArtifactBytes("tenant-A", sharedEventID, filePath)
	if err != nil {
		t.Fatalf("unexpected error on Tenant A read: %v", err)
	}
	if string(dataA) != "TENANT_A_CONTENT" {
		t.Fatalf("expected Tenant A content, got %s", string(dataA))
	}

	// Modify file on disk to Tenant B's content
	if err := os.WriteFile(filePath, []byte("TENANT_B_CONTENT"), 0600); err != nil {
		t.Fatal(err)
	}

	// Tenant B reads artifact with the EXACT same event ID and path -> MUST be disk read of new content, NOT cache hit of Tenant A!
	dataB, err := GetArtifactBytes("tenant-B", sharedEventID, filePath)
	if err != nil {
		t.Fatalf("unexpected error on Tenant B read: %v", err)
	}
	if string(dataB) != "TENANT_B_CONTENT" {
		t.Fatalf("cross-tenant cache leak! Tenant B received Tenant A's cached content: %s", string(dataB))
	}

	// Verify both tenants have distinct cached entries
	cachedA, err := GetArtifactBytes("tenant-A", sharedEventID, filePath)
	if err != nil || string(cachedA) != "TENANT_A_CONTENT" {
		t.Fatalf("expected Tenant A cache hit with original content, got %s (err: %v)", string(cachedA), err)
	}

	cachedB, err := GetArtifactBytes("tenant-B", sharedEventID, filePath)
	if err != nil || string(cachedB) != "TENANT_B_CONTENT" {
		t.Fatalf("expected Tenant B cache hit with new content, got %s (err: %v)", string(cachedB), err)
	}
}

// 2. Concurrent evaluations with the same event ID but different tenants remain isolated.
func TestArtifactCache_ConcurrentEvaluations_SameEventID_DifferentTenants_Isolated(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	pathA := filepath.Join(tmpDir, "fileA.bin")
	pathB := filepath.Join(tmpDir, "fileB.bin")

	os.WriteFile(pathA, []byte("CONTENT_A"), 0600)
	os.WriteFile(pathB, []byte("CONTENT_B"), 0600)

	store := &mockStorage{}
	enteredChA := make(chan struct{})
	releaseChA := make(chan struct{})
	ruleA := &artifactTrackingRule{
		id:        "RULE-A",
		filePath:  pathA,
		enteredCh: enteredChA,
		releaseCh: releaseChA,
	}

	enteredChB := make(chan struct{})
	releaseChB := make(chan struct{})
	ruleB := &artifactTrackingRule{
		id:        "RULE-B",
		filePath:  pathB,
		enteredCh: enteredChB,
		releaseCh: releaseChB,
	}

	engineA := NewEngine(store, []Rule{ruleA})
	engineB := NewEngine(store, []Rule{ruleB})

	sharedEventID := "same-event-concurrent-tenants-001"
	evA := makeTestEvent(sharedEventID)
	evA.TenantID = "tenant-concurrent-A"

	evB := makeTestEvent(sharedEventID)
	evB.TenantID = "tenant-concurrent-B"

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		engineA.Evaluate(context.Background(), evA)
	}()
	go func() {
		defer wg.Done()
		engineB.Evaluate(context.Background(), evB)
	}()

	// Both concurrent evaluations with the same event ID must enter their rules simultaneously
	// because they are in different tenants (independent eventLockKey)
	select {
	case <-enteredChA:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for Tenant A to enter evaluation")
	}
	select {
	case <-enteredChB:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for Tenant B to enter evaluation")
	}

	// While both are held inside their rules, verify each read its own content
	ruleA.mu.Lock()
	contentA := string(ruleA.contentRead)
	ruleA.mu.Unlock()

	ruleB.mu.Lock()
	contentB := string(ruleB.contentRead)
	ruleB.mu.Unlock()

	if contentA != "CONTENT_A" {
		t.Fatalf("expected Tenant A to read CONTENT_A, got %s", contentA)
	}
	if contentB != "CONTENT_B" {
		t.Fatalf("expected Tenant B to read CONTENT_B, got %s", contentB)
	}

	// Verify distinct cache entries exist concurrently under globalArtifactCache
	globalArtifactCache.mu.Lock()
	_, existsA := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-concurrent-A", eventID: sharedEventID}]
	_, existsB := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-concurrent-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()

	if !existsA || !existsB {
		t.Fatalf("expected concurrent cache entries for both tenants; existsA=%v, existsB=%v", existsA, existsB)
	}

	// Release both evaluations
	close(releaseChA)
	close(releaseChB)
	wg.Wait()
}

// 3. Clearing tenant A's event cache does not clear tenant B's cache.
func TestArtifactCache_ClearTenantA_DoesNotClearTenantB(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	pathA := filepath.Join(tmpDir, "pathA.bin")
	pathB := filepath.Join(tmpDir, "pathB.bin")

	os.WriteFile(pathA, []byte("DATA_A"), 0600)
	os.WriteFile(pathB, []byte("DATA_B"), 0600)

	sharedEventID := "clear-isolation-event-001"

	// Populate cache for both tenants
	GetArtifactBytes("tenant-A", sharedEventID, pathA)
	GetArtifactBytes("tenant-B", sharedEventID, pathB)

	// Verify both exist
	globalArtifactCache.mu.Lock()
	_, existsA := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-A", eventID: sharedEventID}]
	_, existsB := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()

	if !existsA || !existsB {
		t.Fatalf("expected both cache entries to exist initially")
	}

	// Clear only Tenant A
	ClearArtifactCache("tenant-A", sharedEventID)

	// Verify Tenant A is removed, but Tenant B is completely intact
	globalArtifactCache.mu.Lock()
	_, existsAAfter := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-A", eventID: sharedEventID}]
	_, existsBAfter := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()

	if existsAAfter {
		t.Fatalf("expected Tenant A cache entry to be deleted")
	}
	if !existsBAfter {
		t.Fatalf("isolation violation: clearing Tenant A also deleted Tenant B's cache entry!")
	}

	// Clear Tenant B
	ClearArtifactCache("tenant-B", sharedEventID)

	globalArtifactCache.mu.Lock()
	_, existsBFinal := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()

	if existsBFinal {
		t.Fatalf("expected Tenant B cache entry to be deleted")
	}
}

// 4. Same-tenant, same-event cache hits still work.
func TestArtifactCache_SameTenant_SameEvent_CacheHitsWork(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "hit_test.bin")
	content := []byte("SAME_TENANT_SAME_EVENT_PAYLOAD")
	os.WriteFile(path, content, 0600)

	tenantID := "tenant-hit-1"
	eventID := "event-hit-1"

	// 1st call -> disk read (reads=1, hits=0)
	data1, err := GetArtifactBytes(tenantID, eventID, path)
	if err != nil || string(data1) != string(content) {
		t.Fatalf("failed 1st read: %v", err)
	}

	reads, hits := ArtifactCacheStats()
	if reads != 1 || hits != 0 {
		t.Fatalf("expected 1 read, 0 hits; got reads=%d, hits=%d", reads, hits)
	}

	// 2nd call -> cache hit (reads=1, hits=1)
	data2, err := GetArtifactBytes(tenantID, eventID, path)
	if err != nil || string(data2) != string(content) {
		t.Fatalf("failed 2nd read: %v", err)
	}

	reads, hits = ArtifactCacheStats()
	if reads != 1 || hits != 1 {
		t.Fatalf("expected 1 read, 1 hit; got reads=%d, hits=%d", reads, hits)
	}

	// 3rd call -> cache hit (reads=1, hits=2)
	data3, err := GetArtifactBytes(tenantID, eventID, path)
	if err != nil || string(data3) != string(content) {
		t.Fatalf("failed 3rd read: %v", err)
	}

	reads, hits = ArtifactCacheStats()
	if reads != 1 || hits != 2 {
		t.Fatalf("expected 1 read, 2 hits; got reads=%d, hits=%d", reads, hits)
	}
}

// 5. Panic recovery still clears only the relevant tenant/event cache before releasing its event lock.
func TestArtifactCache_PanicRecovery_ClearsOnlyRelevantTenantCache(t *testing.T) {
	ResetArtifactCache()
	defer ResetArtifactCache()

	tmpDir := t.TempDir()
	pathA := filepath.Join(tmpDir, "panicA.bin")
	pathB := filepath.Join(tmpDir, "panicB.bin")

	os.WriteFile(pathA, []byte("PANIC_DATA_A"), 0600)
	os.WriteFile(pathB, []byte("PANIC_DATA_B"), 0600)

	sharedEventID := "panic-isolated-shared-001"

	// Pre-populate Tenant B's cache for the shared event ID
	_, err := GetArtifactBytes("tenant-safe-B", sharedEventID, pathB)
	if err != nil {
		t.Fatalf("failed to cache Tenant B: %v", err)
	}

	// Verify Tenant B entry exists in cache
	globalArtifactCache.mu.Lock()
	_, bExistsBefore := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-safe-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()
	if !bExistsBefore {
		t.Fatalf("expected Tenant B cache entry to exist")
	}

	// Evaluate Tenant A with a rule that caches pathA and then panics
	store := &mockStorage{}
	ruleA := &artifactTrackingRule{
		id:       "ART-PANIC-A",
		filePath: pathA,
	}
	panicRule := &immediatePanicRule{id: "PANIC-IMMEDIATE"}

	engineA := NewEngine(store, []Rule{ruleA, panicRule})
	evA := makeTestEvent(sharedEventID)
	evA.TenantID = "tenant-panicking-A"

	res := engineA.Evaluate(context.Background(), evA)
	if res == nil || res.Status != StatusFailed {
		t.Fatalf("expected StatusFailed from recovered panic, got %v", res)
	}

	// Verify:
	// 1. Tenant A's cache was evicted
	// 2. Tenant B's cache remains intact
	// 3. Tenant A's event lock is released
	globalArtifactCache.mu.Lock()
	_, aExistsAfter := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-panicking-A", eventID: sharedEventID}]
	_, bExistsAfter := globalArtifactCache.entries[artifactCacheKey{tenantID: "tenant-safe-B", eventID: sharedEventID}]
	globalArtifactCache.mu.Unlock()

	if aExistsAfter {
		t.Fatalf("expected Tenant A cache to be cleared after panic recovery")
	}
	if !bExistsAfter {
		t.Fatalf("isolation violation: Tenant A's panic recovery cleared Tenant B's cache entry!")
	}
	if count := engineA.activeLockCount(); count != 0 {
		t.Fatalf("expected 0 active locks for Tenant A after panic, got %d", count)
	}
}

type blockingStoreStorage struct {
	*mockStorage
	storeOnce      sync.Once
	storeEnteredCh chan struct{}
	storeReleaseCh chan struct{}
}

func (b *blockingStoreStorage) Store(ctx context.Context, ev *events.CanonicalEvent) error {
	b.storeOnce.Do(func() {
		if b.storeEnteredCh != nil {
			close(b.storeEnteredCh)
		}
		if b.storeReleaseCh != nil {
			select {
			case <-b.storeReleaseCh:
			case <-ctx.Done():
			}
		}
	})
	return b.mockStorage.Store(ctx, ev)
}

type callbackRule struct {
	id string
	fn func(ev *events.CanonicalEvent) (bool, error)
}

func (r *callbackRule) ID() string                { return r.id }
func (r *callbackRule) Version() string           { return "1.0" }
func (r *callbackRule) Severity() string          { return "INFO" }
func (r *callbackRule) Confidence() float64       { return 1.0 }
func (r *callbackRule) Reason() string            { return "callback test rule" }
func (r *callbackRule) AttckEnterprise() []string { return nil }
func (r *callbackRule) AttckICS() []string        { return nil }
func (r *callbackRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	return r.fn(ev)
}

func TestDetectionEngine_Budget_SlowPersistenceDoesNotConsumeRuleBudget(t *testing.T) {
	baseStore := &mockStorage{}
	storeEnteredCh := make(chan struct{})
	storeReleaseCh := make(chan struct{})
	store := &blockingStoreStorage{
		mockStorage:    baseStore,
		storeEnteredCh: storeEnteredCh,
		storeReleaseCh: storeReleaseCh,
	}

	budget := 50 * time.Millisecond
	var rule2Executed int32

	rule1 := &callbackRule{
		id: "RULE-QUICK-MATCH",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			return true, nil
		},
	}
	rule2 := &callbackRule{
		id: "RULE-SECOND-MUST-RUN",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			atomic.StoreInt32(&rule2Executed, 1)
			return false, nil
		},
	}

	engine := NewEngine(store, []Rule{rule1, rule2})
	engine.SetMaxCumulativeScanDuration(budget)

	ev := makeTestEvent("slow-persist-budget-event-001")
	resCh := make(chan *ScanResult, 1)
	go func() {
		resCh <- engine.Evaluate(context.Background(), ev)
	}()

	select {
	case <-storeEnteredCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for finding Store to begin")
	}

	// Hold finding persistence strictly longer than the cumulative rule-execution budget.
	persistHoldTimer := time.NewTimer(budget + 40*time.Millisecond)
	defer persistHoldTimer.Stop()
	select {
	case <-persistHoldTimer.C:
	case res := <-resCh:
		t.Fatalf("Engine.Evaluate completed while persistence was still blocked: %+v", res)
	}
	close(storeReleaseCh)

	var res *ScanResult
	select {
	case res = <-resCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Engine.Evaluate to complete")
	}

	if res == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if res.Status != StatusCompleteWithFindings {
		t.Fatalf("expected status %s, got %s (partial=%v, errors=%v)",
			StatusCompleteWithFindings, res.Status, res.PartialReasons, res.Errors)
	}
	if res.TotalRules != 2 || res.RulesEvaluated != 2 || res.RulesSkipped != 0 {
		t.Errorf("unexpected rule accounting: total=%d, evaluated=%d, skipped=%d",
			res.TotalRules, res.RulesEvaluated, res.RulesSkipped)
	}
	if res.FindingsCount != 1 {
		t.Errorf("expected 1 finding, got %d", res.FindingsCount)
	}
	if len(res.PartialReasons) != 0 {
		t.Errorf("expected no partial reasons, got %v", res.PartialReasons)
	}
	if atomic.LoadInt32(&rule2Executed) != 1 {
		t.Errorf("expected rule 2 to execute after slow finding persistence finished")
	}
	if res.ScanDuration < budget {
		t.Errorf("expected overall ScanDuration (%v) >= budget (%v) due to blocked persistence",
			res.ScanDuration, budget)
	}
}

func TestDetectionEngine_Budget_SlowRuleExecutionConsumesRuleBudget(t *testing.T) {
	store := &mockStorage{}
	budget := 50 * time.Millisecond

	ruleEnteredCh := make(chan struct{})
	ruleReleaseCh := make(chan struct{})
	var rule2Executed int32

	rule1 := &callbackRule{
		id: "RULE-SLOW-EXEC",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			close(ruleEnteredCh)
			<-ruleReleaseCh
			return false, nil
		},
	}
	rule2 := &callbackRule{
		id: "RULE-AFTER-SLOW-EXEC",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			atomic.StoreInt32(&rule2Executed, 1)
			return false, nil
		},
	}

	engine := NewEngine(store, []Rule{rule1, rule2})
	engine.SetMaxCumulativeScanDuration(budget)

	ev := makeTestEvent("slow-rule-budget-event-001")
	resCh := make(chan *ScanResult, 1)
	go func() {
		resCh <- engine.Evaluate(context.Background(), ev)
	}()

	select {
	case <-ruleEnteredCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for rule 1 execution to start")
	}

	// Keep rule execution blocked strictly longer than the cumulative rule-execution budget.
	ruleHoldTimer := time.NewTimer(budget + 40*time.Millisecond)
	defer ruleHoldTimer.Stop()
	select {
	case <-ruleHoldTimer.C:
	case res := <-resCh:
		t.Fatalf("Engine.Evaluate completed while rule 1 was still blocked: %+v", res)
	}
	close(ruleReleaseCh)

	var res *ScanResult
	select {
	case res = <-resCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Engine.Evaluate to complete")
	}

	if res == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if res.Status != StatusPartialBudgetExceeded {
		t.Fatalf("expected status %s, got %s (errors=%v)",
			StatusPartialBudgetExceeded, res.Status, res.Errors)
	}
	if res.TotalRules != 2 || res.RulesEvaluated != 1 || res.RulesSkipped != 1 {
		t.Errorf("unexpected rule accounting: total=%d, evaluated=%d, skipped=%d",
			res.TotalRules, res.RulesEvaluated, res.RulesSkipped)
	}
	if atomic.LoadInt32(&rule2Executed) != 0 {
		t.Errorf("expected rule 2 to be skipped after rule 1 exhausted rule-execution budget")
	}
	if !containsString(res.PartialReasons, PartialReasonBudgetExceeded) {
		t.Errorf("expected PartialReasons to contain %s, got %v", PartialReasonBudgetExceeded, res.PartialReasons)
	}
}

func TestDetectionEngine_OuterPanicRecovery_FirstRuleAttempted(t *testing.T) {
	store := &mockStorage{}
	var afterPanicExecuted int32

	engine := NewEngine(store, []Rule{
		&panicIDRule{},
		&callbackRule{
			id: "AFTER-PANIC-1",
			fn: func(ev *events.CanonicalEvent) (bool, error) {
				atomic.StoreInt32(&afterPanicExecuted, 1)
				return false, nil
			},
		},
		&callbackRule{
			id: "AFTER-PANIC-2",
			fn: func(ev *events.CanonicalEvent) (bool, error) {
				atomic.StoreInt32(&afterPanicExecuted, 1)
				return false, nil
			},
		},
	})

	ev := makeTestEvent("outer-panic-first-rule-001")
	res := engine.Evaluate(context.Background(), ev)
	if res == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if res.Status != StatusFailed {
		t.Fatalf("expected StatusFailed, got %s", res.Status)
	}
	if res.TotalRules != 3 || res.RulesEvaluated != 1 || res.RulesSkipped != 2 {
		t.Fatalf("expected total=3 evaluated=1 skipped=2, got total=%d evaluated=%d skipped=%d",
			res.TotalRules, res.RulesEvaluated, res.RulesSkipped)
	}
	if res.RulesEvaluated+res.RulesSkipped != res.TotalRules {
		t.Errorf("invariant violated: evaluated=%d skipped=%d total=%d",
			res.RulesEvaluated, res.RulesSkipped, res.TotalRules)
	}
	if atomic.LoadInt32(&afterPanicExecuted) != 0 {
		t.Errorf("rules after outer panic must not execute or be counted as evaluated")
	}
}

type panicBothEvalAndIDRule struct{}

func (r *panicBothEvalAndIDRule) ID() string {
	panic("secondary panic in rule.ID()")
}
func (r *panicBothEvalAndIDRule) Version() string           { return "1.0" }
func (r *panicBothEvalAndIDRule) Severity() string          { return "INFO" }
func (r *panicBothEvalAndIDRule) Confidence() float64       { return 1.0 }
func (r *panicBothEvalAndIDRule) Reason() string            { return "double panic rule" }
func (r *panicBothEvalAndIDRule) AttckEnterprise() []string { return nil }
func (r *panicBothEvalAndIDRule) AttckICS() []string        { return nil }
func (r *panicBothEvalAndIDRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	panic("primary panic in Evaluate()")
}

func TestDetectionEngine_RulePanic_SecondaryIDPanicPreservesAccounting(t *testing.T) {
	store := &mockStorage{}
	var secondRuleRan int32

	engine := NewEngine(store, []Rule{
		&panicBothEvalAndIDRule{},
		&callbackRule{
			id: "SAFE-SECOND-RULE",
			fn: func(ev *events.CanonicalEvent) (bool, error) {
				atomic.StoreInt32(&secondRuleRan, 1)
				return false, nil
			},
		},
	})

	ev := makeTestEvent("secondary-id-panic-001")
	res := engine.Evaluate(context.Background(), ev)
	if res == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if res.Status != StatusFailed {
		t.Fatalf("expected StatusFailed, got %s", res.Status)
	}
	if res.TotalRules != 2 || res.RulesEvaluated != 2 || res.RulesSkipped != 0 {
		t.Fatalf("expected total=2 evaluated=2 skipped=0, got total=%d evaluated=%d skipped=%d",
			res.TotalRules, res.RulesEvaluated, res.RulesSkipped)
	}
	if atomic.LoadInt32(&secondRuleRan) != 1 {
		t.Errorf("expected second rule to still execute cleanly after recovered first-rule panic")
	}

	foundPrimaryPanic := false
	for _, errMsg := range res.Errors {
		if containsSubstring(errMsg, "primary panic in Evaluate()") {
			foundPrimaryPanic = true
			break
		}
	}
	if !foundPrimaryPanic {
		t.Errorf("expected original Evaluate() panic message preserved in result.Errors, got: %v", res.Errors)
	}
}

type errorLoggingIDPanicRule struct {
	idCalls    int32
	panicAfter int32 // 0 = always panic on ID(), N = panic once call count > N
	severity   string
	evalMatch  bool
	evalErr    error
}

func (r *errorLoggingIDPanicRule) ID() string {
	n := atomic.AddInt32(&r.idCalls, 1)
	if n > r.panicAfter {
		panic("secondary panic in logging rule.ID()")
	}
	return "PANIC-LOG-AFTER-CREATE"
}
func (r *errorLoggingIDPanicRule) Version() string           { return "1.0" }
func (r *errorLoggingIDPanicRule) Severity() string          { return r.severity }
func (r *errorLoggingIDPanicRule) Confidence() float64       { return 100.0 }
func (r *errorLoggingIDPanicRule) Reason() string            { return "logging ID panic regression" }
func (r *errorLoggingIDPanicRule) AttckEnterprise() []string { return nil }
func (r *errorLoggingIDPanicRule) AttckICS() []string        { return nil }
func (r *errorLoggingIDPanicRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	return r.evalMatch, r.evalErr
}

type failingStoreStorage struct {
	mockStorage
	storeErr error
}

func (s *failingStoreStorage) Store(ctx context.Context, ev *events.CanonicalEvent) error {
	return s.storeErr
}

func TestDetectionEngine_ErrorLogging_SafeRuleIDPanicPreservesAccounting(t *testing.T) {
	t.Run("timeout logging ID panic preserves PARTIAL_SCAN_RULE_TIMEOUT", func(t *testing.T) {
		store := &mockStorage{}
		r := &errorLoggingIDPanicRule{panicAfter: 0, evalErr: fmt.Errorf("scanner aborted: %w", ErrRuleScanTimeout)}
		engine := NewEngine(store, []Rule{r})
		res := engine.Evaluate(context.Background(), makeTestEvent("log-id-panic-timeout-1"))
		if res == nil || res.Status != StatusPartialRuleTimeout {
			t.Fatalf("expected %s, got %+v", StatusPartialRuleTimeout, res)
		}
		if res.RulesTimedOut != 1 || res.RulesEvaluated != 1 || res.RulesSkipped != 0 || len(res.Errors) != 0 {
			t.Fatalf("unexpected accounting on timeout logging ID panic: %+v", res)
		}
	})

	t.Run("evaluation error logging ID panic preserves original error", func(t *testing.T) {
		store := &mockStorage{}
		r := &errorLoggingIDPanicRule{panicAfter: 0, evalErr: errors.New("original rule failure")}
		engine := NewEngine(store, []Rule{r})
		res := engine.Evaluate(context.Background(), makeTestEvent("log-id-panic-evalerr-1"))
		if res == nil || res.Status != StatusFailed {
			t.Fatalf("expected %s, got %+v", StatusFailed, res)
		}
		if res.RulesEvaluated != 1 || res.RulesSkipped != 0 || len(res.Errors) != 1 {
			t.Fatalf("expected evaluated=1 skipped=0 1 error, got %+v", res)
		}
		if !containsSubstring(res.Errors[0], "original rule failure") || containsSubstring(res.Errors[0], "panic in evaluate loop") {
			t.Errorf("expected original error without outer loop panic, got: %v", res.Errors)
		}
	})

	t.Run("finding validation error logging ID panic preserves validation error", func(t *testing.T) {
		store := &mockStorage{}
		// createFinding reads rule.ID() twice (UUIDv5 dedup key + RuleID field); panic on call 3+ during error logging.
		r := &errorLoggingIDPanicRule{panicAfter: 2, severity: "INVALID_SEVERITY", evalMatch: true}
		engine := NewEngine(store, []Rule{r})
		res := engine.Evaluate(context.Background(), makeTestEvent("log-id-panic-validate-1"))
		if res == nil || res.Status != StatusFailed {
			t.Fatalf("expected %s, got %+v", StatusFailed, res)
		}
		if res.RulesEvaluated != 1 || res.RulesSkipped != 0 || len(res.Errors) != 1 {
			t.Fatalf("expected evaluated=1 skipped=0 1 error, got %+v", res)
		}
		if !containsSubstring(res.Errors[0], "finding validation error") || containsSubstring(res.Errors[0], "panic in evaluate loop") {
			t.Errorf("expected finding validation error without outer loop panic, got: %v", res.Errors)
		}
	})

	t.Run("finding persistence error logging ID panic preserves store error", func(t *testing.T) {
		store := &failingStoreStorage{storeErr: errors.New("simulated sqlite write error")}
		// createFinding reads rule.ID() twice (UUIDv5 dedup key + RuleID field); panic on call 3+ during error logging.
		r := &errorLoggingIDPanicRule{panicAfter: 2, severity: "CRITICAL", evalMatch: true}
		engine := NewEngine(store, []Rule{r})
		res := engine.Evaluate(context.Background(), makeTestEvent("log-id-panic-store-1"))
		if res == nil || res.Status != StatusFailed {
			t.Fatalf("expected %s, got %+v", StatusFailed, res)
		}
		if res.RulesEvaluated != 1 || res.RulesSkipped != 0 || len(res.Errors) != 1 {
			t.Fatalf("expected evaluated=1 skipped=0 1 error, got %+v", res)
		}
		if !containsSubstring(res.Errors[0], "simulated sqlite write error") || containsSubstring(res.Errors[0], "panic in evaluate loop") {
			t.Errorf("expected simulated store error without outer loop panic, got: %v", res.Errors)
		}
	})
}

func TestDetectionEngine_TimeoutClassification_TypedOnly(t *testing.T) {
	t.Run("genuine typed scanner timeout produces PARTIAL_SCAN_RULE_TIMEOUT", func(t *testing.T) {
		store := &mockStorage{}
		engine := NewEngine(store, []Rule{
			&callbackRule{
				id: "TYPED-SCAN-TIMEOUT",
				fn: func(ev *events.CanonicalEvent) (bool, error) {
					return false, fmt.Errorf("native abort: %w", ErrRuleScanTimeout)
				},
			},
		})
		res := engine.Evaluate(context.Background(), makeTestEvent("typed-timeout-1"))
		if res == nil || res.Status != StatusPartialRuleTimeout {
			t.Fatalf("expected %s, got %+v", StatusPartialRuleTimeout, res)
		}
		if res.RulesTimedOut != 1 || res.RulesEvaluated != 1 || res.RulesSkipped != 0 {
			t.Errorf("unexpected accounting: %+v", res)
		}
		if len(res.PartialReasons) != 1 || res.PartialReasons[0] != PartialReasonRuleTimeout {
			t.Errorf("unexpected PartialReasons: %v", res.PartialReasons)
		}
	})

	t.Run("context.DeadlineExceeded produces PARTIAL_SCAN_RULE_TIMEOUT", func(t *testing.T) {
		store := &mockStorage{}
		engine := NewEngine(store, []Rule{
			&callbackRule{
				id: "DEADLINE-TIMEOUT",
				fn: func(ev *events.CanonicalEvent) (bool, error) {
					return false, fmt.Errorf("context deadline: %w", context.DeadlineExceeded)
				},
			},
		})
		res := engine.Evaluate(context.Background(), makeTestEvent("typed-timeout-2"))
		if res == nil || res.Status != StatusPartialRuleTimeout || res.RulesTimedOut != 1 {
			t.Fatalf("expected %s with RulesTimedOut=1, got %+v", StatusPartialRuleTimeout, res)
		}
	})

	t.Run("non-timeout error containing timeout text produces FAILED", func(t *testing.T) {
		store := &mockStorage{}
		engine := NewEngine(store, []Rule{
			&callbackRule{
				id: "TEXTUAL-TIMEOUT-ERROR",
				fn: func(ev *events.CanonicalEvent) (bool, error) {
					return false, errors.New("upstream rule lookup failed: timeout, timed out, deadline exceeded string in message")
				},
			},
		})
		res := engine.Evaluate(context.Background(), makeTestEvent("typed-timeout-3"))
		if res == nil || res.Status != StatusFailed {
			t.Fatalf("expected %s, got %+v", StatusFailed, res)
		}
		if res.RulesTimedOut != 0 {
			t.Errorf("expected RulesTimedOut=0 for string-only non-timeout error, got %d", res.RulesTimedOut)
		}
		if len(res.PartialReasons) != 0 {
			t.Errorf("expected no partial reasons, got %v", res.PartialReasons)
		}
		if len(res.Errors) == 0 {
			t.Errorf("expected explicit error recorded in result.Errors")
		}
	})

	t.Run("artifact read and permission failures produce FAILED even with timeout in path", func(t *testing.T) {
		store := &mockStorage{}
		engine := NewEngine(store, []Rule{
			&callbackRule{
				id: "PERM-FAIL-RULE",
				fn: func(ev *events.CanonicalEvent) (bool, error) {
					return false, fmt.Errorf("failed to open artifact at /var/log/timeout_artifact.bin: %w", os.ErrPermission)
				},
			},
			&callbackRule{
				id: "CACHE-MISSING-RULE",
				fn: func(ev *events.CanonicalEvent) (bool, error) {
					_, err := GetArtifactBytes(ev.TenantID, ev.EventID, filepath.Join(t.TempDir(), "timeout_missing.bin"))
					return false, err
				},
			},
		})
		res := engine.Evaluate(context.Background(), makeTestEvent("typed-timeout-4"))
		if res == nil || res.Status != StatusFailed {
			t.Fatalf("expected %s, got %+v", StatusFailed, res)
		}
		if res.RulesTimedOut != 0 {
			t.Errorf("expected RulesTimedOut=0 for permission/read errors, got %d", res.RulesTimedOut)
		}
		if len(res.PartialReasons) != 0 {
			t.Errorf("expected no PartialReasons, got %v", res.PartialReasons)
		}
		if res.RulesEvaluated != 2 || len(res.Errors) != 2 {
			t.Errorf("expected 2 evaluated rules and 2 errors, got evaluated=%d errors=%v", res.RulesEvaluated, res.Errors)
		}
	})
}

func TestDetectionEngine_Budget_ActiveRuleExceedsCutoffWithoutPreemption(t *testing.T) {
	store := &mockStorage{}
	budget := 40 * time.Millisecond

	rule1EnteredCh := make(chan struct{})
	rule1ReleaseCh := make(chan struct{})
	var rule2Executed int32

	rule1 := &callbackRule{
		id: "ACTIVE-OVERRUN-MATCH",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			close(rule1EnteredCh)
			<-rule1ReleaseCh
			return true, nil
		},
	}
	rule2 := &callbackRule{
		id: "SUBSEQUENT-ADMISSION-BLOCKED",
		fn: func(ev *events.CanonicalEvent) (bool, error) {
			atomic.StoreInt32(&rule2Executed, 1)
			return false, nil
		},
	}

	engine := NewEngine(store, []Rule{rule1, rule2})
	engine.SetMaxCumulativeScanDuration(budget)

	ev := makeTestEvent("admission-cutoff-001")
	resCh := make(chan *ScanResult, 1)
	go func() {
		resCh <- engine.Evaluate(context.Background(), ev)
	}()

	select {
	case <-rule1EnteredCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for active rule 1")
	}

	// Keep active rule running past the cutoff: cumulative budget is an admission gate for rule 2,
	// so rule 1 runs to completion without preemption and persists its finding.
	holdTimer := time.NewTimer(budget + 40*time.Millisecond)
	defer holdTimer.Stop()
	select {
	case <-holdTimer.C:
	case res := <-resCh:
		t.Fatalf("Engine.Evaluate returned early before active rule finished: %+v", res)
	}
	close(rule1ReleaseCh)

	var res *ScanResult
	select {
	case res = <-resCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Engine.Evaluate completion")
	}

	if res == nil {
		t.Fatalf("expected non-nil ScanResult")
	}
	if res.Status != StatusPartialBudgetExceeded {
		t.Fatalf("expected %s, got %s (errors=%v)", StatusPartialBudgetExceeded, res.Status, res.Errors)
	}
	if res.FindingsCount != 1 {
		t.Errorf("expected active rule finding preserved (FindingsCount=1), got %d", res.FindingsCount)
	}
	if res.RulesEvaluated != 1 || res.RulesSkipped != 1 || res.TotalRules != 2 {
		t.Errorf("expected evaluated=1 skipped=1 total=2, got %+v", res)
	}
	if atomic.LoadInt32(&rule2Executed) != 0 {
		t.Errorf("expected rule 2 skipped at admission cutoff")
	}
	if !containsString(res.PartialReasons, PartialReasonBudgetExceeded) {
		t.Errorf("expected PartialReasonBudgetExceeded, got %v", res.PartialReasons)
	}
}

func BenchmarkPhase4_ScanStatus_20EPS_2HourSimulation(b *testing.B) {
	ctx := context.Background()
	tmpDir := b.TempDir()
	dbPath := filepath.Join(tmpDir, "status_2h.db")
	idPath := filepath.Join(tmpDir, "identity.json")

	st := storage.NewSQLiteStorage(dbPath, idPath, 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		b.Fatalf("Init failed: %v", err)
	}
	defer st.Close()
	db := st.GetDB()

	statSizes := func() (dbSz, walSz, shmSz int64) {
		if fi, err := os.Stat(dbPath); err == nil {
			dbSz = fi.Size()
		}
		if fi, err := os.Stat(dbPath + "-wal"); err == nil {
			walSz = fi.Size()
		}
		if fi, err := os.Stat(dbPath + "-shm"); err == nil {
			shmSz = fi.Size()
		}
		return
	}

	b0, w0, s0 := statSizes()
	b.Logf("INITIAL db=%d wal=%d shm=%d total=%d", b0, w0, s0, b0+w0+s0)

	const totalRows = 144000 // 20 events/sec * 7200 sec (2 hours)
	start := time.Now()

	for i := 1; i <= totalRows; i++ {
		res := &ScanResult{
			SourceEventID:  fmt.Sprintf("sim-ev-%06d", i),
			TenantID:       "tenant-qual-01",
			TotalRules:     64,
			RulesEvaluated: 64,
			ScanDuration:   3 * time.Millisecond,
			Status:         StatusCompleteNoFindings,
		}
		switch {
		case i%100 == 0:
			res.Status = StatusFailed
			res.Errors = []string{"rule YARA-OT-01 evaluation error: failed to open artifact at /opt/plc/firmware.bin: permission denied"}
		case i%100 == 50:
			res.Status = StatusPartialBudgetExceeded
			res.RulesEvaluated = 40
			res.RulesSkipped = 24
			res.PartialReasons = []string{PartialReasonBudgetExceeded}
		case i%33 == 0:
			res.Status = StatusCompleteWithFindings
			res.FindingsCount = 1
		}
		if err := StoreScanStatusSQL(ctx, db, res); err != nil {
			b.Fatalf("StoreScanStatusSQL at %d failed: %v", i, err)
		}
		if i%36000 == 0 {
			d, w, s := statSizes()
			b.Logf("PROGRESS %dm (%d rows, elapsed=%v): db=%d wal=%d shm=%d total=%d",
				(i/20)/60, i, time.Since(start), d, w, s, d+w+s)
		}
	}

	dPre, wPre, sPre := statSizes()
	b.Logf("PRE_CHECKPOINT (144k rows, elapsed=%v): db=%d wal=%d shm=%d total=%d bytesPerRow=%.2f",
		time.Since(start), dPre, wPre, sPre, dPre+wPre+sPre, float64(dPre+wPre+sPre)/float64(totalRows))

	var busy, logFrames, ckpt int
	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE);").Scan(&busy, &logFrames, &ckpt); err != nil {
		b.Fatal(err)
	}
	dPas, wPas, sPas := statSizes()
	b.Logf("POST_PASSIVE_CKPT (busy=%d log=%d ckpt=%d): db=%d wal=%d shm=%d total=%d",
		busy, logFrames, ckpt, dPas, wPas, sPas, dPas+wPas+sPas)

	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logFrames, &ckpt); err != nil {
		b.Fatal(err)
	}
	dTrn, wTrn, sTrn := statSizes()
	var pageCount, pageSize, freePages int64
	_ = db.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pageCount)
	_ = db.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&pageSize)
	_ = db.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&freePages)
	b.Logf("POST_TRUNCATE_CKPT (busy=%d log=%d ckpt=%d): db=%d wal=%d shm=%d total=%d netBytesPerRow=%.2f (pages=%d pageSize=%d free=%d)",
		busy, logFrames, ckpt, dTrn, wTrn, sTrn, dTrn+wTrn+sTrn, float64(dTrn-b0)/float64(totalRows), pageCount, pageSize, freePages)
}

type warningMatchRule struct {
	id string
}

func (r *warningMatchRule) ID() string                { return r.id }
func (r *warningMatchRule) Version() string           { return "1.0" }
func (r *warningMatchRule) Severity() string          { return "WARNING" }
func (r *warningMatchRule) Confidence() float64       { return 85.0 }
func (r *warningMatchRule) Reason() string            { return "custom warning rule matched" }
func (r *warningMatchRule) AttckEnterprise() []string { return nil }
func (r *warningMatchRule) AttckICS() []string        { return nil }
func (r *warningMatchRule) Evaluate(ev *events.CanonicalEvent) (bool, error) {
	return ev != nil && ev.EventID == "00000000-0000-4000-8000-000000000001", nil
}

func TestEngine_CustomWarningFindingPrunedUnderQuotaPreservesLossAndStatus(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "custom_warn_finding.db")

	st := storage.NewSQLiteStorage(dbPath, "", 512*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	srcEv := &events.CanonicalEvent{
		EventID:       "00000000-0000-4000-8000-000000000001",
		TenantID:      "tenant-ot",
		SiteID:        "site-ot",
		OccurredAt:    time.Now().UTC(),
		Source:        "plc",
		Category:      "network",
		Severity:      "INFO",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if err := st.Store(ctx, srcEv); err != nil {
		t.Fatal(err)
	}

	engine := NewEngine(st, []Rule{&warningMatchRule{id: "CUSTOM-WARN-01"}})
	res := engine.Evaluate(ctx, srcEv)
	if res == nil || res.Status != StatusCompleteWithFindings || res.FindingsCount != 1 {
		t.Fatalf("expected COMPLETE_WITH_FINDINGS (1 finding), got %+v", res)
	}

	// Capture custom WARNING finding event_id.
	var findingID string
	if err := st.GetDB().QueryRowContext(ctx, `SELECT event_id FROM events WHERE severity = 'WARNING' LIMIT 1`).Scan(&findingID); err != nil {
		t.Fatalf("failed to find persisted WARNING finding: %v", err)
	}

	// Flood WARNING events past 512 KiB quota until the earlier custom WARNING finding itself is pruned.
	pad := fmt.Sprintf("%016384d", 0)
	for i := 10; i <= 95; i++ {
		filler := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", i),
			TenantID:      "tenant-ot",
			SiteID:        "site-ot",
			OccurredAt:    time.Now().UTC(),
			Source:        "syslog",
			Category:      "system",
			Severity:      "WARNING",
			Metadata:      map[string]interface{}{"pad": pad},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := st.Store(ctx, filler); err != nil {
			t.Fatal(err)
		}
	}

	refs, err := st.InspectFindingEvidence(ctx, findingID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].EvidenceState != storage.EvidenceStateFindingPruned {
		t.Fatalf("expected FindingEvidenceRef marked FINDING_PRUNED when WARNING finding pruned, got %+v", refs)
	}

	summary, err := st.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.EvidenceLossTotal == 0 {
		t.Fatalf("expected EvidenceLossTotal > 0 when WARNING finding pruned, got %+v", summary)
	}
	foundFindingLoss := false
	for _, r := range summary.Ranges {
		if r.LossKind == storage.LossKindQuotaPrunedFinding {
			foundFindingLoss = true
		}
	}
	if !foundFindingLoss {
		t.Fatalf("expected QUOTA_PRUNED_FINDING range entry, got %+v", summary.Ranges)
	}

	// Scan status for srcEv MUST remain COMPLETE_WITH_FINDINGS (never deleted or reset clean).
	persisted, err := GetDurableScanStatus(ctx, st, "tenant-ot", srcEv.EventID)
	if err != nil || persisted.Status != StatusCompleteWithFindings || persisted.FindingsCount != 1 {
		t.Fatalf("expected durable scan status preserved as COMPLETE_WITH_FINDINGS, got res=%+v err=%v", persisted, err)
	}
}

func TestDetection_ScanStatusOnly_NoEventWritesTriggersQuotaAndHealth(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "status_only_quota.db")

	st := storage.NewSQLiteStorage(dbPath, "", 256*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Seed 10 prunable INFO events initially, then issue ONLY scan-status writes (no further event Store calls).
	infoPad := fmt.Sprintf("%08192d", 0)
	for i := 1; i <= 10; i++ {
		if err := st.Store(ctx, &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", i),
			TenantID:      "tenant-ot",
			SiteID:        "site-ot",
			OccurredAt:    time.Now().UTC(),
			Source:        "fs",
			Category:      "file",
			Severity:      "INFO",
			Metadata:      map[string]interface{}{"pad": infoPad},
			SchemaVersion: events.CurrentSchemaVersion,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Write protected FAILED scan statuses (~4 KB error payload each) until quota is exceeded AND EMERGENCY triggers.
	errPayload := fmt.Sprintf("%04096d", 0)
	var rejectedAt int
	for i := 1; i <= 120; i++ {
		status := StatusFailed
		if rejectedAt == 0 && i > 70 {
			// Also test writing a prunable COMPLETE_NO_FINDINGS once emergency is reached.
			status = StatusCompleteNoFindings
		}
		err := RecordDurableScanStatus(ctx, st, &ScanResult{
			SourceEventID:  fmt.Sprintf("00000000-0000-4000-9000-%012d", i),
			TenantID:       "tenant-ot",
			TotalRules:     1,
			RulesEvaluated: 1,
			Status:         status,
			Errors:         []string{errPayload},
		})
		if err != nil {
			if errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
				rejectedAt = i
				break
			}
			t.Fatalf("unexpected non-emergency status write failure at %d: %v", i, err)
		}
	}

	if rejectedAt == 0 {
		t.Fatalf("expected sustained scan-status-only writes to prune old INFO events and reach STORAGE_EMERGENCY")
	}

	sum, err := st.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.DroppedInfo == 0 {
		t.Fatalf("expected scan-status-only writes to prune all prunable INFO events, got DroppedInfo=%d", sum.DroppedInfo)
	}
	if sum.RejectedBeforeCommitTotal == 0 {
		t.Fatalf("expected rejected scan status recorded in RejectedBeforeCommitTotal, got 0")
	}
	if st.HealthState() != "EMERGENCY" {
		t.Fatalf("expected HealthState == EMERGENCY after scan-status-only quota saturation, got %s", st.HealthState())
	}
}

func TestDetection_CriticalScanStatusesSaturateVisiblyWithoutBypass(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "critical_status_saturation.db")

	st := storage.NewSQLiteStorage(dbPath, "", 256*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Write ONLY repeated CRITICAL scan statuses (COMPLETE_WITH_FINDINGS / FAILED) with ZERO events in events.
	errPayload := fmt.Sprintf("%04096d", 0)
	for i := 1; i <= 75; i++ {
		status := StatusCompleteWithFindings
		findings := 1
		if i%2 == 0 {
			status = StatusFailed
			findings = 0
		}
		err := RecordDurableScanStatus(ctx, st, &ScanResult{
			SourceEventID:  fmt.Sprintf("00000000-0000-4000-a000-%012d", i),
			TenantID:       "tenant-crit",
			TotalRules:     4,
			RulesEvaluated: 4,
			FindingsCount:  findings,
			Status:         status,
			Errors:         []string{errPayload},
		})
		if err != nil {
			t.Fatalf("CRITICAL status %d should remain protected without silent drop: %v", i, err)
		}
	}

	if st.HealthState() != "EMERGENCY" {
		t.Fatalf("expected HealthState EMERGENCY after repeated CRITICAL statuses exceed quota, got %s", st.HealthState())
	}

	sum, err := st.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.EmergencySaturationWritesTotal == 0 {
		t.Fatalf("expected EmergencySaturationWritesTotal > 0 recording CRITICAL emergency saturation writes, got %+v", sum)
	}

	// Non-critical COMPLETE_NO_FINDINGS must now fail honestly with ErrStoreFailedBeforeCommit (never grow past cap cleanly).
	errClean := RecordDurableScanStatus(ctx, st, &ScanResult{
		SourceEventID:  "00000000-0000-4000-b000-000000000001",
		TenantID:       "tenant-crit",
		TotalRules:     4,
		RulesEvaluated: 4,
		Status:         StatusCompleteNoFindings,
	})
	if !errors.Is(errClean, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected COMPLETE_NO_FINDINGS rejected under CRITICAL-saturated EMERGENCY, got %v", errClean)
	}

	// Missing status must still return ErrScanStatusNotFound (never spoof clean/no-findings).
	if _, err := GetDurableScanStatus(ctx, st, "tenant-crit", "00000000-0000-4000-ffff-000000000001"); !errors.Is(err, ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound for unrecorded status, got %v", err)
	}
}

func TestDetection_CriticalScanStatus_SustainedEmergencyMeasurement(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "critical_sustained_measure.db")

	const quotaBytes = 256 * 1024
	st := storage.NewSQLiteStorage(dbPath, "", quotaBytes)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Sustained status-only CRITICAL writes (~4 KiB payload each) past 256 KiB quota, with zero events in events table.
	errPayload := fmt.Sprintf("%04096d", 0)
	const sustainedCritWrites = 140
	for i := 1; i <= sustainedCritWrites; i++ {
		status := StatusCompleteWithFindings
		findings := 1
		if i%2 == 0 {
			status = StatusFailed
			findings = 0
		}
		if err := RecordDurableScanStatus(ctx, st, &ScanResult{
			SourceEventID:  fmt.Sprintf("00000000-0000-4000-c000-%012d", i),
			TenantID:       "tenant-meas",
			TotalRules:     4,
			RulesEvaluated: 4,
			FindingsCount:  findings,
			Status:         status,
			Errors:         []string{errPayload},
		}); err != nil {
			t.Fatalf("expected CRITICAL scan status %d to persist above quota, got %v", i, err)
		}
	}

	// Verify both PARTIAL (WARNING) and COMPLETE_NO_FINDINGS (INFO) reject closed with ErrStoreFailedBeforeCommit and account durably.
	if err := RecordDurableScanStatus(ctx, st, &ScanResult{
		SourceEventID:  "00000000-0000-4000-d000-000000000001",
		TenantID:       "tenant-meas",
		TotalRules:     4,
		RulesEvaluated: 2,
		RulesSkipped:   2,
		Status:         StatusPartialRuleTimeout,
	}); !errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected PARTIAL_SCAN_RULE_TIMEOUT rejected under CRITICAL-saturated EMERGENCY, got %v", err)
	}
	if err := RecordDurableScanStatus(ctx, st, &ScanResult{
		SourceEventID:  "00000000-0000-4000-d000-000000000002",
		TenantID:       "tenant-meas",
		TotalRules:     4,
		RulesEvaluated: 4,
		Status:         StatusCompleteNoFindings,
	}); !errors.Is(err, storage.ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected COMPLETE_NO_FINDINGS rejected under CRITICAL-saturated EMERGENCY, got %v", err)
	}

	// Verify missing rejected IDs return ErrScanStatusNotFound (never spoof clean).
	if _, err := GetDurableScanStatus(ctx, st, "tenant-meas", "00000000-0000-4000-d000-000000000001"); !errors.Is(err, ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound for rejected PARTIAL status, got %v", err)
	}

	var statusRows, eventRows int64
	_ = st.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status`).Scan(&statusRows)
	_ = st.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&eventRows)
	sum, err := st.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}

	statSz := func(p string) int64 {
		info, sErr := os.Stat(p)
		if sErr != nil {
			return 0
		}
		return info.Size()
	}
	dbSz := statSz(dbPath)
	walSz := statSz(dbPath + "-wal")
	shmSz := statSz(dbPath + "-shm")
	totalPhys := dbSz + walSz + shmSz

	if statusRows != sustainedCritWrites || eventRows != 0 {
		t.Fatalf("expected %d persisted CRITICAL statuses and 0 events, got statuses=%d events=%d", sustainedCritWrites, statusRows, eventRows)
	}
	if totalPhys <= quotaBytes || sum.EmergencySaturationWritesTotal == 0 || sum.RejectedBeforeCommitTotal != 2 {
		t.Fatalf("expected quota growth (>%d) and exact emergency/rejection counters, got total=%d critBypass=%d rej=%d",
			quotaBytes, totalPhys, sum.EmergencySaturationWritesTotal, sum.RejectedBeforeCommitTotal)
	}

	t.Logf("SCAN_STATUS_SATURATION_MEASUREMENT quota=%d db=%d wal=%d shm=%d total=%d status_rows=%d event_rows=%d critical_emergency_writes=%d rejected_statuses=%d state=%s",
		quotaBytes, dbSz, walSz, shmSz, totalPhys, statusRows, eventRows, sum.EmergencySaturationWritesTotal, sum.RejectedBeforeCommitTotal, st.HealthState())
}

type statusAlertSpy struct {
	mu      sync.Mutex
	signals []health.Signal
}

func (s *statusAlertSpy) Notify(sig *health.Signal) error {
	s.mu.Lock()
	if sig != nil {
		s.signals = append(s.signals, *sig)
	}
	s.mu.Unlock()
	return nil
}

func (s *statusAlertSpy) countState(state string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, sig := range s.signals {
		if sig.State == state {
			n++
		}
	}
	return n
}

func TestDetection_CriticalScanStatus_CapacityScaleAndRestartMatrix(t *testing.T) {
	ctx := context.Background()

	statSz := func(p string) int64 {
		info, err := os.Stat(p)
		if err != nil {
			return 0
		}
		return info.Size()
	}

	measureScenario := func(name string, quotaBytes int64, count int, failedPct int, errLen int) {
		dbPath := filepath.Join(t.TempDir(), name+".db")
		st := storage.NewSQLiteStorage(dbPath, "", quotaBytes)
		if err := st.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		var bBusy, bLog, bCkpt int
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&bBusy, &bLog, &bCkpt)
		baseDB := statSz(dbPath)

		var errSlice []string
		if errLen > 0 {
			errSlice = []string{fmt.Sprintf("%0*d", errLen, 0)}
		}

		var findingsRows, failedRows int
		for i := 1; i <= count; i++ {
			status := StatusCompleteWithFindings
			findings := 1
			var errs []string
			useFailed := false
			switch failedPct {
			case 100:
				useFailed = true
			case 50:
				useFailed = (i%2 == 0)
			case 0:
				useFailed = false
			default:
				useFailed = ((i-1)%100 < failedPct)
			}
			if useFailed {
				status = StatusFailed
				findings = 0
				errs = errSlice
				failedRows++
			} else {
				findingsRows++
			}
			if err := RecordDurableScanStatus(ctx, st, &ScanResult{
				SourceEventID:  fmt.Sprintf("00000000-0000-4000-e000-%012d", i),
				TenantID:       "tenant-cap",
				TotalRules:     64,
				RulesEvaluated: 64,
				FindingsCount:  findings,
				Status:         status,
				Errors:         errs,
			}); err != nil {
				t.Fatalf("%s write %d failed: %v", name, i, err)
			}
		}

		var statusRows, pageCount, freelistCount int64
		_ = st.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status`).Scan(&statusRows)
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA page_count;`).Scan(&pageCount)
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA freelist_count;`).Scan(&freelistCount)
		preDB, preWAL, preSHM := statSz(dbPath), statSz(dbPath+"-wal"), statSz(dbPath+"-shm")
		preTotal := preDB + preWAL + preSHM

		sum, err := st.InspectLossSummary(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Force WAL TRUNCATE to measure exact steady-state on-disk B-tree page density alongside live WAL footprint.
		var busy, logFrames, ckpt int
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&busy, &logFrames, &ckpt)
		var postPageCount, postFreelist int64
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA page_count;`).Scan(&postPageCount)
		_ = st.GetDB().QueryRowContext(ctx, `PRAGMA freelist_count;`).Scan(&postFreelist)
		postDB, postWAL, postSHM := statSz(dbPath), statSz(dbPath+"-wal"), statSz(dbPath+"-shm")
		postTotal := postDB + postWAL + postSHM
		netDelta := postDB - baseDB

		if statusRows != int64(count) {
			t.Fatalf("%s expected %d rows, got %d", name, count, statusRows)
		}

		t.Logf("CRIT_STATUS_SCALE scenario=%s quota=%d base_db=%d count=%d (findings=%d failed=%d errLen=%d) pre={db=%d wal=%d shm=%d total=%d pages=%d free=%d gross_b_per_row=%.2f} post_ckpt={db=%d wal=%d shm=%d total=%d pages=%d free=%d gross_b_per_row=%.2f net_delta=%d net_b_per_row=%.2f} state=%s emerg_writes=%d",
			name, quotaBytes, baseDB, count, findingsRows, failedRows, errLen,
			preDB, preWAL, preSHM, preTotal, pageCount, freelistCount, float64(preTotal)/float64(count),
			postDB, postWAL, postSHM, postTotal, postPageCount, postFreelist, float64(postDB)/float64(count),
			netDelta, float64(netDelta)/float64(count),
			st.HealthState(), sum.EmergencySaturationWritesTotal)
	}

	// Realistic mix (~128B FAILED errors, 0B COMPLETE_WITH_FINDINGS errors) across 140, 1000, and 5000 status-only writes:
	measureScenario("n140_50_50_q256k_128b", 256*1024, 140, 50, 128)
	measureScenario("n1000_all_findings_q50m", 50*1024*1024, 1000, 0, 0)
	measureScenario("n1000_50_50_q50m_128b", 50*1024*1024, 1000, 50, 128)
	measureScenario("n1000_all_failed_q50m_128b", 50*1024*1024, 1000, 100, 128)
	measureScenario("n1000_50_50_q256k_128b", 256*1024, 1000, 50, 128)
	measureScenario("n5000_50_50_q256k_128b", 256*1024, 5000, 50, 128)

	// Process restart persistence + idempotent replay + continued post-restart CRITICAL growth check:
	restartDB := filepath.Join(t.TempDir(), "status_restart.db")
	s1 := storage.NewSQLiteStorage(restartDB, "", 256*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	errPayload := fmt.Sprintf("%04096d", 0)
	for i := 1; i <= 40; i++ {
		if err := RecordDurableScanStatus(ctx, s1, &ScanResult{
			SourceEventID:  fmt.Sprintf("00000000-0000-4000-f000-%012d", i),
			TenantID:       "tenant-rst",
			TotalRules:     4,
			RulesEvaluated: 4,
			Status:         StatusFailed,
			Errors:         []string{errPayload},
		}); err != nil {
			t.Fatal(err)
		}
	}
	sumBeforeRestart, _ := s1.InspectLossSummary(ctx)
	if s1.HealthState() != "EMERGENCY" || sumBeforeRestart.EmergencySaturationWritesTotal == 0 {
		t.Fatalf("expected EMERGENCY before restart, got state=%s crit=%d", s1.HealthState(), sumBeforeRestart.EmergencySaturationWritesTotal)
	}
	_ = s1.Close()

	s2 := storage.NewSQLiteStorage(restartDB, "", 256*1024)
	spy := &statusAlertSpy{}
	s2.SetHealthNotifier(spy)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if spy.countState(health.StorageStateEmergency) != 1 || s2.HealthState() != health.StorageStateEmergency {
		t.Fatalf("expected startup EMERGENCY signal across restart, got state=%s signals=%d",
			s2.HealthState(), spy.countState(health.StorageStateEmergency))
	}

	// Idempotent replay of row #1 must NOT double-increment critical_emergency_writes_total.
	if err := RecordDurableScanStatus(ctx, s2, &ScanResult{
		SourceEventID:  fmt.Sprintf("00000000-0000-4000-f000-%012d", 1),
		TenantID:       "tenant-rst",
		TotalRules:     4,
		RulesEvaluated: 4,
		Status:         StatusFailed,
		Errors:         []string{errPayload},
	}); err != nil {
		t.Fatal(err)
	}
	sumAfterReplay, _ := s2.InspectLossSummary(ctx)
	if sumAfterReplay.EmergencySaturationWritesTotal != sumBeforeRestart.EmergencySaturationWritesTotal {
		t.Fatalf("expected idempotent replay to preserve critical_emergency_writes_total=%d, got %d",
			sumBeforeRestart.EmergencySaturationWritesTotal, sumAfterReplay.EmergencySaturationWritesTotal)
	}

	// New unique post-restart CRITICAL writes continue persisting & incrementing critical_emergency_writes_total.
	for i := 41; i <= 50; i++ {
		if err := RecordDurableScanStatus(ctx, s2, &ScanResult{
			SourceEventID:  fmt.Sprintf("00000000-0000-4000-f000-%012d", i),
			TenantID:       "tenant-rst",
			TotalRules:     4,
			RulesEvaluated: 4,
			Status:         StatusFailed,
			Errors:         []string{errPayload},
		}); err != nil {
			t.Fatal(err)
		}
	}
	var finalRows int64
	_ = s2.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM detection_scan_status`).Scan(&finalRows)
	sumAfterMore, _ := s2.InspectLossSummary(ctx)
	if finalRows != 50 || sumAfterMore.EmergencySaturationWritesTotal != sumBeforeRestart.EmergencySaturationWritesTotal+10 {
		t.Fatalf("expected 50 rows and +10 emergency writes across restart, got rows=%d crit=%d (was %d)",
			finalRows, sumAfterMore.EmergencySaturationWritesTotal, sumBeforeRestart.EmergencySaturationWritesTotal)
	}
}
