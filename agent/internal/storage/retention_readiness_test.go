package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func captureSQLiteTableDigest(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	ctx := context.Background()
	queries := map[string]string{
		"agent_state":                 `SELECT device_id || '|' || stream_generation_id || '|' || next_seq_no || '|' || dropped_total || '|' || critical_emergency_writes_total || '|' || evidence_loss_total || '|' || compacted_evidence_refs_total || '|' || evidence_refs_saturated || '|' || COALESCE(storage_pressure_state,'') FROM agent_state ORDER BY id`,
		"events":                      `SELECT event_id || '|' || device_id || '|' || stream_generation_id || '|' || seq_no || '|' || severity || '|' || state FROM events ORDER BY event_id`,
		"dead_letter_queue":           `SELECT event_id || '|' || device_id || '|' || stream_generation_id || '|' || seq_no || '|' || failure_type FROM dead_letter_queue ORDER BY event_id`,
		"detection_scan_status":       `SELECT status_id || '|' || tenant_id || '|' || COALESCE(device_id,'') || '|' || COALESCE(stream_generation_id,'') || '|' || COALESCE(source_seq_no,0) || '|' || scan_status || '|' || status_acked || '|' || COALESCE(transport_state,'') || '|' || partial_reasons || '|' || errors FROM detection_scan_status ORDER BY status_id`,
		"detection_sequence_states":   `SELECT device_id || '|' || stream_generation_id || '|' || seq_no || '|' || tenant_id || '|' || source_event_id || '|' || disposition || '|' || scan_status FROM detection_sequence_states ORDER BY device_id, stream_generation_id, seq_no`,
		"detection_sequence_gaps":     `SELECT device_id || '|' || stream_generation_id || '|' || seq_start || '|' || seq_end || '|' || disposition || '|' || gap_reason FROM detection_sequence_gaps ORDER BY device_id, stream_generation_id, seq_start`,
		"detection_status_watermarks": `SELECT device_id || '|' || stream_generation_id || '|' || contiguous_prefix_seq || '|' || scanned_total || '|' || pruned_unscanned_total || '|' || non_scannable_total FROM detection_status_watermarks ORDER BY device_id, stream_generation_id`,
		"finding_evidence_refs":       `SELECT finding_event_id || '|' || source_event_id || '|' || tenant_id || '|' || finding_severity || '|' || evidence_state || '|' || loss_reason FROM finding_evidence_refs ORDER BY finding_event_id, source_event_id`,
		"telemetry_loss_ranges":       `SELECT range_id || '|' || device_id || '|' || tenant_id || '|' || loss_kind || '|' || severity || '|' || seq_start || '|' || seq_end || '|' || event_count FROM telemetry_loss_ranges ORDER BY range_id`,
	}

	out := make(map[string]string, len(queries))
	for name, q := range queries {
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("snapshot query %s failed: %v", name, err)
		}
		var b strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatalf("snapshot scan %s failed: %v", name, err)
			}
			b.WriteString(line)
			b.WriteByte('\n')
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("snapshot rows err %s: %v", name, err)
		}
		rows.Close()
		out[name] = b.String()
	}
	return out
}

func TestSlice4C_RetentionReadiness_ZeroConfigDisabledAndReadOnlyNoMutation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_readiness_ro.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed clean, findings, partial, and failed scan statuses + one RemoveEvent unACKed status.
	evCleanAcked := makeValidCanonicalEvent(8101, "tenant-ops", "proc", "process", "INFO", nil)
	evCleanUnacked := makeValidCanonicalEvent(8102, "tenant-ops", "proc", "process", "INFO", nil)
	evFindingAcked := makeValidCanonicalEvent(8103, "tenant-ops", "fs", "filesystem", "CRITICAL", nil)
	evPartialAcked := makeValidCanonicalEvent(8104, "tenant-ops", "fs", "filesystem", "WARNING", nil)
	evFailedRemovedUnacked := makeValidCanonicalEvent(8105, "tenant-ops", "proc", "process", "CRITICAL", nil)

	for _, ev := range []*events.CanonicalEvent{evCleanAcked, evCleanUnacked, evFindingAcked, evPartialAcked, evFailedRemovedUnacked} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evCleanAcked, events.ScanStatusCompleteNoFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evCleanUnacked, events.ScanStatusCompleteNoFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evFindingAcked, events.ScanStatusCompleteWithFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:             events.ScanStatusPartialRuleTimeout,
		SourceEventID:      evPartialAcked.EventID,
		TenantID:           evPartialAcked.TenantID,
		DeviceID:           evPartialAcked.DeviceID,
		StreamGenerationID: evPartialAcked.StreamGenerationID,
		SeqNo:              evPartialAcked.SeqNo,
		TotalRules:         4,
		RulesEvaluated:     3,
		RulesTimedOut:      1,
		PartialReasons:     []string{"rule timeout note"},
		Errors:             []string{"rule Y1 timed out"},
		DurationMS:         205,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evFailedRemovedUnacked, events.ScanStatusFailed)); err != nil {
		t.Fatal(err)
	}

	// Explicit transport ACKs only for selected rows; RemoveEvent(evFailedRemovedUnacked) must NOT ACK status.
	for _, ev := range []*events.CanonicalEvent{evCleanAcked, evFindingAcked, evPartialAcked} {
		if err := s.AckScanStatus(ctx, deterministicScanStatusID(ev.TenantID, ev.EventID)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RemoveEvent(ctx, evFailedRemovedUnacked.EventID); err != nil {
		t.Fatal(err)
	}

	// Insert one unattributed legacy status row missing valid stream identity.
	orphanSrc := makeValidUUID(8199)
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, device_id, stream_generation_id, source_seq_no,
			scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms, status_acked, transport_state
		) VALUES (?, ?, 'tenant-ops', '', '', 0, 'FAILED', 2, 1, 0, 0, 0, '[]', '["orphan error"]', 5, 1, 'ACKED')
	`, deterministicScanStatusID("tenant-ops", orphanSrc), orphanSrc); err != nil {
		t.Fatal(err)
	}

	var preDataVersion int64
	if err := s.db.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&preDataVersion); err != nil {
		t.Fatal(err)
	}
	beforeSnapshot := captureSQLiteTableDigest(t, s.db)

	// 1. Live readiness report confirms zero-config disables compaction.
	liveSummary, err := s.InspectProtectedStatusRetention(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if liveSummary.PolicyConfigured || liveSummary.CompactionActive || liveSummary.LiveCompactionEligibleRows != 0 {
		t.Fatalf("live retention must stay disabled/0 eligible: %+v", liveSummary)
	}
	if liveSummary.TotalRows != 6 || liveSummary.AckedRows != 4 || liveSummary.UnackedRows != 2 || liveSummary.UnattributedStreamRows != 1 {
		t.Fatalf("unexpected live summary counts: %+v", liveSummary)
	}

	readiness, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if readiness.PolicyConfigured || readiness.LiveCompactionActive {
		t.Fatalf("expected PolicyConfigured=false and LiveCompactionActive=false, got %+v", readiness)
	}
	if readiness.SchemaReconciliation.CompactionSchemaPresent || !readiness.SchemaReconciliation.RequiresAdditiveOrRebuild {
		t.Fatalf("unexpected schema reconciliation metadata: %+v", readiness.SchemaReconciliation)
	}
	if !strings.Contains(readiness.SchemaReconciliation.PolicyRecommendation, "Option C") ||
		!strings.Contains(readiness.SchemaReconciliation.OptionDStatus, "superseded") ||
		!strings.Contains(readiness.SchemaReconciliation.Section142Status, "not owner approval") {
		t.Fatalf("policy reconciliation references missing/inaccurate: %+v", readiness.SchemaReconciliation)
	}
	if readiness.ScanStatuses.TotalRows != 6 ||
		readiness.ScanStatuses.TotalEstimatedBytes <= readiness.ScanStatuses.TotalPayloadBytes ||
		readiness.ScanStatuses.ByClass.CompleteNoFindings.Rows != 2 ||
		readiness.ScanStatuses.ByClass.CompleteWithFindings.Rows != 1 ||
		readiness.ScanStatuses.ByClass.Partial.Rows != 1 ||
		readiness.ScanStatuses.ByClass.Failed.Rows != 2 ||
		readiness.ScanStatuses.UnattributedStreamRows != 1 {
		t.Fatalf("unexpected ScanStatuses readiness breakdown: %+v", readiness.ScanStatuses)
	}

	// 2. Zero-config dry-run keeps compaction disabled and all 6 statuses retained.
	zeroPreview, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !zeroPreview.DryRunOnly || zeroPreview.DatabaseMutated || zeroPreview.PolicyConfigured || zeroPreview.CompactionEnabled ||
		zeroPreview.EligibleRows != 0 || zeroPreview.RetainedRows != 6 || zeroPreview.DisabledReason == "" {
		t.Fatalf("zero config dry-run must keep compaction disabled: %+v", zeroPreview)
	}

	// 3. Invalid negative/unknown candidate configs fail validation cleanly without DB writes.
	if _, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{RetentionOption: "OPTION_Z"}); err == nil {
		t.Fatal("expected invalid retention_option error")
	}
	if _, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{MaxProtectedStatusBytes: -1}); err == nil {
		t.Fatal("expected negative bound validation error")
	}

	// 4. Candidate Option C preview: window=2 protects the 2 newest attributed protected rows (seq=5 unACKed and seq=4 evPartialAcked),
	// so evCleanAcked (clean ACKed) + evFindingAcked (older ACKed protected) qualify; evCleanUnacked, evFailedRemovedUnacked, and orphan stay retained.
	previewOptC, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{
		RetentionOption:               RetentionOptionC,
		RecentProtectedStatusWindow:   2,
		MaxProtectedStatusBytes:       64 * 1024,
		MaxCompactedStatusRefs:        128,
		MaxPendingPrefixWindow:        64,
		MaxExceptionalSequenceRecords: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !previewOptC.DryRunOnly || previewOptC.DatabaseMutated || !previewOptC.CompactionEnabled ||
		previewOptC.EligibleCleanRows != 1 || previewOptC.EligibleProtectedRows != 1 || previewOptC.EligibleRows != 2 ||
		previewOptC.RetainedUnackedRows != 2 || previewOptC.RetainedMissingIdentityRows != 1 || previewOptC.RetainedWindowRows != 1 ||
		previewOptC.RetainedRows != 4 {
		t.Fatalf("unexpected Option C dry-run breakdown: %+v", previewOptC)
	}
	if !previewOptC.Invariants.NoUnackedMarkedCompactable || !previewOptC.Invariants.NoMissingIdentityCompacted ||
		!previewOptC.Invariants.ZeroConfigDisablesCompaction || !previewOptC.Invariants.ReadOnlyNoMutation {
		t.Fatalf("dry-run invariant check failed: %+v", previewOptC.Invariants)
	}

	// 5. Verify DB contents and PRAGMA data_version remained completely untouched.
	var postDataVersion int64
	if err := s.db.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&postDataVersion); err != nil {
		t.Fatal(err)
	}
	afterSnapshot := captureSQLiteTableDigest(t, s.db)
	if preDataVersion != postDataVersion || !reflect.DeepEqual(beforeSnapshot, afterSnapshot) {
		t.Fatalf("read-only inspection or dry-run mutated SQLite state: preVer=%d postVer=%d", preDataVersion, postDataVersion)
	}

	t.Logf("FIXTURE_MEASUREMENTS_RO: total_rows=%d payload_bytes=%d est_bytes=%d acked_bytes=%d unacked_bytes=%d clean_bytes=%d findings_bytes=%d partial_bytes=%d failed_bytes=%d optC_eligible=%d optC_eligible_bytes=%d optC_retained=%d optC_retained_bytes=%d",
		readiness.ScanStatuses.TotalRows,
		readiness.ScanStatuses.TotalPayloadBytes,
		readiness.ScanStatuses.TotalEstimatedBytes,
		readiness.ScanStatuses.AckedEstimatedBytes,
		readiness.ScanStatuses.UnackedEstimatedBytes,
		readiness.ScanStatuses.ByClass.CompleteNoFindings.EstimatedBytes,
		readiness.ScanStatuses.ByClass.CompleteWithFindings.EstimatedBytes,
		readiness.ScanStatuses.ByClass.Partial.EstimatedBytes,
		readiness.ScanStatuses.ByClass.Failed.EstimatedBytes,
		previewOptC.EligibleRows,
		previewOptC.EligibleEstimatedBytes,
		previewOptC.RetainedRows,
		previewOptC.RetainedEstimatedBytes,
	)
}

func TestSlice4C_RetentionReadiness_DeterminismAndRestartStability(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_restart_determinism.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	ev1 := makeValidCanonicalEvent(8201, "tenant-det", "proc", "process", "CRITICAL", nil) // stays PENDING_SCAN to hold W=0
	ev2 := makeValidCanonicalEvent(8202, "tenant-det", "fs", "filesystem", "INFO", nil)
	ev3 := makeValidCanonicalEvent(8203, "tenant-det", "proc", "process", "CRITICAL", nil)
	for _, ev := range []*events.CanonicalEvent{ev1, ev2, ev3} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, events.ScanStatusCompleteNoFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev3, events.ScanStatusFailed)); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID("tenant-det", ev2.EventID)); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID("tenant-det", ev3.EventID)); err != nil {
		t.Fatal(err)
	}

	// Add second stream generation + finding evidence ref.
	if _, _, err := s.ResetStreamGeneration(ctx, "det_restart_test"); err != nil {
		t.Fatal(err)
	}
	evGen2Src := makeValidCanonicalEvent(8204, "tenant-det", "proc", "process", "INFO", nil)
	if err := s.Store(ctx, evGen2Src); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, makeLedgerTestFinding(8205, "tenant-det", evGen2Src.EventID, "CRITICAL")); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evGen2Src, events.ScanStatusCompleteWithFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID("tenant-det", evGen2Src.EventID)); err != nil {
		t.Fatal(err)
	}

	candidate := ProtectedStatusRetentionConfig{
		RetentionOption:               RetentionOptionD,
		RecentProtectedStatusWindow:   1,
		MaxProtectedStatusBytes:       32 * 1024,
		MaxCompactedStatusRefs:        16,
		MaxPendingPrefixWindow:        16,
		MaxExceptionalSequenceRecords: 16,
		MaxErrorSignatureRollups:      16,
	}

	r1, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := s.PreviewRetentionCompaction(ctx, candidate)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := s.PreviewRetentionCompaction(ctx, candidate)
	if err != nil {
		t.Fatal(err)
	}
	jP1, _ := json.Marshal(p1)
	jP2, _ := json.Marshal(p2)
	if string(jP1) != string(jP2) {
		t.Fatalf("dry-run projection not deterministic across consecutive calls:\np1=%s\np2=%s", jP1, jP2)
	}
	jR1, _ := json.Marshal(r1)
	jR2, _ := json.Marshal(r2)
	if string(jR1) != string(jR2) {
		t.Fatalf("readiness report not deterministic across consecutive calls:\nr1=%s\nr2=%s", jR1, jR2)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen across restart and confirm identical readiness and dry-run projections (normalize ephemeral post-close WAL file bytes).
	s2 := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	rAfter, err := s2.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pAfter, err := s2.PreviewRetentionCompaction(ctx, candidate)
	if err != nil {
		t.Fatal(err)
	}

	normalizeEphemeralFootprint := func(r *RetentionReadinessReport) {
		r.ScanStatuses.Pressure.PhysicalDBBytes = 0
		r.ScanStatuses.Pressure.PhysicalWALBytes = 0
		r.ScanStatuses.Pressure.PhysicalSHMBytes = 0
		r.ScanStatuses.Pressure.PhysicalTotalBytes = 0
		r.ScanStatuses.Pressure.LogicalUsedBytes = 0
		r.ScanStatuses.Pressure.FreelistBytes = 0
	}
	r1Copy := *r1
	rAfterCopy := *rAfter
	normalizeEphemeralFootprint(&r1Copy)
	normalizeEphemeralFootprint(&rAfterCopy)
	if !reflect.DeepEqual(&r1Copy, &rAfterCopy) {
		t.Fatalf("readiness changed across restart/reopen:\nbefore=%+v\nafter=%+v", r1Copy, rAfterCopy)
	}

	p1Copy := *p1
	pAfterCopy := *pAfter
	if !reflect.DeepEqual(&p1Copy, &pAfterCopy) {
		t.Fatalf("dry-run preview changed across restart/reopen:\nbefore=%+v\nafter=%+v", p1Copy, pAfterCopy)
	}
}

func TestSlice4C_RetentionReadiness_TenantAndStreamGenerationIsolation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_isolation.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Generation 1: 3 ACKed FAILED rows for tenant-alpha, 1 ACKed FAILED row for tenant-beta.
	for i := 1; i <= 3; i++ {
		ev := makeValidCanonicalEvent(8300+i, "tenant-alpha", "proc", "process", "CRITICAL", nil)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev, events.ScanStatusFailed)); err != nil {
			t.Fatal(err)
		}
		if err := s.AckScanStatus(ctx, deterministicScanStatusID(ev.TenantID, ev.EventID)); err != nil {
			t.Fatal(err)
		}
	}
	evBeta := makeValidCanonicalEvent(8310, "tenant-beta", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evBeta); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evBeta, events.ScanStatusFailed)); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID(evBeta.TenantID, evBeta.EventID)); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, makeLedgerTestFinding(8311, "tenant-beta", evBeta.EventID, "CRITICAL")); err != nil {
		t.Fatal(err)
	}

	// Generation 2: 1 ACKed FAILED row for tenant-alpha (new generation starts again at seq 1).
	if _, _, err := s.ResetStreamGeneration(ctx, "tenant_stream_isolation_test"); err != nil {
		t.Fatal(err)
	}
	evAlphaGen2 := makeValidCanonicalEvent(8320, "tenant-alpha", "proc", "process", "CRITICAL", nil)
	if err := s.Store(ctx, evAlphaGen2); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(evAlphaGen2, events.ScanStatusFailed)); err != nil {
		t.Fatal(err)
	}
	if err := s.AckScanStatus(ctx, deterministicScanStatusID(evAlphaGen2.TenantID, evAlphaGen2.EventID)); err != nil {
		t.Fatal(err)
	}

	// Candidate window=1 applies per (tenant_id, device_id, stream_generation_id):
	// - (tenant-alpha, dev, gen1): 3 rows -> 1 in window, 2 eligible
	// - (tenant-alpha, dev, gen2): 1 row  -> 1 in window, 0 eligible
	// - (tenant-beta, dev, gen1):  1 row  -> 1 in window, 0 eligible
	cfg := ProtectedStatusRetentionConfig{
		RetentionOption:             RetentionOptionC,
		RecentProtectedStatusWindow: 1,
		MaxProtectedStatusBytes:     64 * 1024,
		MaxCompactedStatusRefs:      64,
	}

	alphaReadiness, err := s.InspectRetentionReadinessForTenant(ctx, "tenant-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if alphaReadiness.ScanStatuses.TotalRows != 4 || alphaReadiness.FindingEvidence.TotalRefs != 0 {
		t.Fatalf("tenant-alpha readiness leaked beta rows or evidence refs: %+v", alphaReadiness)
	}

	betaReadiness, err := s.InspectRetentionReadinessForTenant(ctx, "tenant-beta")
	if err != nil {
		t.Fatal(err)
	}
	if betaReadiness.ScanStatuses.TotalRows != 1 || betaReadiness.FindingEvidence.ActiveRefs != 1 {
		t.Fatalf("tenant-beta readiness mismatch: %+v", betaReadiness)
	}

	alphaPreview, err := s.PreviewRetentionCompactionForTenant(ctx, "tenant-alpha", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if alphaPreview.EligibleProtectedRows != 2 || alphaPreview.RetainedWindowRows != 2 || len(alphaPreview.StreamProjections) != 2 {
		t.Fatalf("tenant-alpha generation boundary window failed: %+v", alphaPreview)
	}

	betaPreview, err := s.PreviewRetentionCompactionForTenant(ctx, "tenant-beta", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if betaPreview.EligibleRows != 0 || betaPreview.RetainedWindowRows != 1 || betaPreview.EvidenceProjection.ActiveRefsPreserved != 1 {
		t.Fatalf("tenant-beta was displaced by tenant-alpha rows: %+v", betaPreview)
	}
}

func TestSlice4C_RetentionReadiness_MissingAckNeverEligible_EvenUnderCapPressure(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_missing_ack.db")
	s := NewSQLiteStorage(dbPath, "", 64*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var evs []*events.CanonicalEvent
	largeErr := strings.Repeat("fatal-rule-error-", 120) // ~2 KiB each
	for i := 1; i <= 5; i++ {
		ev := makeValidCanonicalEvent(8400+i, "tenant-ack", "proc", "process", "CRITICAL", nil)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
			Status:             events.ScanStatusFailed,
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			TotalRules:         4,
			RulesEvaluated:     1,
			Errors:             []string{largeErr},
			DurationMS:         8,
		}); err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}

	// HTTP 202 RemoveEvent on all source events MUST NOT make scan statuses ACKed or compactable.
	for _, ev := range evs {
		if err := s.RemoveEvent(ctx, ev.EventID); err != nil {
			t.Fatal(err)
		}
	}

	tightCapCfg := ProtectedStatusRetentionConfig{
		RetentionOption:             RetentionOptionC,
		RecentProtectedStatusWindow: 1,
		MaxProtectedStatusBytes:     1024, // far below ~10 KiB unACKed protected statuses
		MaxCompactedStatusRefs:      64,
	}
	beforeAckPreview, err := s.PreviewRetentionCompaction(ctx, tightCapCfg)
	if err != nil {
		t.Fatal(err)
	}
	if beforeAckPreview.EligibleRows != 0 ||
		beforeAckPreview.RetainedUnackedRows != 5 ||
		!beforeAckPreview.ProtectedStatusSaturated ||
		beforeAckPreview.ProtectedStatusOverageBytes <= 0 ||
		!beforeAckPreview.Invariants.NoUnackedMarkedCompactable {
		t.Fatalf("missing ACKs must keep all 5 unACKed statuses retained while reporting saturation: %+v", beforeAckPreview)
	}

	// Explicitly ACK oldest 3 scan statuses via durable receipt; newest 2 remain unACKed.
	for i := 0; i < 3; i++ {
		if err := s.AckScanStatus(ctx, deterministicScanStatusID(evs[i].TenantID, evs[i].EventID)); err != nil {
			t.Fatal(err)
		}
	}
	afterAckPreview, err := s.PreviewRetentionCompaction(ctx, tightCapCfg)
	if err != nil {
		t.Fatal(err)
	}
	if afterAckPreview.EligibleProtectedRows != 3 ||
		afterAckPreview.RetainedUnackedRows != 2 ||
		afterAckPreview.RetainedProtectedUnackedRows != 2 ||
		!afterAckPreview.ProtectedStatusSaturated {
		t.Fatalf("unexpected eligibility after explicit ACK of 3 oldest rows: %+v", afterAckPreview)
	}
}

func TestSlice4C_RetentionReadiness_GapsAndPendingStatesNeverCrossed_AndBoundsCheck(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_gaps_bounds.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Stream 1: seq 1 PENDING_SCAN blocks watermark at W=0; seq 2..3 SCANNED + ACKed; seq 4 PRUNED_UNSCANNED; seq 5 NON_SCANNABLE.
	ev1 := makeValidCanonicalEvent(8501, "tenant-seq", "proc", "process", "CRITICAL", nil)
	ev2 := makeValidCanonicalEvent(8502, "tenant-seq", "fs", "filesystem", "INFO", nil)
	ev3 := makeValidCanonicalEvent(8503, "tenant-seq", "fs", "filesystem", "INFO", nil)
	ev4 := makeValidCanonicalEvent(8504, "tenant-seq", "fs", "filesystem", "DEBUG", nil)
	ev5 := makeLedgerTestScanStatusEvent(8505, "tenant-seq", ev2.EventID)
	for _, ev := range []*events.CanonicalEvent{ev1, ev2, ev3, ev4, ev5} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	for _, ev := range []*events.CanonicalEvent{ev2, ev3} {
		if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev, events.ScanStatusCompleteNoFindings)); err != nil {
			t.Fatal(err)
		}
		if err := s.AckScanStatus(ctx, deterministicScanStatusID(ev.TenantID, ev.EventID)); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	if _, err := s.pruneQuotaBatchLocked(ctx, "DEBUG", 5); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	// Seed an explicit legacy gap + LEGACY_UNRESOLVED + implicit hole stream on a legacy stream generation.
	legacyGen := makeValidUUID(8590)
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO detection_status_watermarks (device_id, stream_generation_id, contiguous_prefix_seq, scanned_total, pruned_unscanned_total, non_scannable_total)
		VALUES ('dev-legacy-gap', ?, 0, 0, 0, 0);
		INSERT INTO detection_sequence_gaps (device_id, stream_generation_id, seq_start, seq_end, disposition, gap_reason)
		VALUES ('dev-legacy-gap', ?, 1, 3, 'LEGACY_UNRESOLVED', 'migration_missing_historical_sequence');
		INSERT INTO detection_sequence_states (device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status)
		VALUES
			('dev-legacy-gap', ?, 4, 'tenant-seq', '', 'LEGACY_UNRESOLVED', ''),
			('dev-legacy-gap', ?, 7, 'tenant-seq', ?, 'SCANNED', 'COMPLETE_NO_FINDINGS');
	`, legacyGen, legacyGen, legacyGen, legacyGen, makeValidUUID(8597)); err != nil {
		t.Fatal(err)
	}

	readiness, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sl := readiness.SequenceLedger
	if sl.BoundsConfigured || sl.PartialBoundsConfigured {
		t.Fatalf("expected live bounds unconfigured, got %+v", sl)
	}
	// Stream 1 (5 rows above W=0) + legacy stream (2 rows above W=0) = 7 rows above watermark.
	if sl.RowsAboveWatermark != 7 || sl.PendingScanRows != 1 || sl.ScannedRows != 3 ||
		sl.PrunedUnscannedRows != 1 || sl.NonScannableRows != 1 || sl.LegacyUnresolvedRows != 1 || sl.TerminalRows != 5 {
		t.Fatalf("unexpected sequence ledger disposition counts: %+v", sl)
	}
	// Explicit gap [1..3] (span 3) + implicit gap [5..6] (span 2) on dev-legacy-gap.
	if sl.UnresolvedGapCount != 1 || sl.UnresolvedGapSequences != 3 ||
		sl.ImplicitGapCount != 1 || sl.ImplicitGapSequences != 2 || !sl.Blocked {
		t.Fatalf("unexpected gap counts/spans: %+v", sl)
	}

	// Candidate with small MaxCompactedStatusRefs=1, MaxPendingPrefixWindow=3, MaxExceptionalSequenceRecords=2:
	// - Ev2 & ev3 are clean ACKed above W=0: ev2 gets the 1 tombstone slot, ev3 is blocked by tombstone cap!
	// - Watermarks NEVER cross seq=1 PENDING_SCAN or gap [1..3] (ProjectedContiguousPrefixSeq stays 0).
	// - Pending prefix window and exceptional sequence bounds report exceeded cleanly.
	boundedPreview, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{
		RetentionOption:               RetentionOptionC,
		RecentProtectedStatusWindow:   1,
		MaxProtectedStatusBytes:       64 * 1024,
		MaxCompactedStatusRefs:        1,
		MaxPendingPrefixWindow:        3,
		MaxExceptionalSequenceRecords: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !boundedPreview.TombstonesSaturated || boundedPreview.OutOfPrefixTombstonesRequired != 2 ||
		boundedPreview.EligibleRows != 1 || boundedPreview.RetainedTombstoneCapBlockedRows != 1 {
		t.Fatalf("expected tombstone cap saturation with 1 eligible and 1 blocked, got %+v", boundedPreview)
	}
	if !boundedPreview.SequenceProjection.BoundsConfigured ||
		!boundedPreview.SequenceProjection.PendingPrefixBoundsExceeded ||
		!boundedPreview.SequenceProjection.ExceptionalBoundsExceeded ||
		!boundedPreview.SequenceProjection.BoundsWouldBeExceeded {
		t.Fatalf("expected sequence ledger bounds exceeded reporting, got %+v", boundedPreview.SequenceProjection)
	}
	if !boundedPreview.Invariants.NoWatermarkCrossedGapsOrPend {
		t.Fatalf("watermark crossed pending/gap state: %+v", boundedPreview.StreamProjections)
	}
	for _, sp := range boundedPreview.StreamProjections {
		if sp.ProjectedContiguousPrefixSeq != 0 || sp.CurrentContiguousPrefixSeq != 0 {
			t.Fatalf("stream watermark improperly advanced past blocker/gap: %+v", sp)
		}
	}

	t.Logf("FIXTURE_MEASUREMENTS_SEQ: rows_above_w=%d pending=%d scanned=%d pruned=%d non_scan=%d legacy=%d terminal=%d gap_cnt=%d gap_seqs=%d impl_gap_cnt=%d impl_gap_seqs=%d max_stream_rows=%d",
		sl.RowsAboveWatermark, sl.PendingScanRows, sl.ScannedRows, sl.PrunedUnscannedRows, sl.NonScannableRows,
		sl.LegacyUnresolvedRows, sl.TerminalRows, sl.UnresolvedGapCount, sl.UnresolvedGapSequences,
		sl.ImplicitGapCount, sl.ImplicitGapSequences, sl.MaxStreamRowsAboveWatermark,
	)
}

func TestSlice4C_RetentionReadiness_FindingEvidenceSaturationAndPrunedSource(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_evidence_sat.db")
	s := NewSQLiteStorage(dbPath, "", 384*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Create an ACTIVE finding-evidence ref (source remains pending in events).
	activeSrc := makeValidCanonicalEvent(8601, "tenant-ev", "proc", "process", "CRITICAL", nil)
	activeFind := makeLedgerTestFinding(8602, "tenant-ev", activeSrc.EventID, "CRITICAL")
	if err := s.Store(ctx, activeSrc); err != nil {
		t.Fatal(err)
	}
	if err := s.Store(ctx, activeFind); err != nil {
		t.Fatal(err)
	}

	// 2. Create a finding whose source event was quota-pruned -> PRUNED_UNEXPORTED, plus one whose finding was also ACKed -> ACKED_AFTER_EVIDENCE_LOSS (still pruned source),
	// plus one SOURCE_IN_DLQ -> RemoveEvent -> ACKED_AFTER_EVIDENCE_LOSS (NOT pruned source).
	prunedSrc := makeValidCanonicalEvent(8603, "tenant-ev", "fs", "filesystem", "DEBUG", nil)
	prunedFind := makeLedgerTestFinding(8604, "tenant-ev", prunedSrc.EventID, "CRITICAL")
	prunedThenAckedSrc := makeValidCanonicalEvent(8605, "tenant-ev", "fs", "filesystem", "DEBUG", nil)
	prunedThenAckedFind := makeLedgerTestFinding(8606, "tenant-ev", prunedThenAckedSrc.EventID, "CRITICAL")
	dlqSrc := makeValidCanonicalEvent(8607, "tenant-ev", "proc", "process", "CRITICAL", nil)
	dlqFind := makeLedgerTestFinding(8608, "tenant-ev", dlqSrc.EventID, "CRITICAL")

	for _, ev := range []*events.CanonicalEvent{prunedSrc, prunedFind, prunedThenAckedSrc, prunedThenAckedFind, dlqSrc, dlqFind} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	prunedN, err := s.pruneQuotaBatchLocked(ctx, "DEBUG", 10)
	s.mu.Unlock()
	if err != nil || prunedN != 2 {
		t.Fatalf("expected 2 DEBUG sources pruned, got n=%d err=%v", prunedN, err)
	}
	if err := s.RemoveEvent(ctx, prunedThenAckedFind.EventID); err != nil {
		t.Fatal(err)
	}
	if err := s.MoveToDLQ(ctx, dlqSrc, "http_400", "bad payload"); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveEvent(ctx, dlqFind.EventID); err != nil {
		t.Fatal(err)
	}

	// Verify both PRUNED_UNEXPORTED and source-pruned ACKED_AFTER_EVIDENCE_LOSS are reported BEFORE terminal compaction
	// (while DLQ-only ACKED_AFTER_EVIDENCE_LOSS is excluded from pruned-source counts).
	preSatReadiness, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if preSatReadiness.FindingEvidence.FindingsWithPrunedSourceCount != 2 ||
		preSatReadiness.FindingEvidence.DistinctFindingsWithPrunedSource != 2 ||
		preSatReadiness.FindingEvidence.ActiveRefs != 1 {
		t.Fatalf("expected 2 pruned-source findings and 1 ACTIVE ref before terminal saturation, got %+v", preSatReadiness.FindingEvidence)
	}

	// 3. Saturate terminal finding_evidence_refs above 256 cap (insert 262 SOURCE_IN_DLQ terminal rows, then trigger compaction via Store finding).
	for i := 1; i <= 262; i++ {
		if _, err := s.db.ExecContext(ctx, `
			INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
			VALUES (?, ?, 'tenant-ev', 'CRITICAL', 'SOURCE_IN_DLQ', 'source_in_dlq')
		`, makeValidUUID(87000+i), makeValidUUID(88000+i)); err != nil {
			t.Fatal(err)
		}
	}
	satFind := makeLedgerTestFinding(8699, "tenant-ev", activeSrc.EventID, "CRITICAL")
	if err := s.Store(ctx, satFind); err != nil {
		t.Fatal(err)
	}

	// 4. Push protected scan-status capacity into EMERGENCY saturation over the 384 KiB quota.
	largeErr := strings.Repeat("emergency-diagnostic-", 180)
	for i := 1; i <= 110; i++ {
		stEv := makeValidCanonicalEvent(89000+i, "tenant-ev", "proc", "process", "CRITICAL", nil)
		if err := s.Store(ctx, stEv); err != nil {
			t.Fatal(err)
		}
		if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
			Status:             events.ScanStatusFailed,
			SourceEventID:      stEv.EventID,
			TenantID:           stEv.TenantID,
			DeviceID:           stEv.DeviceID,
			StreamGenerationID: stEv.StreamGenerationID,
			SeqNo:              stEv.SeqNo,
			TotalRules:         4,
			RulesEvaluated:     1,
			Errors:             []string{largeErr},
			DurationMS:         5,
		}); err != nil {
			t.Fatal(err)
		}
	}

	readiness, err := s.InspectRetentionReadiness(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fe := readiness.FindingEvidence
	if fe.ActiveRefs != 2 || fe.ActiveEstimatedBytes <= 0 || fe.ActiveRefsBounded {
		t.Fatalf("unexpected ACTIVE finding evidence stats: %+v", fe)
	}
	if fe.CompactableTerminalPoolRefs != maxEvidenceLossRefRows || !fe.EvidenceRefsSaturated ||
		!fe.TerminalPoolAtOrAboveCap || fe.CompactedEvidenceRefsTotal == 0 {
		t.Fatalf("expected saturated terminal ref cap=256 and compacted_total>0, got %+v", fe)
	}
	// Highest-priority PRUNED_UNEXPORTED ref survives compaction ahead of ACKED_AFTER_EVIDENCE_LOSS.
	if fe.FindingsWithPrunedSourceCount != 1 || fe.DistinctFindingsWithPrunedSource != 1 {
		t.Fatalf("expected surviving PRUNED_UNEXPORTED finding ref=1 after terminal saturation, got %+v", fe)
	}

	p := readiness.ScanStatuses.Pressure
	if p.StoragePressureState != "EMERGENCY" || p.CriticalEmergencyWritesTotal == 0 || !p.Saturated || !p.ProtectedBytesOverQuota {
		t.Fatalf("expected protected capacity pressure saturation and EMERGENCY state, got %+v", p)
	}

	preview, err := s.PreviewRetentionCompaction(ctx, ProtectedStatusRetentionConfig{
		RetentionOption:             RetentionOptionD,
		RecentProtectedStatusWindow: 2,
		MaxProtectedStatusBytes:     4096,
		MaxCompactedStatusRefs:      100,
		MaxErrorSignatureRollups:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if preview.EvidenceProjection.ActiveRefsPreserved != 2 || !preview.Invariants.ActiveEvidenceRefsPreserved || !preview.ProtectedStatusSaturated {
		t.Fatalf("expected ACTIVE evidence refs preserved and protected saturation reported, got %+v", preview)
	}

	t.Logf("FIXTURE_MEASUREMENTS_EV: active_refs=%d active_bytes=%d terminal_refs=%d terminal_bytes=%d pool_refs=%d compacted_total=%d pruned_source_findings=%d pressure_state=%s emergency_writes=%d prot_bytes=%d quota_bytes=%d phys_total=%d",
		fe.ActiveRefs, fe.ActiveEstimatedBytes, fe.TerminalRefs, fe.TerminalEstimatedBytes, fe.CompactableTerminalPoolRefs,
		fe.CompactedEvidenceRefsTotal, fe.DistinctFindingsWithPrunedSource, p.StoragePressureState, p.CriticalEmergencyWritesTotal,
		p.ProtectedEstimatedBytes, p.QuotaBytes, p.PhysicalTotalBytes,
	)
}

func TestSlice4C_RetentionReadiness_ConcurrentReadSafetyUnderRace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_race.db")
	s := NewSQLiteStorage(dbPath, "", 20*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for i := 1; i <= 8; i++ {
		ev := makeValidCanonicalEvent(8700+i, "tenant-race", "proc", "process", "CRITICAL", nil)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev, events.ScanStatusFailed)); err != nil {
			t.Fatal(err)
		}
	}

	candidate := ProtectedStatusRetentionConfig{
		RetentionOption:             RetentionOptionC,
		RecentProtectedStatusWindow: 2,
		MaxProtectedStatusBytes:     32 * 1024,
		MaxCompactedStatusRefs:      64,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 6; i++ {
				if _, err := s.InspectRetentionReadiness(ctx); err != nil {
					errCh <- err
					return
				}
				if _, err := s.InspectProtectedStatusRetention(ctx); err != nil {
					errCh <- err
					return
				}
				if _, err := s.PreviewRetentionCompaction(ctx, candidate); err != nil {
					errCh <- err
					return
				}
				id := deterministicScanStatusID("tenant-race", makeValidUUID(8701+((g*6+i)%8)))
				_ = s.AckScanStatus(ctx, id)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent readiness/preview error: %v", err)
	}
}

func TestSlice4C_RetentionReadiness_ContextAwareLockAndCancellation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "slice4c_lock_ctx.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	ev1 := makeValidCanonicalEvent(8801, "tenant-lock", "proc", "process", "INFO", nil)
	ev2 := makeValidCanonicalEvent(8802, "tenant-lock", "fs", "filesystem", "CRITICAL", nil)
	for _, ev := range []*events.CanonicalEvent{ev1, ev2} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev1, events.ScanStatusCompleteNoFindings)); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, scanStatusRecordForEvent(ev2, events.ScanStatusCompleteWithFindings)); err != nil {
		t.Fatal(err)
	}

	beforeDigest := captureSQLiteTableDigest(t, s.db)

	// 1. Pre-canceled context returns promptly with context.Canceled and performs zero SQL work.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := s.InspectRetentionReadiness(canceledCtx); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("expected context.Canceled for pre-canceled context, got %v", err)
	}

	// 2. Holding s.mu blocks inspection ONLY until context deadline; no background goroutine retains lock wait.
	s.mu.Lock()
	timeoutCtx, cancelTO := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelTO()
	start := time.Now()
	errCh := make(chan error, 1)
	go func() {
		_, inspErr := s.InspectRetentionReadiness(timeoutCtx)
		errCh <- inspErr
	}()

	var waitErr error
	select {
	case waitErr = <-errCh:
	case <-time.After(time.Second):
		s.mu.Unlock()
		t.Fatal("InspectRetentionReadiness ignored context deadline while s.mu was held")
	}
	elapsed := time.Since(start)
	if waitErr == nil || !strings.Contains(waitErr.Error(), context.DeadlineExceeded.Error()) {
		s.mu.Unlock()
		t.Fatalf("expected context.DeadlineExceeded under s.mu contention, got %v", waitErr)
	}
	if elapsed > 500*time.Millisecond {
		s.mu.Unlock()
		t.Fatalf("InspectRetentionReadiness blocked excessively (%v) past 40ms deadline", elapsed)
	}
	s.mu.Unlock()

	// Immediately verify TryLock succeeds cleanly and subsequent healthy inspection recovers full counts.
	if !s.mu.TryLock() {
		t.Fatal("expected s.mu to remain uncontended after timed-out readiness call returned")
	}
	s.mu.Unlock()

	rep, err := s.InspectRetentionReadiness(context.Background())
	if err != nil {
		t.Fatalf("expected subsequent healthy InspectRetentionReadiness to succeed, got %v", err)
	}
	if rep.ScanStatuses.TotalRows != 2 || rep.ScanStatuses.ByClass.ProtectedTotal.Rows != 1 {
		t.Fatalf("unexpected readiness report after contention recovery: %+v", rep.ScanStatuses)
	}
	afterDigest := captureSQLiteTableDigest(t, s.db)
	if !reflect.DeepEqual(beforeDigest, afterDigest) {
		t.Fatalf("readiness inspection/timeout modified SQLite rows")
	}

	// 3. Closed storage fails safely without panic.
	if err := s.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}
	if _, err := s.InspectRetentionReadiness(context.Background()); err == nil {
		t.Fatal("expected error from InspectRetentionReadiness on closed storage")
	}

	// 4. Nil storage receiver fails safely without panic.
	var nilStorage *SQLiteStorage
	if _, err := nilStorage.InspectRetentionReadiness(context.Background()); err == nil {
		t.Fatal("expected error from nil *SQLiteStorage.InspectRetentionReadiness")
	}
}
