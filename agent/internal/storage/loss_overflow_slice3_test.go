package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
)

func sumLossLedger(s *LossSummary) int64 {
	var total int64
	for _, r := range s.Ranges {
		total += r.EventCount
	}
	for _, r := range s.AttributionRollups {
		total += r.EventCount
	}
	for _, o := range s.UnattributedOverflow {
		total += o.EventCount
	}
	return total
}

func sumAgentStateLossCounters(s *LossSummary) int64 {
	return s.DroppedTotal +
		s.RejectedBeforeCommitTotal +
		s.ExternalQueueDroppedTotal +
		s.CollectorThrottledTotal +
		s.SaturatedOverflowTotal
}

func TestSlice3_Schema_CHECKConstraintsOnAllLossTables(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_checks.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	checks := map[string][]string{
		"telemetry_loss_ranges": {
			"CHECK (device_id != '')",
			canonicalLossKindCheckSQL,
			canonicalLossSeverityCheckSQL,
			"seq_end >= seq_start",
			"json_type(related_finding_ids) = 'array'",
			"finding_ids_truncated IN (0, 1)",
			"saturated_overflow IN (0, 1)",
		},
		"telemetry_loss_attribution_rollups": {
			"CHECK (device_id != '')",
			canonicalLossKindCheckSQL,
			canonicalLossSeverityCheckSQL,
			"PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)",
			"finding_ids_truncated IN (0, 1)",
		},
		"telemetry_loss_unattributed_overflow": {
			"device_bucket IN ('ACTIVE_DEVICE', '__GLOBAL_DEVICE_OVERFLOW__')",
			canonicalLossKindCheckSQL,
			canonicalLossSeverityCheckSQL,
			"device_attribution_lost",
			"PRIMARY KEY (device_bucket, loss_kind, severity)",
		},
		"external_loss_sidecar_state": {
			"id = 1",
			"last_applied_batch_seq >= 0",
			"last_applied_payload_sha256",
		},
	}

	for tbl, reqs := range checks {
		var ddl string
		if err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name = ?`, tbl).Scan(&ddl); err != nil {
			t.Fatalf("read sqlite_master for %s: %v", tbl, err)
		}
		for _, want := range reqs {
			if !strings.Contains(ddl, want) {
				t.Fatalf("table %s missing expected constraint %q in DDL:\n%s", tbl, want, ddl)
			}
		}
	}
}

func TestSlice3_Schema_RejectsInvalidSQLWrites(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bad_sql.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	badQueries := []string{
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason) VALUES ('', 't', 's', 'QUOTA_PRUNED', 'INFO', 1, 1, 1, 'e1', 'r')`,
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason) VALUES ('d', 't', 's', 'UNLISTED', 'INFO', 1, 1, 1, 'e1', 'r')`,
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason) VALUES ('d', 't', 's', 'QUOTA_PRUNED', 'TRACE', 1, 1, 1, 'e1', 'r')`,
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason) VALUES ('d', 't', 's', 'QUOTA_PRUNED', 'INFO', 5, 3, 1, 'e1', 'r')`,
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, related_finding_ids) VALUES ('d', 't', 's', 'QUOTA_PRUNED', 'INFO', 1, 2, 1, 'e1', 'r', '{"bad":1}')`,
		`INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, related_finding_ids) VALUES ('d', 't', 's', 'QUOTA_PRUNED', 'INFO', 1, 2, 1, 'e1', 'r', 'not-json')`,
		`INSERT INTO telemetry_loss_attribution_rollups (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, finding_ids_truncated) VALUES ('d', 't', 's', 'QUOTA_PRUNED', 'INFO', 1, 1, 1, 'e1', 'r', 2)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('THIRD_BUCKET', 'QUOTA_PRUNED', 'INFO', 'd3', 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('__GLOBAL_DEVICE_OVERFLOW__', 'QUOTA_PRUNED', 'INFO', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1, 0)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', 'dev-1', 1, 0)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', 'dev-1', -2, 1)`,
	}

	for i, q := range badQueries {
		if _, err := s.db.ExecContext(ctx, q); err == nil {
			t.Fatalf("expected SQLite CHECK violation for invalid query #%d: %s", i, q)
		}
	}
}

func TestSlice3_Schema_Maximum98RowsOverflowLedger(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_max98.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	kinds := []string{
		LossKindQuotaPruned, LossKindQuotaPrunedEvidence, LossKindQuotaPrunedFinding,
		LossKindRejectedBeforeCommit, LossKindExternalQueueDrop, LossKindCollectorThrottled,
		LossKindSaturatedOverflow,
	}
	sevs := []string{
		LossSeverityDebug, LossSeverityInfo, LossSeverityWarning,
		LossSeverityCritical, LossSeverityFatal, LossSeverityMixed, LossSeverityUnknown,
	}

	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	for _, k := range kinds {
		for _, sv := range sevs {
			if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, s.deviceID, k, sv, 2, 1, nil, false, ""); err != nil {
				s.mu.Unlock()
				t.Fatalf("active bucket (%s,%s): %v", k, sv, err)
			}
			if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, "foreign-device", k, sv, 3, 1, nil, false, ""); err != nil {
				s.mu.Unlock()
				t.Fatalf("global bucket (%s,%s): %v", k, sv, err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.UnattributedOverflow) != 98 {
		t.Fatalf("expected 98 max overflow rows (2*7*7), got %d", len(sum.UnattributedOverflow))
	}

	// Extra upserts for different foreign devices or extra streams fold in-place, staying <= 98 rows.
	s.mu.Lock()
	tx2, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	for _, k := range kinds {
		for _, sv := range sevs {
			if _, _, err := upsertOverflowBucketTx(ctx, tx2, s.deviceID, "yet-another-device", k, sv, 5, 1, nil, false, ""); err != nil {
				s.mu.Unlock()
				t.Fatal(err)
			}
		}
	}
	if err := tx2.Commit(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	sum2, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum2.UnattributedOverflow) != 98 {
		t.Fatalf("expected row count to remain strictly 98 after additional device folds, got %d", len(sum2.UnattributedOverflow))
	}
}

func TestSlice3_Schema_UpsertSaturatedOverflowNeverExceeds98Rows(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_saturate98.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	kinds := []string{
		LossKindExternalQueueDrop, LossKindCollectorThrottled,
		LossKindRejectedBeforeCommit, LossKindSaturatedOverflow, "UNLISTED_KIND",
	}
	sevs := []string{"DEBUG", "INFO", "WARNING", "CRITICAL", "FATAL", "MIXED", "BAD_SEV"}

	var recs []interfaces.ExternalLossRecord
	for i := 0; i < 700; i++ {
		dev := s.deviceID
		if i%3 != 0 {
			dev = fmt.Sprintf("hist-dev-%02d", i%17)
		}
		var evID string
		if i%2 == 0 {
			evID = fmt.Sprintf("fnd-%03d", i%30)
		}
		recs = append(recs, interfaces.ExternalLossRecord{
			DeviceID:   dev,
			TenantID:   fmt.Sprintf("tenant-%03d", i%25),
			Source:     fmt.Sprintf("src-%03d", i),
			LossKind:   kinds[i%len(kinds)],
			Severity:   sevs[i%len(sevs)],
			LossReason: "saturate",
			Count:      1,
			EventID:    evID,
		})
	}
	if err := s.RecordExternalLossBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Ranges) > maxLossRangeRows || len(sum.AttributionRollups) > maxAttributionRollupRows || len(sum.UnattributedOverflow) > 98 {
		t.Fatalf("table cap violation: ranges=%d rollups=%d overflow=%d",
			len(sum.Ranges), len(sum.AttributionRollups), len(sum.UnattributedOverflow))
	}
	if got := sumLossLedger(sum); got != 700 || sumAgentStateLossCounters(sum) != 700 {
		t.Fatalf("expected 700 conserved events, got ledger=%d state=%d", got, sumAgentStateLossCounters(sum))
	}
}

func TestSlice3_Schema_MultiDeviceSaturatedRollupsConserveExactCounts(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_conserve.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for i := 0; i < 650; i++ {
		if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
			{
				DeviceID: s.deviceID,
				TenantID: fmt.Sprintf("t-%03d", i%10),
				Source:   fmt.Sprintf("src-%03d", i),
				LossKind: LossKindCollectorThrottled,
				Severity: "WARNING",
				Count:    2,
			},
			{
				DeviceID: fmt.Sprintf("foreign-dev-%d", i%5),
				TenantID: "t-ext",
				Source:   fmt.Sprintf("src-ext-%03d", i),
				LossKind: "BOGUS",
				Severity: "BOGUS_SEV",
				Count:    3,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := int64(650 * 5)
	if gotLedger, gotState := sumLossLedger(sum), sumAgentStateLossCounters(sum); gotLedger != want || gotState != want {
		t.Fatalf("expected exact total conservation=%d, got ledger=%d state=%d", want, gotLedger, gotState)
	}
	if sum.CollectorThrottledTotal != 650*2 || sum.SaturatedOverflowTotal != 650*3 {
		t.Fatalf("unexpected counter split: %+v", sum)
	}
}

func TestSlice3_Schema_RejectsInvalidEmptyOrGlobalActiveDeviceInOverflow(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_active_check.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bad := []string{
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', '', 1, 1, 0)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('__GLOBAL_DEVICE_OVERFLOW__', 'QUOTA_PRUNED', 'INFO', 'some-dev', 1, 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('__GLOBAL_DEVICE_OVERFLOW__', 'QUOTA_PRUNED', 'INFO', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1, 0)`,
	}
	for i, q := range bad {
		if _, err := s.db.ExecContext(ctx, q); err == nil {
			t.Fatalf("expected device_bucket/device_id CHECK failure on stmt #%d", i)
		}
	}
}

func TestSlice3_Schema_ExternalLossSidecarStateSingleRowEnforced(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sidecar_state_check.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO external_loss_sidecar_state (id, sidecar_generation_id, last_applied_batch_seq) VALUES (2, 'g', 1)
	`); err == nil {
		t.Fatalf("expected id=1 CHECK constraint rejection on external_loss_sidecar_state")
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO external_loss_sidecar_state (id, sidecar_generation_id, last_applied_batch_seq) VALUES (1, 'g', -1)
	`); err == nil {
		t.Fatalf("expected last_applied_batch_seq >= 0 CHECK constraint rejection")
	}
}

func TestSlice3_Attribution_ActiveDeviceOverflowDoesNotSetDeviceLost(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_active_only_ov.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)

	var batch []interfaces.ExternalLossRecord
	for i := 0; i < 600; i++ {
		batch = append(batch, interfaces.ExternalLossRecord{
			DeviceID: s.deviceID,
			TenantID: "tenant-1",
			Source:   fmt.Sprintf("stream-%03d", i),
			LossKind: LossKindExternalQueueDrop,
			Severity: "INFO",
			Count:    1,
		})
	}
	if err := s.RecordExternalLossBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.AttributionDegraded || sum.DeviceAttributionLost {
		t.Fatalf("expected AttributionDegraded=true and DeviceAttributionLost=false for local active device only, got %+v", sum)
	}
	if len(sum.UnattributedOverflow) != 1 || sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketActive ||
		!sum.UnattributedOverflow[0].SourceTenantAttributionLost || sum.UnattributedOverflow[0].DeviceAttributionLost {
		t.Fatalf("unexpected overflow metadata: %+v", sum.UnattributedOverflow)
	}
	var gotAttrSig bool
	for _, sig := range rec.snapshot() {
		if sig.State == health.StorageStateAttributionDegraded {
			gotAttrSig = true
			if v, ok := sig.Metadata["device_attribution_lost"].(bool); !ok || v {
				t.Fatalf("expected signal metadata device_attribution_lost=false, got %+v", sig.Metadata)
			}
		}
	}
	if !gotAttrSig {
		t.Fatalf("expected ATTRIBUTION_DEGRADED live signal")
	}
}

func TestSlice3_Attribution_ForeignOrClonedDeviceRoutesToGlobalAndSignals(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_global_sig.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	liveRec := &mockSignalRecorder{}
	s.SetHealthNotifier(liveRec)

	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{DeviceID: "cloned-device-A", TenantID: "t", Source: "s1", LossKind: LossKindCollectorThrottled, Severity: "WARNING", Count: 2},
		{DeviceID: "unknown", TenantID: "t", Source: "s2", LossKind: LossKindCollectorThrottled, Severity: "WARNING", Count: 3},
		{DeviceID: "ctrl\x00dev", TenantID: "t", Source: "s3", LossKind: LossKindCollectorThrottled, Severity: "WARNING", Count: 4},
		{DeviceID: strings.Repeat("d", 140), TenantID: "t", Source: "s4", LossKind: LossKindCollectorThrottled, Severity: "WARNING", Count: 5},
	}); err != nil {
		t.Fatal(err)
	}

	var liveDevLost bool
	for _, sig := range liveRec.snapshot() {
		if sig.State == health.StorageStateAttributionDegraded {
			if v, _ := sig.Metadata["device_attribution_lost"].(bool); v {
				liveDevLost = true
			}
		}
	}
	if !liveDevLost {
		t.Fatalf("expected live ATTRIBUTION_DEGRADED signal with device_attribution_lost=true, got %+v", liveRec.snapshot())
	}
	_ = s.Close()

	// Restart: startup signal must reflect persisted device_attribution_lost=true.
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	startupRec := &mockSignalRecorder{}
	s2.SetHealthNotifier(startupRec)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	sum, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.DeviceAttributionLost || len(sum.UnattributedOverflow) != 1 ||
		sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketGlobal ||
		sum.UnattributedOverflow[0].EventCount != 14 {
		t.Fatalf("unexpected global overflow summary: %+v", sum)
	}
	var startDevLost bool
	for _, sig := range startupRec.snapshot() {
		if sig.State == health.StorageStateAttributionDegraded {
			if v, _ := sig.Metadata["device_attribution_lost"].(bool); v {
				startDevLost = true
			}
		}
	}
	if !startDevLost {
		t.Fatalf("expected startup ATTRIBUTION_DEGRADED with device_attribution_lost=true, got %+v", startupRec.snapshot())
	}
}

func TestSlice3_Attribution_CanonicalizesAllKnownAndUnknownKindsSeverities(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_canon.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{TenantID: "t1", Source: "s1", LossKind: " external_queue_drop ", Severity: " debug ", Count: 1},
		{TenantID: "t1", Source: "s2", LossKind: "collector_throttled", Severity: " info ", Count: 2},
		{TenantID: "t1", Source: "s3", LossKind: "rejected_before_commit", Severity: " warning ", Count: 3},
		{TenantID: "t1", Source: "s4", LossKind: "quota_pruned", Severity: " critical ", Count: 4},
		{TenantID: "t1", Source: "s5", LossKind: "quota_pruned_evidence", Severity: " fatal ", Count: 5},
		{TenantID: "t1", Source: "s6", LossKind: "quota_pruned_finding", Severity: " mixed ", Count: 6},
		{TenantID: "t1", Source: "s7", LossKind: "WEIRD_KIND", Severity: "WEIRD_SEV", Count: 7},
		{TenantID: "t1", Source: "s8", LossKind: "", Severity: "", Count: 8},
	}); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 1 ||
		sum.CollectorThrottledTotal != 2 ||
		sum.RejectedBeforeCommitTotal != 3 ||
		sum.DroppedTotal != 15 ||
		sum.EvidenceLossTotal != 11 ||
		sum.SaturatedOverflowTotal != 15 {
		t.Fatalf("unexpected canonical counter totals: %+v", sum)
	}
	if got := sumLossLedger(sum); got != 36 {
		t.Fatalf("expected 36 total canonicalized range events, got %d", got)
	}
}

func TestSlice3_Attribution_InvalidTenantOrSourceFoldsCleanlyAndDegrades(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bad_attr.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	oversizedTenant := strings.Repeat("t", maxLossTenantIDRunes+10)
	oversizedSource := strings.Repeat("s", maxLossSourceRunes+10)

	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{TenantID: oversizedTenant, Source: "ok", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 2},
		{TenantID: "ok", Source: "bad\nsource", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 3},
		{TenantID: "ok", Source: oversizedSource, LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 4},
		{TenantID: "ok", Source: queueBucketOverflowSource, LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 5},
	}); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Ranges) != 0 {
		t.Fatalf("expected invalid/overflow attributes to bypass attributed ranges, got %+v", sum.Ranges)
	}
	if !sum.AttributionDegraded || sum.DeviceAttributionLost {
		t.Fatalf("expected AttributionDegraded=true & DeviceAttributionLost=false (active device valid), got %+v", sum)
	}
	if len(sum.UnattributedOverflow) != 1 ||
		sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketActive ||
		sum.UnattributedOverflow[0].EventCount != 14 {
		t.Fatalf("expected 14 folded events in ACTIVE_DEVICE overflow, got %+v", sum.UnattributedOverflow)
	}
}

func TestSlice3_Attribution_FindingIDsCappedAt16AndOrTruncatedAcrossOverflow(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_fids16.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	var batch1 []string
	for i := 1; i <= 12; i++ {
		batch1 = append(batch1, fmt.Sprintf("find-%02d", i))
	}
	var batch2 []string
	for i := 10; i <= 24; i++ {
		batch2 = append(batch2, fmt.Sprintf("find-%02d", i))
	}
	if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, s.deviceID, LossKindQuotaPrunedFinding, "WARNING", 3, 2, batch1, false, ""); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, s.deviceID, LossKindQuotaPrunedFinding, "WARNING", 4, 3, batch2, false, ""); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.UnattributedOverflow) != 1 {
		t.Fatalf("expected 1 overflow cell, got %+v", sum.UnattributedOverflow)
	}
	ov := sum.UnattributedOverflow[0]
	if len(ov.RelatedFindingIDs) != 16 || !ov.FindingIDsTruncated || !sum.FindingIDsTruncated {
		t.Fatalf("expected 16 unique capped findings + truncation flag, got len=%d ovTrunc=%v sumTrunc=%v",
			len(ov.RelatedFindingIDs), ov.FindingIDsTruncated, sum.FindingIDsTruncated)
	}
	if ov.EventCount != 7 || ov.DistinctStreamsFolded != 5 {
		t.Fatalf("expected merged count=7 streams=5, got count=%d streams=%d", ov.EventCount, ov.DistinctStreamsFolded)
	}
}

func TestSlice3_Attribution_DeviceRotationFoldsPreviousActiveOverflowToGlobal(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_rotate_dev.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)

	oldDeviceID := s.deviceID
	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{DeviceID: oldDeviceID, Source: queueBucketOverflowSource, LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 11},
	}); err != nil {
		t.Fatal(err)
	}

	newDeviceID := makeValidUUID(991111)
	if err := s.RotateActiveDeviceID(ctx, newDeviceID); err != nil {
		t.Fatal(err)
	}

	// Write subsequent overflow under rotated active device.
	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{DeviceID: newDeviceID, Source: queueBucketOverflowSource, LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 5},
	}); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.DeviceAttributionLost || len(sum.UnattributedOverflow) != 2 {
		t.Fatalf("expected old ACTIVE_DEVICE folded to __GLOBAL_DEVICE_OVERFLOW__ + new ACTIVE_DEVICE kept separate, got %+v", sum.UnattributedOverflow)
	}
	var gotOldGlobal, gotNewActive int64
	for _, ov := range sum.UnattributedOverflow {
		switch ov.DeviceBucket {
		case LossDeviceBucketGlobal:
			gotOldGlobal = ov.EventCount
		case LossDeviceBucketActive:
			if ov.DeviceID != newDeviceID {
				t.Fatalf("expected ACTIVE_DEVICE bound to new device %s, got %s", newDeviceID, ov.DeviceID)
			}
			gotNewActive = ov.EventCount
		}
	}
	if gotOldGlobal != 11 || gotNewActive != 5 || sum.ExternalQueueDroppedTotal != 16 {
		t.Fatalf("expected global=11 active=5 total=16 (no relabeling), got global=%d active=%d total=%d",
			gotOldGlobal, gotNewActive, sum.ExternalQueueDroppedTotal)
	}
}

func TestSlice3_Attribution_StorageStorePreservesConservationAndUnrelatedCaps(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_caps.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Reject >256 events pre-commit to verify rejected dedup remains capped at 256.
	s.mu.Lock()
	for i := 1; i <= 270; i++ {
		if _, _, err := s.recordRejectedBeforeCommitLocked(ctx, "t-cap", "src-cap", "INFO", fmt.Sprintf("rej-%03d", i), "emergency"); err != nil {
			s.mu.Unlock()
			t.Fatal(err)
		}
	}
	s.mu.Unlock()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.RejectedBeforeCommitTotal != 270 || sum.RejectedDedupEvictedTotal != 14 || len(sum.RecentRejectedEvents) != maxRecentRejectedDedup {
		t.Fatalf("expected rejected=270 evicted=14 dedupLen=256, got %+v", sum)
	}
	if sumLossLedger(sum) != 270 {
		t.Fatalf("expected exact ledger sum 270, got %d", sumLossLedger(sum))
	}
}

func TestSlice3_Bridge_OverflowBucketsPreserveCollectorThrottleKindAndSeverity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bridge_kind.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bridge := NewExternalLossBridge(s, dbPath+".queue_loss_unrecorded.json")

	// Exceed 64 live bridge buckets exclusively with COLLECTOR_THROTTLED (WARNING & CRITICAL) before flushing.
	for i := 0; i < 80; i++ {
		sev := "WARNING"
		if i%2 == 1 {
			sev = "CRITICAL"
		}
		bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
			TenantID:   "t-throttle",
			Source:     fmt.Sprintf("collector-%03d", i),
			LossKind:   LossKindCollectorThrottled,
			Severity:   sev,
			LossReason: "throttle",
			Count:      1,
		})
	}
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t-queue",
		Source:   "eventqueue",
		LossKind: LossKindExternalQueueDrop,
		Severity: "INFO",
		Count:    2,
	})
	bridge.Start(ctx)

	if err := bridge.CloseAndFlush(ctx); err != nil {
		t.Fatal(err)
	}
	if bridge.ReportedTotal() != 82 || bridge.FlushedTotal() != 82 {
		t.Fatalf("expected bridge reported=flushed=82, got reported=%d flushed=%d", bridge.ReportedTotal(), bridge.FlushedTotal())
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.CollectorThrottledTotal != 80 || sum.ExternalQueueDroppedTotal != 2 {
		t.Fatalf("collector throttle overflow leaked into external_queue_dropped_total: %+v", sum)
	}
	if len(sum.UnattributedOverflow) != 3 {
		t.Fatalf("expected 3 overflow cells ((COLLECTOR_THROTTLED,WARNING), (COLLECTOR_THROTTLED,CRITICAL), (EXTERNAL_QUEUE_DROP,INFO)), got %+v", sum.UnattributedOverflow)
	}
	var throttleOvWarn, throttleOvCrit, extOvInfo int64
	for _, ov := range sum.UnattributedOverflow {
		switch {
		case ov.LossKind == LossKindCollectorThrottled && ov.Severity == LossSeverityWarning:
			throttleOvWarn += ov.EventCount
		case ov.LossKind == LossKindCollectorThrottled && ov.Severity == LossSeverityCritical:
			throttleOvCrit += ov.EventCount
		case ov.LossKind == LossKindExternalQueueDrop && ov.Severity == LossSeverityInfo:
			extOvInfo += ov.EventCount
		default:
			t.Fatalf("unexpected overflow cell kind/severity: %+v", ov)
		}
	}
	if throttleOvWarn != 8 || throttleOvCrit != 8 || extOvInfo != 2 {
		t.Fatalf("expected overflow split warn=8 crit=8 ext=2 (zero cross-kind pollution), got warn=%d crit=%d ext=%d",
			throttleOvWarn, throttleOvCrit, extOvInfo)
	}
}

func TestSlice3_Bridge_OverflowBucketsNeverExceed49CellsAndConserveTotals(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bridge_cap49.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bridge := NewExternalLossBridge(s, dbPath+".queue_loss_unrecorded.json")
	kinds := []string{
		LossKindQuotaPruned, LossKindQuotaPrunedEvidence, LossKindQuotaPrunedFinding,
		LossKindRejectedBeforeCommit, LossKindExternalQueueDrop, LossKindCollectorThrottled,
		LossKindSaturatedOverflow, "UNLISTED_KIND",
	}
	sevs := []string{"DEBUG", "INFO", "WARNING", "CRITICAL", "FATAL", "MIXED", "UNKNOWN", "ODD"}

	for i := 0; i < 200; i++ {
		bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
			TenantID: "t-bomb",
			Source:   fmt.Sprintf("bomb-%03d", i),
			LossKind: kinds[i%len(kinds)],
			Severity: sevs[(i/len(kinds))%len(sevs)],
			Count:    1,
		})
	}

	bridge.mu.Lock()
	liveCount := len(bridge.buckets)
	ovCount := len(bridge.overflowBuckets)
	bridge.mu.Unlock()
	if liveCount > maxExternalLossBuckets || ovCount > 49 {
		t.Fatalf("bridge capacity bound violated: live=%d overflow=%d", liveCount, ovCount)
	}

	if err := bridge.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumLossLedger(sum) != 200 || sumAgentStateLossCounters(sum) != 200 {
		t.Fatalf("expected 200 conserved across 49-cell bridge overflow, got ledger=%d state=%d",
			sumLossLedger(sum), sumAgentStateLossCounters(sum))
	}
}

func TestSlice3_Bridge_ConflictingDevicesInSameOverflowCellDegradeToGlobal(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bridge_dev_conflict.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bridge := NewExternalLossBridge(s, dbPath+".queue_loss_unrecorded.json")
	for i := 0; i < 64; i++ {
		bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
			DeviceID: s.deviceID,
			TenantID: "t",
			Source:   fmt.Sprintf("fill-%02d", i),
			LossKind: LossKindExternalQueueDrop,
			Severity: "INFO",
			Count:    1,
		})
	}
	// Overflow entries in the SAME (COLLECTOR_THROTTLED, WARNING) cell coming from two different devices.
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		DeviceID: "device-alpha",
		TenantID: "t",
		Source:   "ov-1",
		LossKind: LossKindCollectorThrottled,
		Severity: "WARNING",
		Count:    4,
	})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		DeviceID: "device-beta",
		TenantID: "t",
		Source:   "ov-2",
		LossKind: LossKindCollectorThrottled,
		Severity: "WARNING",
		Count:    6,
	})

	if err := bridge.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.DeviceAttributionLost || sum.CollectorThrottledTotal != 10 {
		t.Fatalf("expected conflicting devices in bridge overflow cell to mark DeviceAttributionLost=true and preserve 10, got %+v", sum)
	}
	if len(sum.UnattributedOverflow) != 1 || sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketGlobal ||
		sum.UnattributedOverflow[0].EventCount != 10 {
		t.Fatalf("expected global bucket event_count=10, got %+v", sum.UnattributedOverflow)
	}
}

func TestSlice3_Bridge_UnknownAndRejectedExternalKindsRouteToMatchingCounters(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bridge_routing.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bridge := NewExternalLossBridge(s, dbPath+".queue_loss_unrecorded.json")
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{Source: "s1", LossKind: "UNKNOWN_SYNTHETIC", Severity: "INFO", Count: 3})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{Source: "s2", LossKind: LossKindRejectedBeforeCommit, Severity: "WARNING", Count: 4})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{Source: "s3", LossKind: LossKindQuotaPrunedEvidence, Severity: "CRITICAL", Count: 5})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{Source: "s4", LossKind: LossKindQuotaPrunedFinding, Severity: "WARNING", Count: 2})
	if err := bridge.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.SaturatedOverflowTotal != 3 ||
		sum.RejectedBeforeCommitTotal != 4 ||
		sum.DroppedTotal != 7 ||
		sum.DroppedWarning != 2 ||
		sum.EvidenceLossTotal != 7 ||
		sum.ExternalQueueDroppedTotal != 0 {
		t.Fatalf("unexpected counter routing: %+v", sum)
	}
}

func TestSlice3_Sidecar_CrashBeforeDBCommitRecoversWithoutLossOrDup(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sc_crash_before.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"

	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	s1.testFaultInjectSidecarCommit = func() error {
		return errors.New("simulated power loss before sqlite commit")
	}

	bridge := NewExternalLossBridge(s1, sidecarPath)
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t-sc",
		Source:   "filesystem_collector",
		LossKind: LossKindCollectorThrottled,
		Severity: "WARNING",
		Count:    9,
	})
	if err := bridge.Flush(ctx); err == nil {
		t.Fatalf("expected error from injected sidecar commit fault")
	}
	if _, err := os.Stat(sidecarPath); err != nil {
		t.Fatalf("expected sidecar intact on disk after pre-commit crash: %v", err)
	}
	sumMid, err := s1.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumMid.CollectorThrottledTotal != 0 {
		t.Fatalf("expected 0 committed drops before recovery, got %d", sumMid.CollectorThrottledTotal)
	}
	_ = s1.Close()

	// Restart recovery must apply once and delete sidecar.
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if _, err := os.Stat(sidecarPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected sidecar deleted after recovery commit, got %v", err)
	}
	sumAfter, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumAfter.CollectorThrottledTotal != 9 || sumLossLedger(sumAfter) != 9 {
		t.Fatalf("expected exact 9 recovered drops, got %+v", sumAfter)
	}
}

func TestSlice3_Sidecar_CrashAfterCommitBeforeDeleteIsIdempotent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sc_crash_after.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"

	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}

	batch := unrecordedQueueLossSidecar{
		SidecarGenerationID: "gen-crash-after",
		BatchSeq:            1,
		BatchID:             "batch-1",
		UpdatedAt:           "2026-12-04T00:00:00Z",
		Buckets: []interfaces.ExternalLossRecord{
			{TenantID: "t1", Source: "eventqueue", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 6},
		},
	}
	batch.PayloadSHA256 = computeSidecarHash(batch)

	already, err := s1.RecordSidecarLossBatch(ctx, batch)
	if err != nil || already {
		t.Fatalf("initial commit failed: already=%v err=%v", already, err)
	}
	raw, _ := json.Marshal(batch)
	if err := os.WriteFile(sidecarPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	_ = s1.Close()

	// Restart 1: reconcilePendingQueueLossSidecarLocked sees sidecar matching committed receipt -> idempotent no-op, removes sidecar.
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sidecarPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected leftover sidecar deleted on idempotent replay, got %v", err)
	}
	sum, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 6 || sumLossLedger(sum) != 6 {
		t.Fatalf("expected NO double-counting (want 6), got %+v", sum)
	}
	_ = s2.Close()

	// Also verify ExternalLossBridge.Start on leftover committed sidecar deletes without double-count.
	s3 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s3.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if err := os.WriteFile(sidecarPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	bridge := NewExternalLossBridge(s3, sidecarPath)
	bridge.Start(ctx)
	if err := bridge.CloseAndFlush(ctx); err != nil {
		t.Fatal(err)
	}
	sum2, err := s3.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.ExternalQueueDroppedTotal != 6 || bridge.FlushedTotal() != 0 {
		t.Fatalf("expected bridge replay to stay idempotent (count=6, newFlushed=0), got count=%d flushed=%d",
			sum2.ExternalQueueDroppedTotal, bridge.FlushedTotal())
	}
}

func TestSlice3_Sidecar_NewInMemoryLossesWhilePendingBatchWaits(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sc_inflight.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"

	sReal := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := sReal.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sReal.Close()

	bridge := NewExternalLossBridge(&SQLiteStorage{}, sidecarPath)
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t1", Source: "s1", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 5,
	})
	if err := bridge.Flush(ctx); err == nil {
		t.Fatalf("expected batch 1 flush error on uninitialized storage")
	}

	rawBefore, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	var scBefore unrecordedQueueLossSidecar
	_ = json.Unmarshal(rawBefore, &scBefore)
	if scBefore.BatchSeq != 1 || len(scBefore.Buckets) != 1 || scBefore.Buckets[0].Count != 5 {
		t.Fatalf("unexpected pending sidecar payload: %+v", scBefore)
	}

	// New drops arrive while batch 1 is pending on sidecar: must remain in live buckets and never overwrite batch 1 sidecar!
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t2", Source: "s2", LossKind: LossKindCollectorThrottled, Severity: "WARNING", Count: 8,
	})
	if bridge.PendingTotal() != 13 {
		t.Fatalf("expected PendingTotal=13 (5 pending + 8 live), got %d", bridge.PendingTotal())
	}

	// Simulate another Flush failure while batch 1 is still pending -> sidecar must STILL contain only BatchSeq=1!
	if err := bridge.Flush(ctx); err == nil {
		t.Fatalf("expected batch 1 flush still failing while DB down")
	}
	rawStill, _ := os.ReadFile(sidecarPath)
	var scStill unrecordedQueueLossSidecar
	_ = json.Unmarshal(rawStill, &scStill)
	if scStill.BatchID != scBefore.BatchID || scStill.BatchSeq != 1 || len(scStill.Buckets) != 1 || scStill.Buckets[0].Count != 5 {
		t.Fatalf("pending batch 1 sidecar was overwritten before commit! before=%+v after=%+v", scBefore, scStill)
	}

	// Swap in live recorder -> Flush commits batch 1 (seq=1), removes its sidecar, then snapshots & commits batch 2 (seq=2).
	bridge.mu.Lock()
	bridge.recorder = sReal
	bridge.mu.Unlock()
	if err := bridge.Flush(ctx); err != nil {
		t.Fatalf("recovery flush failed: %v", err)
	}
	if _, err := os.Stat(sidecarPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected sidecar cleaned after both batches committed, got %v", err)
	}

	sum, err := sReal.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 5 || sum.CollectorThrottledTotal != 8 || bridge.PendingTotal() != 0 {
		t.Fatalf("expected 5 ext + 8 throttle recovered cleanly, got %+v pending=%d", sum, bridge.PendingTotal())
	}
	_, lastSeq, err := sReal.LatestSidecarCursor(ctx)
	if err != nil || lastSeq != 2 {
		t.Fatalf("expected last_applied_batch_seq=2 after batch 1 & 2, got seq=%d err=%v", lastSeq, err)
	}
}

func TestSlice3_Sidecar_CorruptJSONAndChecksumTamperQuarantinedSafely(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "s3_corrupt_sc.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"

	// 1. Corrupt truncated JSON + stale .tmp.* file on startup Init().
	if err := os.WriteFile(sidecarPath, []byte(`{"sidecar_generation_id":"g1","buckets":[{"cou`), 0600); err != nil {
		t.Fatal(err)
	}
	tmpOrphan := sidecarPath + ".tmp.123456"
	if err := os.WriteFile(tmpOrphan, []byte(`{"partial`), 0600); err != nil {
		t.Fatal(err)
	}

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("expected Init to quarantine corrupt sidecar cleanly, got %v", err)
	}
	defer s.Close()

	if _, err := os.Stat(sidecarPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected primary corrupt sidecar moved out of the way, got %v", err)
	}
	if _, err := os.Stat(tmpOrphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan .tmp sidecar cleaned up, got %v", err)
	}
	corruptFiles, _ := filepath.Glob(sidecarPath + ".corrupt.*")
	if len(corruptFiles) != 1 {
		t.Fatalf("expected 1 quarantined .corrupt.* file, got %v", corruptFiles)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.CorruptSidecarsTotal != 1 || !sum.AttributionDegraded {
		t.Fatalf("expected CorruptSidecarsTotal=1 & AttributionDegraded=true, got %+v", sum)
	}

	// 2. Checksum tamper caught by ExternalLossBridge.Start() + recorded durably in SQLite.
	tampered := unrecordedQueueLossSidecar{
		SidecarGenerationID: "gen-tamper",
		BatchSeq:            1,
		BatchID:             "b-tamper",
		PayloadSHA256:       strings.Repeat("0", 64),
		UpdatedAt:           "2026-12-04T00:00:00Z",
		Buckets:             []interfaces.ExternalLossRecord{{Count: 4}},
	}
	rawTamper, _ := json.Marshal(tampered)
	if err := os.WriteFile(sidecarPath, rawTamper, 0600); err != nil {
		t.Fatal(err)
	}

	bridge := NewExternalLossBridge(s, sidecarPath)
	bridge.Start(ctx)
	if err := bridge.CloseAndFlush(ctx); err != nil {
		t.Fatal(err)
	}

	corruptFiles2, _ := filepath.Glob(sidecarPath + ".corrupt.*")
	if len(corruptFiles2) != 2 {
		t.Fatalf("expected second quarantined .corrupt.* file from tamper detection, got %v", corruptFiles2)
	}
	sum2, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.CorruptSidecarsTotal != 2 || sum2.SaturatedOverflowTotal != 0 || sum2.ExternalQueueDroppedTotal != 0 {
		t.Fatalf("expected tampered sidecar rejected without applying counts and CorruptSidecarsTotal=2, got %+v", sum2)
	}
}

func TestSlice3_Sidecar_SameGenStaleOrConflictingBatchSeqRejected(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sc_stale_seq.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	makeBatch := func(gen string, seq int64, bid string, count int64) unrecordedQueueLossSidecar {
		b := unrecordedQueueLossSidecar{
			SidecarGenerationID: gen,
			BatchSeq:            seq,
			BatchID:             bid,
			UpdatedAt:           "2026-12-04T00:00:00Z",
			Buckets: []interfaces.ExternalLossRecord{
				{TenantID: "t1", Source: "s1", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: count},
			},
		}
		b.PayloadSHA256 = computeSidecarHash(b)
		return b
	}

	b1 := makeBatch("gen-alpha", 1, "b-1", 3)
	b2 := makeBatch("gen-alpha", 2, "b-2", 4)
	if _, err := s.RecordSidecarLossBatch(ctx, b1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RecordSidecarLossBatch(ctx, b2); err != nil {
		t.Fatal(err)
	}

	// Exact replay of latest (b2) is idempotent no-op.
	already, err := s.RecordSidecarLossBatch(ctx, b2)
	if err != nil || !already {
		t.Fatalf("expected exact replay idempotent (already=true, err=nil), got already=%v err=%v", already, err)
	}

	// Stale seq=1 within same generation must be rejected explicitly.
	if _, err := s.RecordSidecarLossBatch(ctx, b1); !errors.Is(err, errSidecarSequenceConflict) {
		t.Fatalf("expected errSidecarSequenceConflict for stale seq=1, got %v", err)
	}

	// Conflicting batch at seq=2 with different BatchID/hash must be rejected explicitly.
	b2Conflict := makeBatch("gen-alpha", 2, "b-2-other", 99)
	if _, err := s.RecordSidecarLossBatch(ctx, b2Conflict); !errors.Is(err, errSidecarSequenceConflict) {
		t.Fatalf("expected errSidecarSequenceConflict for reused seq=2 with mismatched hash, got %v", err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 7 {
		t.Fatalf("expected counters untouched at 7, got %d", sum.ExternalQueueDroppedTotal)
	}
}

func TestSlice3_Sidecar_GenerationRotationAllowsNewGenAndBlocksRetiredPrevGen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_sc_gen_rot.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	bridge := NewExternalLossBridge(s, sidecarPath)
	gen1 := bridge.SidecarGenerationID()
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{TenantID: "t", Source: "s", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 5})
	if err := bridge.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// Restart / generation reset starts batch_seq=1 cleanly under gen2 while retiring gen1.
	bridge.ResetSidecarGeneration()
	gen2 := bridge.SidecarGenerationID()
	if gen2 == gen1 {
		t.Fatalf("expected fresh generation ID on reset")
	}
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{TenantID: "t", Source: "s", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 7})
	if err := bridge.Flush(ctx); err != nil {
		t.Fatalf("expected new generation seq=1 to succeed cleanly after prior generation: %v", err)
	}

	curGen, lastSeq, err := s.LatestSidecarCursor(ctx)
	if err != nil || curGen != gen2 || lastSeq != 1 {
		t.Fatalf("expected cursor=(%s, 1), got (%s, %d) err=%v", gen2, curGen, lastSeq, err)
	}

	// Any late batch using retired gen1 must fail cleanly without double-counting.
	lateRetired := unrecordedQueueLossSidecar{
		SidecarGenerationID: gen1,
		BatchSeq:            2,
		BatchID:             "late-gen1",
		UpdatedAt:           "2026-12-04T00:00:00Z",
		Buckets:             []interfaces.ExternalLossRecord{{TenantID: "t", Source: "s", LossKind: LossKindExternalQueueDrop, Severity: "INFO", Count: 100}},
	}
	lateRetired.PayloadSHA256 = computeSidecarHash(lateRetired)
	if _, err := s.RecordSidecarLossBatch(ctx, lateRetired); !errors.Is(err, errSidecarRetiredGeneration) {
		t.Fatalf("expected errSidecarRetiredGeneration on late previous-gen batch, got %v", err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 12 {
		t.Fatalf("expected total 12 untouched by retired-generation rejection, got %d", sum.ExternalQueueDroppedTotal)
	}
}

func TestSlice3_Migration_UnconstrainedLegacyDBUpgradesTo98RowSchema(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_basic.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	legacyDevice := makeValidUUID(77001)
	legacyDDL := fmt.Sprintf(`
		CREATE TABLE agent_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			device_id TEXT NOT NULL,
			next_seq_no INTEGER NOT NULL DEFAULT 1,
			dropped_total INTEGER NOT NULL DEFAULT 5
		);
		INSERT INTO agent_state (id, device_id, next_seq_no, dropped_total) VALUES (1, '%s', 10, 5);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			source TEXT NOT NULL,
			loss_kind TEXT NOT NULL,
			severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL,
			seq_end INTEGER NOT NULL,
			event_count INTEGER NOT NULL,
			last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]',
			saturated_overflow INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason)
		VALUES ('%s', 't-leg', 'src-leg', 'QUOTA_PRUNED', 'INFO', 1, 5, 5, 'ev-5', 'legacy_reason');
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			source TEXT NOT NULL,
			loss_kind TEXT NOT NULL,
			severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL,
			seq_end INTEGER NOT NULL,
			event_count INTEGER NOT NULL,
			last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]',
			finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL,
			loss_kind TEXT NOT NULL,
			severity TEXT NOT NULL,
			event_count INTEGER NOT NULL,
			distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]',
			finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
	`, legacyDevice, legacyDevice)
	if _, err := rawDB.ExecContext(ctx, legacyDDL); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Init migration failed: %v", err)
	}
	defer s.Close()

	var ovDDL string
	if err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='telemetry_loss_unattributed_overflow'`).Scan(&ovDDL); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ovDDL, "PRIMARY KEY (device_bucket, loss_kind, severity)") {
		t.Fatalf("expected migrated overflow schema, got: %s", ovDDL)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Ranges) != 1 || sum.Ranges[0].EventCount != 5 || sum.DroppedTotal != 5 {
		t.Fatalf("expected preserved legacy range after upgrade, got %+v", sum)
	}
}

func TestSlice3_Migration_GoMergeCanonicalCollisionAcrossOverflowAndRollups(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_merge.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77002)

	var f1, f2 []string
	for i := 1; i <= 10; i++ {
		f1 = append(f1, fmt.Sprintf("f-%02d", i))
	}
	for i := 8; i <= 22; i++ {
		f2 = append(f2, fmt.Sprintf("f-%02d", i))
	}
	f1JSON, _ := json.Marshal(f1)
	f2JSON, _ := json.Marshal(f2)

	setupSQL := `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1);
		INSERT INTO agent_state (id, device_id, next_seq_no) VALUES (1, ?, 1);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	// Two distinct legacy rollups that collide after canonicalizing Kind + Severity.
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO telemetry_loss_attribution_rollups (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, related_finding_ids)
		VALUES (?, 't1', 's1', 'CUSTOM_KIND_A', 'TRACE_1', 2, 5, 4, 'e5', 'r1', ?),
		       (?, 't1', 's1', 'CUSTOM_KIND_B', 'TRACE_2', 6, 9, 6, 'e9', 'r2', ?)
	`, activeDev, string(f1JSON), activeDev, string(f2JSON)); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	// Two distinct legacy overflow keys on activeDev that collide on (ACTIVE_DEVICE, SATURATED_OVERFLOW, UNKNOWN).
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO telemetry_loss_unattributed_overflow (device_id, loss_kind, severity, event_count, distinct_streams_folded, related_finding_ids)
		VALUES (?, 'BOGUS_A', 'ODD_1', 5, 2, ?),
		       (?, 'BOGUS_B', 'ODD_2', 7, 3, ?)
	`, activeDev, string(f1JSON), activeDev, string(f2JSON)); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Go-merging migration failed on colliding keys: %v", err)
	}
	defer s.Close()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.AttributionRollups) != 1 || sum.AttributionRollups[0].EventCount != 10 ||
		sum.AttributionRollups[0].LossKind != LossKindSaturatedOverflow ||
		sum.AttributionRollups[0].Severity != LossSeverityUnknown ||
		len(sum.AttributionRollups[0].RelatedFindingIDs) != 16 ||
		!sum.AttributionRollups[0].FindingIDsTruncated {
		t.Fatalf("unexpected merged rollup after collision migration: %+v", sum.AttributionRollups)
	}
	if len(sum.UnattributedOverflow) != 1 || sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketActive ||
		sum.UnattributedOverflow[0].EventCount != 12 || sum.UnattributedOverflow[0].DistinctStreamsFolded != 5 ||
		len(sum.UnattributedOverflow[0].RelatedFindingIDs) != 16 || !sum.UnattributedOverflow[0].FindingIDsTruncated {
		t.Fatalf("unexpected merged overflow after collision migration: %+v", sum.UnattributedOverflow)
	}
}

func TestSlice3_Migration_ForeignUnknownDevicesFoldToGlobalBucket(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_foreign.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77003)
	setupSQL := `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1);
		INSERT INTO agent_state (id, device_id, next_seq_no) VALUES (1, ?, 1);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
		INSERT INTO telemetry_loss_unattributed_overflow (device_id, loss_kind, severity, event_count, distinct_streams_folded)
		VALUES (?, 'QUOTA_PRUNED', 'INFO', 3, 1),
		       ('hist-dev-1', 'QUOTA_PRUNED', 'INFO', 4, 2),
		       ('hist-dev-2', 'QUOTA_PRUNED', 'INFO', 5, 1),
		       ('unknown', 'QUOTA_PRUNED', 'INFO', 6, 1),
		       ('', 'QUOTA_PRUNED', 'INFO', 7, 1);
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.DeviceAttributionLost || len(sum.UnattributedOverflow) != 2 {
		t.Fatalf("expected 2 buckets (ACTIVE_DEVICE + __GLOBAL_DEVICE_OVERFLOW__), got %+v", sum.UnattributedOverflow)
	}
	var gotActive, gotGlobal int64
	for _, ov := range sum.UnattributedOverflow {
		switch ov.DeviceBucket {
		case LossDeviceBucketActive:
			gotActive = ov.EventCount
		case LossDeviceBucketGlobal:
			gotGlobal = ov.EventCount
		}
	}
	if gotActive != 3 || gotGlobal != 22 {
		t.Fatalf("expected active=3 global=22 (4+5+6+7), got active=%d global=%d", gotActive, gotGlobal)
	}
}

func TestSlice3_Migration_ClampsNegativeCountsSeqBoundsAndCorruptFindingJSON(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_sanitize.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77004)
	setupSQL := `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1);
		INSERT INTO agent_state (id, device_id, next_seq_no) VALUES (1, ?, 1);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
		INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason, related_finding_ids)
		VALUES (?, 't-san', 's-san', 'BOGUS_KIND', 'BOGUS_SEV', 10, 4, -7, 'e1', 'bad_range', '{corrupt-json');
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("expected sanitization migration to pass CHECKs cleanly, got %v", err)
	}
	defer s.Close()

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Ranges) != 1 {
		t.Fatalf("expected 1 sanitized range row, got %+v", sum.Ranges)
	}
	r := sum.Ranges[0]
	if r.SeqStart != 10 || r.SeqEnd != 10 || r.EventCount != 0 || !r.FindingIDsTruncated ||
		r.LossKind != LossKindSaturatedOverflow || r.Severity != LossSeverityUnknown {
		t.Fatalf("unexpected sanitized range values: %+v", r)
	}
}

func TestSlice3_Migration_RollbackOnInjectedCommitFaultLeavesLegacyUntouched(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_rollback.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77005)
	setupSQL := `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1);
		INSERT INTO agent_state (id, device_id, next_seq_no) VALUES (1, ?, 1);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
		INSERT INTO telemetry_loss_unattributed_overflow (device_id, loss_kind, severity, event_count, distinct_streams_folded)
		VALUES ('legacy-dev', 'UNLISTED', 'ODD', 42, 3);
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	sFault := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	sFault.testFaultInjectLossMigrationCommit = func() error {
		return errors.New("simulated migration commit crash")
	}
	if err := sFault.Init(ctx); err == nil {
		sFault.Close()
		t.Fatalf("expected Init failure from injected migration commit fault")
	}

	// Verify legacy table & row remained intact after rollback.
	chkDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var legacyKind string
	var legacyCnt int64
	if err := chkDB.QueryRowContext(ctx, `SELECT loss_kind, event_count FROM telemetry_loss_unattributed_overflow WHERE device_id='legacy-dev'`).Scan(&legacyKind, &legacyCnt); err != nil {
		chkDB.Close()
		t.Fatalf("expected legacy overflow untouched after rollback: %v", err)
	}
	chkDB.Close()
	if legacyKind != "UNLISTED" || legacyCnt != 42 {
		t.Fatalf("expected legacy row UNLISTED/42 intact, got %s/%d", legacyKind, legacyCnt)
	}

	// Subsequent clean Init succeeds completely.
	sClean := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := sClean.Init(ctx); err != nil {
		t.Fatalf("expected clean retry migration to succeed: %v", err)
	}
	defer sClean.Close()
	sum, err := sClean.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.UnattributedOverflow) != 1 || sum.UnattributedOverflow[0].EventCount != 42 ||
		sum.UnattributedOverflow[0].LossKind != LossKindSaturatedOverflow ||
		sum.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketGlobal {
		t.Fatalf("expected clean post-retry fold into global bucket=42, got %+v", sum.UnattributedOverflow)
	}
}

func TestSlice3_Migration_PreSlice3LegacySidecarReconcilesIdempotently(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_legacy_sc.db")
	sidecarPath := dbPath + ".queue_loss_unrecorded.json"

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77006)
	setupSQL := `
		CREATE TABLE agent_state (id INTEGER PRIMARY KEY CHECK (id = 1), device_id TEXT NOT NULL, next_seq_no INTEGER NOT NULL DEFAULT 1);
		INSERT INTO agent_state (id, device_id, next_seq_no) VALUES (1, ?, 1);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	// Genuine pre-Slice-3 sidecar JSON without sidecar_generation_id / batch_seq / payload_sha256.
	legacySC := `{"updated_at":"2026-12-01T10:00:00Z","buckets":[{"tenant_id":"t-leg","source":"eventqueue","severity":"INFO","loss_kind":"EXTERNAL_QUEUE_DROP","loss_reason":"legacy_sc","count":11}]}`
	if err := os.WriteFile(sidecarPath, []byte(legacySC), 0600); err != nil {
		t.Fatal(err)
	}

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	sum1, err := s.InspectLossSummary(ctx)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	if sum1.ExternalQueueDroppedTotal != 11 {
		s.Close()
		t.Fatalf("expected 11 events reconciled from legacy sidecar, got %d", sum1.ExternalQueueDroppedTotal)
	}
	_ = s.Close()

	// Simulate interrupted sidecar deletion before restart: writing exact same legacy sidecar again must replay idempotently.
	if err := os.WriteFile(sidecarPath, []byte(legacySC), 0600); err != nil {
		t.Fatal(err)
	}
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	sum2, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.ExternalQueueDroppedTotal != 11 {
		t.Fatalf("expected deterministic idempotent replay of legacy sidecar (still 11), got %d", sum2.ExternalQueueDroppedTotal)
	}
}

func TestSlice3_Schema_Full98RowsRejectsAdditionalRawSQLInserts(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_full98_raw_reject.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	kinds := []string{
		LossKindQuotaPruned, LossKindQuotaPrunedEvidence, LossKindQuotaPrunedFinding,
		LossKindRejectedBeforeCommit, LossKindExternalQueueDrop, LossKindCollectorThrottled,
		LossKindSaturatedOverflow,
	}
	sevs := []string{
		LossSeverityDebug, LossSeverityInfo, LossSeverityWarning,
		LossSeverityCritical, LossSeverityFatal, LossSeverityMixed, LossSeverityUnknown,
	}

	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	for _, k := range kinds {
		for _, sv := range sevs {
			if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, s.deviceID, k, sv, 1, 1, nil, false, ""); err != nil {
				s.mu.Unlock()
				t.Fatal(err)
			}
			if _, _, err := upsertOverflowBucketTx(ctx, tx, s.deviceID, "foreign-device", k, sv, 1, 1, nil, false, ""); err != nil {
				s.mu.Unlock()
				t.Fatal(err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()

	var rowCount int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow`).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if rowCount != 98 {
		t.Fatalf("expected 98 populated rows before raw rejection check, got %d", rowCount)
	}

	// Attempting raw SQL insertions with an additional distinct invalid combination or arbitrary 3rd device bucket/PK must fail.
	extraBadInserts := []string{
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('third-arbitrary-dev', 'QUOTA_PRUNED', 'INFO', 'third-arbitrary-dev', 1, 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('ACTIVE_DEVICE', 'INVALID_99TH_KIND', 'INFO', 'other-dev', 1, 1, 0)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('__GLOBAL_DEVICE_OVERFLOW__', 'SATURATED_OVERFLOW', 'INVALID_99TH_SEV', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', 'second-active-dev', 1, 1, 0)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded, device_attribution_lost) VALUES ('__GLOBAL_DEVICE_OVERFLOW__', 'SATURATED_OVERFLOW', 'UNKNOWN', '__GLOBAL_DEVICE_OVERFLOW__', 1, 1, 1)`,
	}
	for i, stmt := range extraBadInserts {
		if _, err := s.db.ExecContext(ctx, stmt); err == nil {
			t.Fatalf("expected SQLite rejection on full 98-row table for extra insert #%d: %s", i, stmt)
		}
	}

	var afterCount int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_unattributed_overflow`).Scan(&afterCount); err != nil {
		t.Fatal(err)
	}
	if afterCount != 98 {
		t.Fatalf("expected overflow row count to remain strictly 98 after rejected inserts, got %d", afterCount)
	}
}

func TestSlice3_Migration_ConservesTotalCountsIncludingFoldedHistoricalDevices(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_mig_conserve_total.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	activeDev := makeValidUUID(77007)
	// Legacy counters match exact legacy row sums:
	// - dropped_total: 5 (range active) + 3 (overflow active QUOTA_PRUNED) + 4 (overflow hist-1 QUOTA_PRUNED) + 6 (overflow unknown QUOTA_PRUNED) = 18
	// - collector_throttled_total: 9 (rollup active) + 7 (range foreign-dev-9) = 16
	// - external_queue_dropped_total: 8 (rollup empty-device) + 10 (overflow hist-dev-2) = 18
	// Total pre-migration ledger rows = 5 + 7 + 9 + 8 + 3 + 4 + 6 + 10 = 52.
	setupSQL := `
		CREATE TABLE agent_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			device_id TEXT NOT NULL,
			next_seq_no INTEGER NOT NULL DEFAULT 1,
			dropped_total INTEGER NOT NULL DEFAULT 18,
			dropped_info INTEGER NOT NULL DEFAULT 18,
			external_queue_dropped_total INTEGER NOT NULL DEFAULT 18,
			collector_throttled_total INTEGER NOT NULL DEFAULT 16
		);
		INSERT INTO agent_state (id, device_id, next_seq_no, dropped_total, dropped_info, external_queue_dropped_total, collector_throttled_total)
		VALUES (1, ?, 1, 18, 18, 18, 16);
		CREATE TABLE telemetry_loss_ranges (
			range_id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			saturated_overflow INTEGER NOT NULL DEFAULT 0, first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE telemetry_loss_attribution_rollups (
			device_id TEXT NOT NULL, tenant_id TEXT NOT NULL, source TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			seq_start INTEGER NOT NULL, seq_end INTEGER NOT NULL, event_count INTEGER NOT NULL, last_event_id TEXT NOT NULL,
			loss_reason TEXT NOT NULL, related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, tenant_id, source, loss_kind, severity)
		);
		CREATE TABLE telemetry_loss_unattributed_overflow (
			device_id TEXT NOT NULL, loss_kind TEXT NOT NULL, severity TEXT NOT NULL,
			event_count INTEGER NOT NULL, distinct_streams_folded INTEGER NOT NULL,
			related_finding_ids TEXT NOT NULL DEFAULT '[]', finding_ids_truncated INTEGER NOT NULL DEFAULT 0,
			first_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP, last_occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (device_id, loss_kind, severity)
		);
		INSERT INTO telemetry_loss_ranges (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason)
		VALUES (?, 't-a', 'src-a', 'QUOTA_PRUNED', 'INFO', 1, 5, 5, 'e5', 'quota'),
		       ('foreign-dev-9', 't-f', 'src-f', 'COLLECTOR_THROTTLED', 'WARNING', 1, 7, 7, 'e7', 'throttle');
		INSERT INTO telemetry_loss_attribution_rollups (device_id, tenant_id, source, loss_kind, severity, seq_start, seq_end, event_count, last_event_id, loss_reason)
		VALUES (?, 't-r', 'src-r', 'COLLECTOR_THROTTLED', 'INFO', 1, 9, 9, 'e9', 'throttle'),
		       ('', 't-x', 'src-x', 'EXTERNAL_QUEUE_DROP', 'INFO', 0, 0, 8, 'ex1', 'ext_q');
		INSERT INTO telemetry_loss_unattributed_overflow (device_id, loss_kind, severity, event_count, distinct_streams_folded)
		VALUES (?, 'QUOTA_PRUNED', 'INFO', 3, 1),
		       ('hist-dev-1', 'QUOTA_PRUNED', 'INFO', 4, 2),
		       ('unknown', 'QUOTA_PRUNED', 'INFO', 6, 1),
		       ('hist-dev-2', 'EXTERNAL_QUEUE_DROP', 'INFO', 10, 3);
	`
	if _, err := rawDB.ExecContext(ctx, setupSQL, activeDev, activeDev, activeDev, activeDev); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	if sumLossLedger(sum) != 52 || sumAgentStateLossCounters(sum) != 52 {
		s.Close()
		t.Fatalf("expected post-migration total conservation sumLossLedger == sumAgentStateLossCounters == 52, got ledger=%d state=%d (%+v)",
			sumLossLedger(sum), sumAgentStateLossCounters(sum), sum)
	}
	if !sum.DeviceAttributionLost || len(sum.Ranges) != 1 || len(sum.AttributionRollups) != 1 {
		s.Close()
		t.Fatalf("expected active range + active rollup retained and foreign/historical folded to global, got ranges=%d rollups=%d ov=%+v",
			len(sum.Ranges), len(sum.AttributionRollups), sum.UnattributedOverflow)
	}
	var gotActiveQP, gotGlobalQP, gotGlobalThrottle, gotGlobalExt int64
	for _, ov := range sum.UnattributedOverflow {
		switch {
		case ov.DeviceBucket == LossDeviceBucketActive && ov.LossKind == LossKindQuotaPruned:
			gotActiveQP = ov.EventCount
		case ov.DeviceBucket == LossDeviceBucketGlobal && ov.LossKind == LossKindQuotaPruned:
			gotGlobalQP = ov.EventCount
		case ov.DeviceBucket == LossDeviceBucketGlobal && ov.LossKind == LossKindCollectorThrottled:
			gotGlobalThrottle = ov.EventCount
		case ov.DeviceBucket == LossDeviceBucketGlobal && ov.LossKind == LossKindExternalQueueDrop:
			gotGlobalExt = ov.EventCount
		default:
			s.Close()
			t.Fatalf("unexpected overflow bucket row after migration: %+v", ov)
		}
	}
	if gotActiveQP != 3 || gotGlobalQP != 10 || gotGlobalThrottle != 7 || gotGlobalExt != 18 {
		s.Close()
		t.Fatalf("unexpected folded overflow totals activeQP=%d globalQP=%d globalThrottle=%d globalExt=%d",
			gotActiveQP, gotGlobalQP, gotGlobalThrottle, gotGlobalExt)
	}
	_ = s.Close()

	// Idempotent restart on already-migrated DB must preserve exact same totals.
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	sum2, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumLossLedger(sum2) != 52 || sumAgentStateLossCounters(sum2) != 52 {
		t.Fatalf("expected idempotent conservation=52 on restart, got ledger=%d state=%d",
			sumLossLedger(sum2), sumAgentStateLossCounters(sum2))
	}
}

func TestSlice3_Attribution_DeviceRotationPreservesAllLedgersWithoutFalseAttribution(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_rotate_all_ledgers.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	oldDeviceID := s.deviceID

	// Populate all three ledgers under oldDeviceID:
	// 257 distinct valid streams fill 256 rows in telemetry_loss_ranges and promote 1 oldest stream into telemetry_loss_attribution_rollups.
	initialStreams := make([]interfaces.ExternalLossRecord, 0, 257)
	for i := 0; i < 257; i++ {
		initialStreams = append(initialStreams, interfaces.ExternalLossRecord{
			DeviceID: oldDeviceID,
			TenantID: "t-rot",
			Source:   fmt.Sprintf("pre-src-%03d", i),
			LossKind: LossKindExternalQueueDrop,
			Severity: "INFO",
			Count:    1,
		})
	}
	if err := s.RecordExternalLossBatch(ctx, initialStreams); err != nil {
		t.Fatal(err)
	}
	// Add ACTIVE_DEVICE overflow under oldDeviceID.
	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{
			DeviceID: oldDeviceID,
			Source:   queueBucketOverflowSource,
			LossKind: LossKindExternalQueueDrop,
			Severity: "INFO",
			Count:    11,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Use a lexicographically greater active device ID so same-second rollup eviction ties still evict older device rows first.
	newDeviceID := "rotated-device-new-001"
	if err := s.RotateActiveDeviceID(ctx, newDeviceID); err != nil {
		t.Fatal(err)
	}

	// Verify immediately after rotation: old Ranges (256), Rollups (1), and folded Overflow (11) preserve totals & old/global attribution.
	sumAfterRot, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sumAfterRot.Ranges) != 256 || len(sumAfterRot.AttributionRollups) != 1 || !sumAfterRot.DeviceAttributionLost {
		t.Fatalf("unexpected ledger state after rotation: ranges=%d rollups=%d devLost=%v",
			len(sumAfterRot.Ranges), len(sumAfterRot.AttributionRollups), sumAfterRot.DeviceAttributionLost)
	}
	for _, r := range sumAfterRot.Ranges {
		if r.DeviceID != oldDeviceID {
			t.Fatalf("existing range row gained false attribution to %s instead of %s", r.DeviceID, oldDeviceID)
		}
	}
	for _, ar := range sumAfterRot.AttributionRollups {
		if ar.DeviceID != oldDeviceID {
			t.Fatalf("existing rollup row gained false attribution to %s instead of %s", ar.DeviceID, oldDeviceID)
		}
	}
	if len(sumAfterRot.UnattributedOverflow) != 1 ||
		sumAfterRot.UnattributedOverflow[0].DeviceBucket != LossDeviceBucketGlobal ||
		sumAfterRot.UnattributedOverflow[0].EventCount != 11 {
		t.Fatalf("expected old ACTIVE_DEVICE overflow folded to __GLOBAL_DEVICE_OVERFLOW__=11, got %+v", sumAfterRot.UnattributedOverflow)
	}

	// Now write 257+ new streams + new ACTIVE_DEVICE overflow under newDeviceID, forcing all 256 oldDeviceID ranges into
	// rollups and pushing oldDeviceID's historical rollup into overflow -> must fold to __GLOBAL_DEVICE_OVERFLOW__, NEVER ACTIVE_DEVICE(newDeviceID).
	postStreams := make([]interfaces.ExternalLossRecord, 0, 260)
	for i := 0; i < 260; i++ {
		postStreams = append(postStreams, interfaces.ExternalLossRecord{
			DeviceID: newDeviceID,
			TenantID: "t-new",
			Source:   fmt.Sprintf("new-src-%03d", i),
			LossKind: LossKindExternalQueueDrop,
			Severity: "INFO",
			Count:    1,
		})
	}
	postStreams = append(postStreams, interfaces.ExternalLossRecord{
		DeviceID: newDeviceID,
		Source:   queueBucketOverflowSource,
		LossKind: LossKindExternalQueueDrop,
		Severity: "INFO",
		Count:    5,
	})
	if err := s.RecordExternalLossBatch(ctx, postStreams); err != nil {
		t.Fatal(err)
	}

	sumFinal, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantTotal := int64(257 + 11 + 260 + 5)
	if sumLossLedger(sumFinal) != wantTotal || sumAgentStateLossCounters(sumFinal) != wantTotal {
		t.Fatalf("expected conserved total=%d across rotation and subsequent compaction, got ledger=%d state=%d",
			wantTotal, sumLossLedger(sumFinal), sumAgentStateLossCounters(sumFinal))
	}
	var gotGlobal, gotNewActive int64
	for _, ov := range sumFinal.UnattributedOverflow {
		switch ov.DeviceBucket {
		case LossDeviceBucketGlobal:
			gotGlobal += ov.EventCount
		case LossDeviceBucketActive:
			if ov.DeviceID != newDeviceID {
				t.Fatalf("ACTIVE_DEVICE row has wrong device_id %s (want %s)", ov.DeviceID, newDeviceID)
			}
			gotNewActive += ov.EventCount
		}
	}
	// Historical oldDeviceID rollup(s) that overflowed must be in __GLOBAL_DEVICE_OVERFLOW__ (>= 12: original 11 folded + at least the oldest oldDeviceID rollup),
	// while ACTIVE_DEVICE holds strictly newDeviceID overflow (5) without inheriting any oldDeviceID events.
	if gotNewActive != 5 || gotGlobal < 12 {
		t.Fatalf("expected new ACTIVE_DEVICE=5 and global >= 12 (no oldDeviceID contamination), got newActive=%d global=%d",
			gotNewActive, gotGlobal)
	}
}

func TestSlice3_Bridge_ReportEmptyLossKindCompatibilityVsDirectBatchCanonicalization(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "s3_bridge_compat_vs_direct.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Documented compatibility: ReportExternalDrop with omitted LossKind ("") defaults to EXTERNAL_QUEUE_DROP
	//    for existing queue-drop callers, whereas non-empty unlisted LossKind canonicalizes to SATURATED_OVERFLOW.
	bridge := NewExternalLossBridge(s, dbPath+".queue_loss_unrecorded.json")
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t-compat",
		Source:   "eventqueue",
		Severity: "INFO",
		LossKind: "",
		Count:    4,
	})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID: "t-compat",
		Source:   "custom_collector",
		Severity: "INFO",
		LossKind: "UNLISTED_BRIDGE_KIND",
		Count:    6,
	})
	if err := bridge.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. Direct RecordExternalLossBatch canonicalizes BOTH empty "" and unknown LossKind to SATURATED_OVERFLOW.
	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{
			TenantID: "t-direct",
			Source:   "direct_empty",
			Severity: "WARNING",
			LossKind: "",
			Count:    3,
		},
		{
			TenantID: "t-direct",
			Source:   "direct_unknown",
			Severity: "TRACE_CUSTOM",
			LossKind: "UNLISTED_DIRECT_KIND",
			Count:    5,
		},
	}); err != nil {
		t.Fatal(err)
	}

	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 4 || sum.SaturatedOverflowTotal != 14 {
		t.Fatalf("expected ExternalQueueDroppedTotal=4 (bridge omitted) and SaturatedOverflowTotal=14 (6 bridge unknown + 3 direct empty + 5 direct unknown), got ext=%d sat=%d",
			sum.ExternalQueueDroppedTotal, sum.SaturatedOverflowTotal)
	}
	if sumLossLedger(sum) != 18 || sumAgentStateLossCounters(sum) != 18 {
		t.Fatalf("expected conserved total=18, got ledger=%d state=%d",
			sumLossLedger(sum), sumAgentStateLossCounters(sum))
	}
}
