package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func makeValidUUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
}

func makeValidCanonicalEvent(idNum int, tenant, source, category, severity string, meta map[string]interface{}) *events.CanonicalEvent {
	if tenant == "" {
		tenant = "tenant-01"
	}
	if source == "" {
		source = "fs"
	}
	if category == "" {
		category = "filesystem"
	}
	if severity == "" {
		severity = "INFO"
	}
	return &events.CanonicalEvent{
		EventID:       makeValidUUID(idNum),
		TenantID:      tenant,
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        source,
		Category:      category,
		Severity:      severity,
		Metadata:      meta,
		SchemaVersion: events.CurrentSchemaVersion,
	}
}

type mockSignalRecorder struct {
	mu       sync.Mutex
	signals  []health.Signal
	onNotify func(sig *health.Signal) error
}

func (r *mockSignalRecorder) Notify(sig *health.Signal) error {
	if r.onNotify != nil {
		if err := r.onNotify(sig); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if sig != nil {
		r.signals = append(r.signals, *sig)
	}
	return nil
}

func (r *mockSignalRecorder) snapshot() []health.Signal {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]health.Signal, len(r.signals))
	copy(out, r.signals)
	return out
}

func (r *mockSignalRecorder) countState(state string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.signals {
		if s.State == state {
			n++
		}
	}
	return n
}

func TestStorage_EvidencePreservation_PrunedSourceMarksLoss(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "evidence_loss.db")
	// 512 KiB quota so buffered INFO filler triggers pruning quickly.
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)

	srcID := makeValidUUID(1)
	findingID := makeValidUUID(2)

	srcEv := makeValidCanonicalEvent(1, "tenant-alpha", "modbus", "network", "INFO", map[string]interface{}{
		"pad": strings.Repeat("S", 2048),
	})
	if err := s.Store(ctx, srcEv); err != nil {
		t.Fatalf("store source event failed: %v", err)
	}

	findingEv := makeValidCanonicalEvent(2, "tenant-alpha", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"source_event_id":    srcID,
		"evidence_event_ids": []string{srcID},
		"rule_id":            "RULE-PLC-01",
	})
	if err := s.Store(ctx, findingEv); err != nil {
		t.Fatalf("store finding event failed: %v", err)
	}

	refsBefore, err := s.InspectFindingEvidence(ctx, findingID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refsBefore) != 1 || refsBefore[0].EvidenceState != EvidenceStateActive {
		t.Fatalf("expected ACTIVE evidence ref before pruning, got %+v", refsBefore)
	}

	// Flood prunable INFO events to push DB past 512 KiB and prune earliest INFO events (including srcID).
	pad := strings.Repeat("F", 16*1024)
	for i := 10; i < 90; i++ {
		filler := makeValidCanonicalEvent(i, "tenant-alpha", "syslog", "system", "INFO", map[string]interface{}{
			"pad": pad,
		})
		if err := s.Store(ctx, filler); err != nil {
			t.Fatalf("store filler %d failed: %v", i, err)
		}
	}

	var srcCount, findingCount int
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, srcID).Scan(&srcCount)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, findingID).Scan(&findingCount)
	if srcCount != 0 || findingCount != 1 {
		t.Fatalf("expected source event pruned (0) and CRITICAL finding preserved (1), got src=%d finding=%d", srcCount, findingCount)
	}

	refsAfter, err := s.InspectFindingEvidence(ctx, findingID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refsAfter) != 1 || refsAfter[0].EvidenceState != EvidenceStatePrunedUnexported || refsAfter[0].LossReason != "QUOTA_PRUNED_FINDING_EVIDENCE" {
		t.Fatalf("expected PRUNED_UNEXPORTED ref with explicit loss reason, got %+v", refsAfter)
	}

	summary, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.EvidenceLossTotal == 0 {
		t.Fatalf("expected EvidenceLossTotal > 0, got %+v", summary)
	}
	foundEvidenceRange := false
	for _, r := range summary.Ranges {
		if r.LossKind == LossKindQuotaPrunedEvidence {
			for _, rf := range r.RelatedFindingIDs {
				if rf == findingID {
					foundEvidenceRange = true
				}
			}
		}
	}
	if !foundEvidenceRange {
		t.Fatalf("expected LossKindQuotaPrunedEvidence range referencing %s, got %+v", findingID, summary.Ranges)
	}
	if rec.countState(health.StorageStateEvidenceLoss) == 0 {
		t.Fatalf("expected StorageStateEvidenceLoss health signal emitted, got %+v", rec.snapshot())
	}
}

func TestStorage_EvidenceLossAndAccounting_PersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "restart_persist.db")

	s1 := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}

	srcID := makeValidUUID(101)
	findingID := makeValidUUID(102)
	legacySrcID := makeValidUUID(103)
	legacyFindingID := makeValidUUID(104)

	if err := s1.Store(ctx, makeValidCanonicalEvent(101, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": strings.Repeat("A", 2048)})); err != nil {
		t.Fatal(err)
	}
	if err := s1.Store(ctx, makeValidCanonicalEvent(102, "tenant-01", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []string{srcID},
	})); err != nil {
		t.Fatal(err)
	}

	// Simulate pre-existing legacy finding row written directly without finding_evidence_refs entry.
	legacyEv := makeValidCanonicalEvent(104, "tenant-01", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"source_event_id":    legacySrcID,
		"evidence_event_ids": []string{legacySrcID},
	})
	rawLegacy, _ := legacyEv.Serialize()
	if _, err := s1.db.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, 999999, 'CRITICAL', ?, 'PENDING')`,
		legacyFindingID, s1.deviceID, string(rawLegacy)); err != nil {
		t.Fatal(err)
	}

	// Trigger pruning of srcID.
	pad := strings.Repeat("Z", 16*1024)
	for i := 200; i < 275; i++ {
		if err := s1.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
	}

	preSummary, err := s1.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if preSummary.DroppedTotal == 0 || preSummary.EvidenceLossTotal == 0 {
		t.Fatalf("expected non-zero pre-restart dropped and evidence loss totals, got %+v", preSummary)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart storage on same DB file and attach fresh health recorder.
	s2 := NewSQLiteStorage(dbPath, "", 512*1024)
	rec := &mockSignalRecorder{}
	s2.SetHealthNotifier(rec)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	postSummary, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if postSummary.DroppedTotal != preSummary.DroppedTotal ||
		postSummary.DroppedInfo != preSummary.DroppedInfo ||
		postSummary.EvidenceLossTotal != preSummary.EvidenceLossTotal ||
		len(postSummary.Ranges) != len(preSummary.Ranges) {
		t.Fatalf("restart altered durable loss accounting: before=%+v after=%+v", preSummary, postSummary)
	}

	refs, err := s2.InspectFindingEvidence(ctx, findingID)
	if err != nil || len(refs) != 1 || refs[0].EvidenceState != EvidenceStatePrunedUnexported {
		t.Fatalf("expected PRUNED_UNEXPORTED preserved across restart, got refs=%+v err=%v", refs, err)
	}

	// Verify Init() backfilled legacy finding evidence ref cleanly and marked missing source.
	legacyRefs, err := s2.InspectFindingEvidence(ctx, legacyFindingID)
	if err != nil || len(legacyRefs) != 1 || legacyRefs[0].EvidenceState != EvidenceStateSourceMissing {
		t.Fatalf("expected legacy finding backfilled with SOURCE_NOT_IN_EVENTS, got refs=%+v err=%v", legacyRefs, err)
	}
}

func TestStorage_RejectedBeforeCommit_DurableAndIdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rejected_before_commit.db")
	// 256 KiB tiny quota so protected CRITICAL rows quickly force STORAGE_EMERGENCY.
	s1 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}

	pad := strings.Repeat("C", 16*1024)
	for i := 1; i <= 25; i++ {
		if err := s1.Store(ctx, makeValidCanonicalEvent(i, "tenant-ot", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatalf("store protected CRITICAL %d failed: %v", i, err)
		}
	}

	// Retry the exact same rejected event ID 3 times: must reject cleanly and dedup to 1 rejected count.
	rej1 := makeValidCanonicalEvent(901, "tenant-ot", "modbus", "telemetry", "INFO", map[string]interface{}{"val": 1})
	for attempt := 0; attempt < 3; attempt++ {
		err := s1.Store(ctx, rej1)
		if !errors.Is(err, ErrStoreFailedBeforeCommit) {
			t.Fatalf("expected ErrStoreFailedBeforeCommit on emergency INFO attempt %d, got %v", attempt, err)
		}
	}
	// Second distinct rejected event ID increments counter to 2.
	rej2 := makeValidCanonicalEvent(902, "tenant-ot", "modbus", "telemetry", "INFO", map[string]interface{}{"val": 2})
	if err := s1.Store(ctx, rej2); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit on rej2, got %v", err)
	}

	sum1, err := s1.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum1.RejectedBeforeCommitTotal != 2 {
		t.Fatalf("expected RejectedBeforeCommitTotal == 2 (deduped retry of rej1 + rej2), got %d (%+v)", sum1.RejectedBeforeCommitTotal, sum1.Ranges)
	}
	_ = s1.Close()

	// Verify persistence across restart.
	s2 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	sum2, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.RejectedBeforeCommitTotal != 2 {
		t.Fatalf("expected RejectedBeforeCommitTotal == 2 after restart, got %d", sum2.RejectedBeforeCommitTotal)
	}
	foundRange := false
	for _, r := range sum2.Ranges {
		if r.LossKind == LossKindRejectedBeforeCommit && r.TenantID == "tenant-ot" && r.Source == "modbus" && r.EventCount == 2 {
			foundRange = true
		}
	}
	if !foundRange {
		t.Fatalf("expected durable REJECTED_BEFORE_COMMIT range for tenant-ot/modbus with count=2, got %+v", sum2.Ranges)
	}
}

func TestStorage_LossAccounting_RemoveEventExcludedAndHonestMissingStatus(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "remove_excluded.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ev1 := makeValidCanonicalEvent(1, "tenant-01", "fs", "file", "INFO", nil)
	ev2 := makeValidCanonicalEvent(2, "tenant-01", "fs", "file", "INFO", nil)
	find2 := makeValidCanonicalEvent(3, "tenant-01", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []string{ev2.EventID},
	})
	for _, ev := range []*events.CanonicalEvent{ev1, ev2, find2} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	// Normal HTTP 202 removal via RemoveEvent MUST NOT create loss records or increment dropped counters.
	if err := s.RemoveEvent(ctx, ev1.EventID); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveEvent(ctx, ev2.EventID); err != nil {
		t.Fatal(err)
	}

	summary, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.DroppedTotal != 0 || summary.RejectedBeforeCommitTotal != 0 || summary.EvidenceLossTotal != 0 || len(summary.Ranges) != 0 {
		t.Fatalf("RemoveEvent must never count as telemetry loss, got %+v", summary)
	}

	refs, err := s.InspectFindingEvidence(ctx, find2.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].EvidenceState != EvidenceStateForwardedAcked {
		t.Fatalf("expected FORWARDED_ACKED for ACKed evidence, got %+v", refs)
	}

	// Missing scan status must fail honestly with ErrScanStatusNotFound (never spoof clean/no-findings).
	if _, err := s.GetScanStatusRecord(ctx, "tenant-01", makeValidUUID(999999)); !errors.Is(err, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound for missing status, got %v", err)
	}
}

func TestStorage_LossAccounting_BoundedRangesCoalescingAndSaturation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bounded_ranges.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Part 1: Contiguous sequence pruning from the same tenant/source/severity coalesces into a single range row.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 40; i++ {
		ev := makeValidCanonicalEvent(i, "tenant-coal", "same-source", "file", "INFO", nil)
		raw, _ := ev.Serialize()
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for {
		n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 15)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	sumCoal, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sumCoal.Ranges) != 1 || sumCoal.Ranges[0].SeqStart != 1 || sumCoal.Ranges[0].SeqEnd != 40 || sumCoal.Ranges[0].EventCount != 40 {
		t.Fatalf("expected contiguous pruning to coalesce into 1 range [1..40] count=40, got %+v", sumCoal.Ranges)
	}

	// Part 2: Fragment across >256 distinct (tenant, source) keys and verify table remains bounded <= maxLossRangeRows (256)
	// with LossLedgerSaturated=true and exact preserved event_count sum.
	tx2, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 300; i++ {
		ev := makeValidCanonicalEvent(1000+i, "tenant-frag", fmt.Sprintf("distinct-src-%03d", i), "file", "INFO", nil)
		raw, _ := ev.Serialize()
		if _, err := tx2.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, 1000+i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	for {
		n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 32)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}

	sumSat, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sumSat.LossLedgerSaturated {
		t.Fatalf("expected LossLedgerSaturated=true after >%d distinct ranges", maxLossRangeRows)
	}
	if sumSat.AttributionDegraded {
		t.Fatalf("expected AttributionDegraded=false when unique streams fit in attribution_rollups (<= %d)", maxAttributionRollupRows)
	}
	if len(sumSat.Ranges) > maxLossRangeRows {
		t.Fatalf("expected bounded ranges <= %d, got %d", maxLossRangeRows, len(sumSat.Ranges))
	}
	if len(sumSat.AttributionRollups) != 45 {
		t.Fatalf("expected 45 unique source streams promoted to AttributionRollups preserving exact attribution, got %d", len(sumSat.AttributionRollups))
	}
	var sumAll int64
	for _, r := range sumSat.Ranges {
		sumAll += r.EventCount
		if r.TenantID == "<SATURATED_MULTIPLE>" || r.Source == "<SATURATED_MULTIPLE>" {
			t.Fatalf("unexpected legacy <SATURATED_MULTIPLE> placeholder in range: %+v", r)
		}
	}
	for _, ar := range sumSat.AttributionRollups {
		sumAll += ar.EventCount
		if ar.TenantID != "tenant-coal" && ar.TenantID != "tenant-frag" {
			t.Fatalf("unexpected tenant in rollup: %+v", ar)
		}
	}
	for _, ov := range sumSat.UnattributedOverflow {
		sumAll += ov.EventCount
	}
	if sumSat.DroppedTotal != 340 || sumAll != 340 {
		t.Fatalf("expected exact preserved loss total 340 across DroppedTotal (%d) and SUM(ranges+rollups+overflow) (%d)", sumSat.DroppedTotal, sumAll)
	}
}

func TestStorage_HealthSignals_PruningToRecoveredAndAntiFlooding(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_recover.db")
	// 1 MiB quota gives a ~104 KiB hysteresis band between 90% target (943,718 B) and 100% hard cap (1,048,576 B).
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)

	// Seed protected CRITICAL baseline strictly inside [90% target, 97% quota] so pruning INFO leaves
	// footprint inside that hysteresis band (sustained PRUNING without immediate <90% recovery bounce).
	pad := strings.Repeat("P", 16*1024)
	var ids []string
	seq := 1
	for {
		ev := makeValidCanonicalEvent(seq, "tenant-01", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})
		ids = append(ids, ev.EventID)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		seq++
		s.mu.Lock()
		fp, _, _ := s.compactLocked(ctx)
		s.mu.Unlock()
		if fp.physicalTotal >= 960*1024 {
			break
		}
	}

	// Push past 1 MiB with prunable INFO events -> triggers steady-state PRUNING.
	for j := 0; j < 10; j++ {
		ev := makeValidCanonicalEvent(seq, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})
		seq++
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if s.HealthState() != health.StorageStatePruning {
		t.Fatalf("expected HealthState PRUNING, got %s (signals=%+v)", s.HealthState(), rec.snapshot())
	}
	if rec.countState(health.StorageStatePruning) != 1 {
		t.Fatalf("expected exactly 1 deduplicated PRUNING signal, got %d (%+v)", rec.countState(health.StorageStatePruning), rec.snapshot())
	}
	// Repeat INFO overflow while CRITICAL baseline stays > 90% target: must remain PRUNING without duplicate PRUNING alerts.
	for j := 0; j < 8; j++ {
		ev := makeValidCanonicalEvent(seq, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})
		seq++
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if rec.countState(health.StorageStatePruning) != 1 {
		t.Fatalf("expected PRUNING signal anti-flooding to keep count=1, got %d (%+v)", rec.countState(health.StorageStatePruning), rec.snapshot())
	}

	// Ack & remove CRITICAL events + insert one small INFO event so Phase 1 compaction reclaims freed pages and recovers.
	for _, id := range ids {
		_ = s.RemoveEvent(ctx, id)
	}
	if err := s.Store(ctx, makeValidCanonicalEvent(9999, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"ok": true})); err != nil {
		t.Fatal(err)
	}

	if s.HealthState() != health.StorageStateNormal {
		t.Fatalf("expected HealthState NORMAL after recovery, got %s", s.HealthState())
	}
	if rec.countState(health.StorageStateRecovered) != 1 {
		t.Fatalf("expected exactly 1 RECOVERED signal, got %d (%+v)", rec.countState(health.StorageStateRecovered), rec.snapshot())
	}

	var pressureState sql.NullString
	_ = s.db.QueryRowContext(ctx, `SELECT storage_pressure_state FROM agent_state WHERE id = 1`).Scan(&pressureState)
	if pressureState.String != "OK" {
		t.Fatalf("expected DB storage_pressure_state='OK' after recovery, got %q", pressureState.String)
	}

	// Subsequent normal writes must NOT flood RECOVERED again.
	for i := 10000; i <= 10005; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "fs", "file", "INFO", nil)); err != nil {
			t.Fatal(err)
		}
	}
	if rec.countState(health.StorageStateRecovered) != 1 {
		t.Fatalf("expected RECOVERED count to remain 1, got %d", rec.countState(health.StorageStateRecovered))
	}
}

func TestStorage_HealthSignals_PruningToEmergencyAndRejectedEpisode(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_emergency.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rec := &mockSignalRecorder{}
	s.SetHealthNotifier(rec)

	// Stage 1: Hold protected CRITICAL baseline inside [90% target, 97% quota] + push INFO past quota -> clean NORMAL -> PRUNING.
	pad := strings.Repeat("H", 16*1024)
	var critIDs []string
	seq := 1
	for {
		ev := makeValidCanonicalEvent(seq, "tenant-01", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})
		critIDs = append(critIDs, ev.EventID)
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		seq++
		s.mu.Lock()
		fp, _, _ := s.compactLocked(ctx)
		s.mu.Unlock()
		if fp.physicalTotal >= 960*1024 {
			break
		}
	}
	for j := 0; j < 10; j++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(seq, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
		seq++
	}
	if rec.countState(health.StorageStatePruning) != 1 || s.HealthState() != health.StorageStatePruning {
		t.Fatalf("expected Stage 1 steady PRUNING state/signal, got state=%s signals=%+v", s.HealthState(), rec.snapshot())
	}

	// Stage 2: Fill more protected CRITICAL events past 1 MiB until PRUNING -> EMERGENCY.
	for j := 0; j < 8; j++ {
		ev := makeValidCanonicalEvent(seq, "tenant-01", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})
		critIDs = append(critIDs, ev.EventID)
		seq++
		if err := s.Store(ctx, ev); err != nil {
			t.Fatalf("CRITICAL write should be protected: %v", err)
		}
	}
	if s.HealthState() != health.StorageStateEmergency {
		t.Fatalf("expected HealthState EMERGENCY, got %s", s.HealthState())
	}
	if rec.countState(health.StorageStateEmergency) != 1 {
		t.Fatalf("expected 1 EMERGENCY transition signal, got %d (%+v)", rec.countState(health.StorageStateEmergency), rec.snapshot())
	}

	// Stage 3: Multiple rejected INFO writes in one episode emit only 1 REJECTED_BEFORE_COMMIT signal (anti-flood).
	for i := 200; i < 205; i++ {
		err := s.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "modbus", "telemetry", "INFO", nil))
		if !errors.Is(err, ErrStoreFailedBeforeCommit) {
			t.Fatalf("expected ErrStoreFailedBeforeCommit on event %d during emergency, got %v", i, err)
		}
	}
	if rec.countState(health.StorageStateRejected) != 1 {
		t.Fatalf("expected deduplicated 1 REJECTED_BEFORE_COMMIT alert per episode, got %d", rec.countState(health.StorageStateRejected))
	}

	// Verify clearing space triggers RECOVERED cleanly (even from EMERGENCY) via normal Store Phase 1 compaction.
	for _, id := range critIDs {
		_ = s.RemoveEvent(ctx, id)
	}
	if err := s.Store(ctx, makeValidCanonicalEvent(300, "tenant-01", "fs", "file", "INFO", nil)); err != nil {
		t.Fatal(err)
	}
	if rec.countState(health.StorageStateRecovered) != 1 {
		t.Fatalf("expected RECOVERED after EMERGENCY cleared, got %+v", rec.snapshot())
	}
}

func TestStorage_HealthSignals_NonBlockingAndDeadlockFree(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_nonblocking.db")
	s := NewSQLiteStorage(dbPath, "", 384*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Wrap a size-1 buffered health.Manager whose channel intentionally fills without a consumer,
	// AND verify Notify executes strictly outside SQLiteStorage.mu by re-entering methods that acquire s.mu.
	ch := make(chan *health.Signal, 1)
	mgr := health.NewManager("dev", "tenant-01", "site-01", ch)

	reentrantOK := make(chan bool, 10)
	reentrantSpy := &mockSignalRecorder{
		onNotify: func(sig *health.Signal) error {
			// These methods acquire s.mu / db handles; holding s.mu across Notify would deadlock.
			_ = s.HealthState()
			_ = s.MigrationStatusSnapshot()
			if _, err := s.InspectLossSummary(ctx); err != nil {
				return err
			}
			select {
			case reentrantOK <- true:
			default:
			}
			return mgr.Notify(sig)
		},
	}
	s.SetHealthNotifier(reentrantSpy)

	// Force multiple signals (> cap 1) to verify channel overflow records DeliveryFailures without hanging or crashing.
	pad := strings.Repeat("D", 16*1024)
	for i := 1; i <= 35; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
	}
	for i := 100; i <= 130; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
	}
	// Trigger rejected signal so channel overflows (> 1 signal buffered).
	_ = s.Store(ctx, makeValidCanonicalEvent(200, "tenant-01", "fs", "file", "INFO", nil))

	if len(reentrantOK) == 0 {
		t.Fatalf("expected health notifier invoked without deadlock")
	}
	if s.HealthDeliveryFailures() == 0 || mgr.DeliveryFailures() == 0 {
		t.Fatalf("expected non-zero DeliveryFailures on full health channel, got storage=%d mgr=%d",
			s.HealthDeliveryFailures(), mgr.DeliveryFailures())
	}
}

func TestStorage_ScanStatus_SustainedQuotaPressureReclaimsOldInfo(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "scan_status_reclaim.db")
	s := NewSQLiteStorage(dbPath, "", 512*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Preload old prunable INFO events so DB hovers near 512 KiB.
	pad := strings.Repeat("Q", 8192)
	for i := 1; i <= 55; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(i, "tenant-01", "fs", "file", "INFO", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
	}

	// Now issue sustained StoreScanStatus writes (with NO further Store calls).
	reason1 := "rule-eval-note-1-" + strings.Repeat("a", 183)
	reason2 := "rule-eval-note-2-" + strings.Repeat("b", 183)
	reason3 := "rule-eval-note-3-" + strings.Repeat("c", 183)
	for i := 1; i <= 250; i++ {
		status := "COMPLETE_NO_FINDINGS"
		if i%25 == 0 {
			status = "COMPLETE_WITH_FINDINGS"
		}
		err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
			SourceEventID:  makeValidUUID(10000 + i),
			TenantID:       "tenant-01",
			Status:         status,
			TotalRules:     64,
			RulesEvaluated: 64,
			FindingsCount:  map[string]int{"COMPLETE_WITH_FINDINGS": 1}[status],
			PartialReasons: []string{reason1, reason2, reason3},
			DurationMS:     4,
		})
		if err != nil {
			t.Fatalf("StoreScanStatus %d failed unexpectedly under INFO reclaim budget: %v", i, err)
		}
	}

	summary, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.DroppedInfo == 0 {
		t.Fatalf("expected StoreScanStatus sustained pressure to prune old INFO events, got %+v", summary)
	}

	// Verify persisted scan status is retrievable via GetScanStatusRecord.
	got, err := s.GetScanStatusRecord(ctx, "tenant-01", makeValidUUID(10025))
	if err != nil || got.Status != "COMPLETE_WITH_FINDINGS" || got.FindingsCount != 1 {
		t.Fatalf("expected persisted scan status COMPLETE_WITH_FINDINGS, got rec=%+v err=%v", got, err)
	}
}

func TestStorage_LegacyMigration_InsufficientSpacePreservesDBAndRecovers(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "legacy_low_space.db")

	// Build genuine legacy auto_vacuum=0 DB with non-trivial rows (INFO + CRITICAL).
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"PRAGMA auto_vacuum = NONE;",
		"PRAGMA journal_mode = WAL;",
		`CREATE TABLE events (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			seq_no INTEGER NOT NULL,
			severity TEXT NOT NULL,
			payload TEXT NOT NULL,
			state TEXT NOT NULL,
			attempt_count INTEGER DEFAULT 0,
			next_attempt_at DATETIME,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(device_id, seq_no)
		);`,
	} {
		if _, err := rawDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 20; i++ {
		sev := "INFO"
		if i == 20 {
			sev = "CRITICAL"
		}
		ev := makeValidCanonicalEvent(i, "tenant-legacy", "plc", "telemetry", sev, map[string]interface{}{"pad": strings.Repeat("L", 2048)})
		b, _ := ev.Serialize()
		if _, err := rawDB.Exec(`INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy-dev', ?, ?, ?, 'PENDING')`,
			ev.EventID, i, sev, string(b)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = rawDB.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
	_ = rawDB.Close()

	// Attempt Init with tiny mocked disk space (1024 B): MUST fail safely with ErrMigrationInsufficientSpace.
	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	s1.testFreeSpaceFn = func(string) (uint64, error) { return 1024, nil }
	err = s1.Init(ctx)
	if !errors.Is(err, ErrMigrationInsufficientSpace) {
		t.Fatalf("expected ErrMigrationInsufficientSpace, got %v", err)
	}
	migBlocked := s1.MigrationStatusSnapshot()
	if migBlocked.Status != "BLOCKED_INSUFFICIENT_SPACE" {
		t.Fatalf("expected status BLOCKED_INSUFFICIENT_SPACE, got %+v", migBlocked)
	}

	// Verify NO .corrupt rename happened and legacy DB still has auto_vacuum=0 and all 20 events intact.
	matches, _ := filepath.Glob(dbPath + ".corrupt*")
	if len(matches) != 0 {
		t.Fatalf("insufficient space migration MUST NOT quarantine DB as corrupt: %v", matches)
	}
	verifyDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var autoVac, evCount int
	_ = verifyDB.QueryRow("PRAGMA auto_vacuum;").Scan(&autoVac)
	_ = verifyDB.QueryRow("SELECT COUNT(*) FROM events").Scan(&evCount)
	_ = verifyDB.Close()
	if autoVac != 0 || evCount != 20 {
		t.Fatalf("expected untouched legacy DB (auto_vacuum=0, events=20), got autoVac=%d evCount=%d", autoVac, evCount)
	}

	// Retry Init once disk space is freed (testFreeSpaceFn == nil -> real host free space).
	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatalf("expected automatic recovery migration once space freed, got %v", err)
	}
	defer s2.Close()

	migDone := s2.MigrationStatusSnapshot()
	if migDone.Status != "MIGRATED_INCREMENTAL" {
		t.Fatalf("expected migration MIGRATED_INCREMENTAL after recovery, got %+v", migDone)
	}
	var newAutoVac, finalEvents int
	var persistedStatus string
	_ = s2.db.QueryRow("PRAGMA auto_vacuum;").Scan(&newAutoVac)
	_ = s2.db.QueryRow("SELECT COUNT(*) FROM events").Scan(&finalEvents)
	_ = s2.db.QueryRow("SELECT migration_status FROM agent_state WHERE id = 1").Scan(&persistedStatus)
	if newAutoVac != 2 || finalEvents != 20 || persistedStatus != "MIGRATED_INCREMENTAL" {
		t.Fatalf("expected post-recovery auto_vacuum=2, 20 events, persisted MIGRATED_INCREMENTAL; got autoVac=%d events=%d status=%q",
			newAutoVac, finalEvents, persistedStatus)
	}
}

func TestStorage_LegacyMigration_BusyWALPreservesDBAndRecovers(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "legacy_busy_wal.db")

	writerDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"PRAGMA auto_vacuum = NONE;",
		"PRAGMA journal_mode = WAL;",
		"PRAGMA wal_autocheckpoint = 0;",
		`CREATE TABLE events (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			seq_no INTEGER NOT NULL,
			severity TEXT NOT NULL,
			payload TEXT NOT NULL,
			state TEXT NOT NULL,
			attempt_count INTEGER DEFAULT 0,
			next_attempt_at DATETIME,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			UNIQUE(device_id, seq_no)
		);`,
	} {
		if _, err := writerDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	ev1 := makeValidCanonicalEvent(1, "tenant-wal", "plc", "telemetry", "INFO", nil)
	b1, _ := ev1.Serialize()
	if _, err := writerDB.Exec(`INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy-dev', 1, 'INFO', ?, 'PENDING')`,
		ev1.EventID, string(b1)); err != nil {
		t.Fatal(err)
	}

	// Hold an active external WAL read snapshot while another frame is appended to WAL.
	readerDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	readerTx, err := readerDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var seenBefore int
	if err := readerTx.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&seenBefore); err != nil {
		t.Fatal(err)
	}

	// Write one more event in WAL ahead of readerTx's snapshot so wal_checkpoint(TRUNCATE) must report busy!=0.
	ev2 := makeValidCanonicalEvent(2, "tenant-wal", "plc", "telemetry", "CRITICAL", nil)
	b2, _ := ev2.Serialize()
	if _, err := writerDB.Exec(`INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy-dev', 2, 'CRITICAL', ?, 'PENDING')`,
		ev2.EventID, string(b2)); err != nil {
		t.Fatal(err)
	}
	_ = writerDB.Close()

	// Migration must fail safely with ErrMigrationBusyWAL without quarantining DB.
	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	err = s1.Init(ctx)
	if !errors.Is(err, ErrMigrationBusyWAL) {
		_ = readerTx.Rollback()
		_ = readerDB.Close()
		t.Fatalf("expected ErrMigrationBusyWAL when active WAL reader holds lock, got %v", err)
	}
	if s1.MigrationStatusSnapshot().Status != "BLOCKED_BUSY_WAL" {
		_ = readerTx.Rollback()
		_ = readerDB.Close()
		t.Fatalf("expected BLOCKED_BUSY_WAL status, got %+v", s1.MigrationStatusSnapshot())
	}
	if matches, _ := filepath.Glob(dbPath + ".corrupt*"); len(matches) != 0 {
		_ = readerTx.Rollback()
		_ = readerDB.Close()
		t.Fatalf("busy WAL block MUST NOT rename DB as corrupt: %v", matches)
	}

	// Release external WAL reader and verify clean recovery on next Init.
	_ = readerTx.Rollback()
	_ = readerDB.Close()

	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatalf("expected clean migration recovery once WAL reader closed, got %v", err)
	}
	defer s2.Close()

	var autoVac, evCount int
	_ = s2.db.QueryRow("PRAGMA auto_vacuum;").Scan(&autoVac)
	_ = s2.db.QueryRow("SELECT COUNT(*) FROM events").Scan(&evCount)
	if autoVac != 2 || evCount != 2 || s2.MigrationStatusSnapshot().Status != "MIGRATED_INCREMENTAL" {
		t.Fatalf("expected auto_vacuum=2, events=2, MIGRATED_INCREMENTAL; got autoVac=%d events=%d status=%+v",
			autoVac, evCount, s2.MigrationStatusSnapshot())
	}
}
