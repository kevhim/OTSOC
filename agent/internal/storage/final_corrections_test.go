package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

func seedEmergencyStorage(t *testing.T, s *SQLiteStorage, quotaBytes int64) {
	t.Helper()
	ctx := context.Background()
	pad := strings.Repeat("C", 16*1024)
	for i := 1; i <= 40; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(50000+i, "tenant-crit", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatalf("failed to seed critical event %d: %v", i, err)
		}
		if s.HealthState() == health.StorageStateEmergency {
			return
		}
	}
	if s.HealthState() != health.StorageStateEmergency {
		// Push one INFO write to force EMERGENCY check if CRITICAL loop landed right below edge.
		_ = s.Store(ctx, makeValidCanonicalEvent(50999, "tenant-crit", "plc", "telemetry", "INFO", map[string]interface{}{"pad": pad}))
	}
}

func TestStorage_RejectedBeforeCommit_TxFailureAndUncertainCommit(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rejected_tx_uncertain.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seedEmergencyStorage(t, s, 256*1024)

	// 1. Pre-commit TX failure MUST rollback without poisoning dedup state.
	s.testFaultInjectRejectedCommit = func() error { return errors.New("simulated pre-commit write fail") }
	rejEv1 := makeValidCanonicalEvent(60001, "tenant-r1", "modbus", "telemetry", "INFO", nil)
	err := s.Store(ctx, rejEv1)
	if !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected ErrStoreFailedBeforeCommit, got %v", err)
	}
	sumFail, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumFail.RejectedBeforeCommitTotal != 0 || len(sumFail.RecentRejectedEvents) != 0 {
		t.Fatalf("expected aborted rejection tx to leave 0 durable count/identities, got %+v", sumFail)
	}

	// 2. Retry after tx failure recovers: commits ONCE with exact metadata and SeqStart=0/SeqEnd=0.
	s.testFaultInjectRejectedCommit = nil
	if err := s.Store(ctx, rejEv1); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected emergency rejection on retry, got %v", err)
	}
	sumOk, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumOk.RejectedBeforeCommitTotal != 1 || len(sumOk.RecentRejectedEvents) != 1 || sumOk.RecentRejectedEvents[0].EventID != rejEv1.EventID {
		t.Fatalf("expected exact 1 durable rejected event after retry, got %+v", sumOk)
	}
	for _, r := range sumOk.Ranges {
		if r.LossKind == LossKindRejectedBeforeCommit && (r.SeqStart != 0 || r.SeqEnd != 0 || r.TenantID != "tenant-r1" || r.Source != "modbus") {
			t.Fatalf("rejected event must preserve tenant/source without fabricated seq numbers, got %+v", r)
		}
	}

	// 3. Commit uncertainty: commit SUCCEEDS on disk while caller receives ErrStoreUncertain.
	//    Retry of rejEv2 MUST remain idempotent (total == 2, never 3).
	rejEv2 := makeValidCanonicalEvent(60002, "tenant-r1", "modbus", "telemetry", "WARNING", nil)
	s.testPostCommitRejectedErr = func() error { return errors.New("io sync timeout after disk commit") }
	_ = s.Store(ctx, rejEv2)
	s.testPostCommitRejectedErr = nil
	_ = s.Store(ctx, rejEv2)

	sumUnc, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumUnc.RejectedBeforeCommitTotal != 2 {
		t.Fatalf("expected committed-uncertain retry to remain idempotent at count=2, got %d", sumUnc.RejectedBeforeCommitTotal)
	}

	// 4. Restart and retry both rejected events: counts remain 2!
	_ = s.Close()
	s2 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	_ = s2.Store(ctx, rejEv1)
	_ = s2.Store(ctx, rejEv2)

	sumRestart, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumRestart.RejectedBeforeCommitTotal != 2 || len(sumRestart.RecentRejectedEvents) != 2 {
		t.Fatalf("expected restart retry idempotency (total=2, recent=2), got %+v", sumRestart)
	}
}

func TestStorage_RejectedBeforeCommit_DedupEvictionAndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rejected_eviction.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seedEmergencyStorage(t, s, 256*1024)

	// Record full dedup window (256 distinct rejected events).
	for i := 1; i <= maxRecentRejectedDedup; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(70000+i, "tenant-dedup", "fs", "file", "INFO", nil)); !errors.Is(err, ErrStoreFailedBeforeCommit) {
			t.Fatalf("expected rejection for %d, got %v", i, err)
		}
	}
	_ = s.Close()

	s2 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	// Ev-1 still inside 256-entry window across restart -> idempotent!
	_ = s2.Store(ctx, makeValidCanonicalEvent(70001, "tenant-dedup", "fs", "file", "INFO", nil))
	sumPreEvict, _ := s2.InspectLossSummary(ctx)
	if sumPreEvict.RejectedBeforeCommitTotal != int64(maxRecentRejectedDedup) || sumPreEvict.RejectedDedupEvictedTotal != 0 {
		t.Fatalf("expected 256 total / 0 evicted before window overflow, got %+v", sumPreEvict)
	}

	// Reject 10 additional events (70257..70266) -> evicts 10 oldest IDs cleanly bounding dedup table to 256 rows.
	for i := 1; i <= 10; i++ {
		_ = s2.Store(ctx, makeValidCanonicalEvent(70256+i, "tenant-dedup", "fs", "file", "INFO", nil))
	}

	// Retry still-windowed 70266 (idempotent), then evicted oldest 70001 (new bounded-window count).
	_ = s2.Store(ctx, makeValidCanonicalEvent(70266, "tenant-dedup", "fs", "file", "INFO", nil))
	sumMid, _ := s2.InspectLossSummary(ctx)
	if sumMid.RejectedBeforeCommitTotal != 266 || sumMid.RejectedDedupEvictedTotal != 10 || len(sumMid.RecentRejectedEvents) != maxRecentRejectedDedup {
		t.Fatalf("unexpected eviction metrics: %+v", sumMid)
	}

	_ = s2.Store(ctx, makeValidCanonicalEvent(70001, "tenant-dedup", "fs", "file", "INFO", nil))
	sumPost, _ := s2.InspectLossSummary(ctx)
	if sumPost.RejectedBeforeCommitTotal != 267 || len(sumPost.RecentRejectedEvents) != maxRecentRejectedDedup {
		t.Fatalf("expected evicted oldest event retry to increment to 267 while keeping table capped at 256, got %+v", sumPost)
	}
}

func TestStorage_RejectedBeforeCommit_PostEvictionReplayIncrementsCount(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rejected_post_evict_replay.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seedEmergencyStorage(t, s, 256*1024)

	// Fill 256-entry window + 1 eviction -> evicts 80001.
	for i := 1; i <= maxRecentRejectedDedup+1; i++ {
		if err := s.Store(ctx, makeValidCanonicalEvent(80000+i, "tenant-ev", "modbus", "telemetry", "INFO", nil)); !errors.Is(err, ErrStoreFailedBeforeCommit) {
			t.Fatalf("expected ErrStoreFailedBeforeCommit at %d, got %v", i, err)
		}
	}
	_ = s.Close()

	s2 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	evictedEv := makeValidCanonicalEvent(80001, "tenant-ev", "modbus", "telemetry", "INFO", nil)
	if err := s2.Store(ctx, evictedEv); !errors.Is(err, ErrStoreFailedBeforeCommit) {
		t.Fatalf("expected post-eviction replay rejection, got %v", err)
	}
	sumAfterReplay, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var rejRangeCount int64
	for _, r := range sumAfterReplay.Ranges {
		if r.LossKind == LossKindRejectedBeforeCommit && r.TenantID == "tenant-ev" {
			rejRangeCount += r.EventCount
		}
	}
	if sumAfterReplay.RejectedBeforeCommitTotal != int64(maxRecentRejectedDedup+2) || rejRangeCount != int64(maxRecentRejectedDedup+2) {
		t.Fatalf("expected post-eviction replay to increment total and range count to %d, got total=%d range=%d",
			maxRecentRejectedDedup+2, sumAfterReplay.RejectedBeforeCommitTotal, rejRangeCount)
	}
	if sumAfterReplay.RejectedDedupEvictedTotal != 2 {
		t.Fatalf("expected re-insertion of 80001 to evict one more window slot (evicted=2), got %d", sumAfterReplay.RejectedDedupEvictedTotal)
	}

	// Immediate second replay while 80001 is back inside the 256-entry window MUST deduplicate again.
	_ = s2.Store(ctx, evictedEv)
	sumSecondReplay, _ := s2.InspectLossSummary(ctx)
	if sumSecondReplay.RejectedBeforeCommitTotal != int64(maxRecentRejectedDedup+2) {
		t.Fatalf("expected immediate duplicate within refreshed window to stay idempotent at %d, got %d",
			maxRecentRejectedDedup+2, sumSecondReplay.RejectedBeforeCommitTotal)
	}
}

func TestStorage_LossAccounting_MultiTenantMultiSourceAttributionAndDegradation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "multi_tenant_sat.db")
	s := NewSQLiteStorage(dbPath, "", 1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Phase A: Insert 290 unique (tenant, source) streams (>256 telemetry_loss_ranges, <=256 AttributionRollups overflow!).
	// Wait: 256 stay in telemetry_loss_ranges, 34 promote to telemetry_loss_attribution_rollups -> AttributionDegraded == false!
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var baseFindIDs []string
	for k := 1; k <= 20; k++ {
		baseFindIDs = append(baseFindIDs, makeValidUUID(900000+k))
	}
	for i := 1; i <= 290; i++ {
		tenant := "tenant-A"
		if i%2 == 0 {
			tenant = "tenant-B"
		}
		ev := makeValidCanonicalEvent(1000+i, tenant, fmt.Sprintf("src-%03d", i), "telemetry", "INFO", nil)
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
		n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 50)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}

	sumA, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sumA.LossLedgerSaturated || sumA.AttributionDegraded {
		t.Fatalf("expected LossLedgerSaturated=true & AttributionDegraded=false for 290 streams, got sat=%v deg=%v", sumA.LossLedgerSaturated, sumA.AttributionDegraded)
	}
	if len(sumA.AttributionRollups) != 34 {
		t.Fatalf("expected 34 streams in AttributionRollups, got %d", len(sumA.AttributionRollups))
	}
	var sumCountA int64
	for _, r := range sumA.Ranges {
		sumCountA += r.EventCount
		if r.TenantID != "tenant-A" && r.TenantID != "tenant-B" {
			t.Fatalf("invalid merged tenant in ranges: %+v", r)
		}
	}
	for _, ar := range sumA.AttributionRollups {
		sumCountA += ar.EventCount
		if ar.TenantID != "tenant-A" && ar.TenantID != "tenant-B" {
			t.Fatalf("invalid tenant in rollups: %+v", ar)
		}
	}
	if sumCountA != 290 || sumA.DroppedTotal != 290 {
		t.Fatalf("expected exact count 290, got sumCount=%d dropped=%d", sumCountA, sumA.DroppedTotal)
	}

	// Phase B: Add 280 MORE unique (tenant, source) streams (570 total > 256+256) AND >16 finding refs on one folded stream
	// to forceAttributionDegraded=true into telemetry_loss_unattributed_overflow with FindingIDsTruncated=true.
	tx2, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Seed source with an ACTIVE finding list (>16 findings referencing it!)
	multiEv := makeValidCanonicalEvent(2000, "tenant-C", "src-heavy", "telemetry", "INFO", nil)
	multiRaw, _ := multiEv.Serialize()
	if _, err := tx2.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, 300, 'INFO', ?, 'PENDING')`,
		multiEv.EventID, s.deviceID, string(multiRaw)); err != nil {
		t.Fatal(err)
	}
	for _, fid := range baseFindIDs {
		if _, err := tx2.ExecContext(ctx, `
			INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state)
			VALUES (?, ?, 'tenant-C', 'CRITICAL', 'ACTIVE')
		`, fid, multiEv.EventID); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 280; i++ {
		tenant := "tenant-C"
		if i%3 == 0 {
			tenant = "tenant-D"
		}
		ev := makeValidCanonicalEvent(2000+i, tenant, fmt.Sprintf("extra-src-%03d", i), "telemetry", "INFO", nil)
		raw, _ := ev.Serialize()
		if _, err := tx2.ExecContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, ?, ?, 'INFO', ?, 'PENDING')`,
			ev.EventID, s.deviceID, 300+i, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	for {
		n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 50)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}

	sumB, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sumB.AttributionDegraded || !sumB.FindingIDsTruncated {
		t.Fatalf("expected AttributionDegraded=true and FindingIDsTruncated=true, got deg=%v trunc=%v", sumB.AttributionDegraded, sumB.FindingIDsTruncated)
	}
	if len(sumB.Ranges) > maxLossRangeRows || len(sumB.AttributionRollups) > maxAttributionRollupRows || len(sumB.UnattributedOverflow) == 0 {
		t.Fatalf("expected bounded tables and populated UnattributedOverflow, got ranges=%d rollups=%d ov=%d",
			len(sumB.Ranges), len(sumB.AttributionRollups), len(sumB.UnattributedOverflow))
	}
	var sumTotalB int64
	for _, r := range sumB.Ranges {
		sumTotalB += r.EventCount
	}
	for _, ar := range sumB.AttributionRollups {
		sumTotalB += ar.EventCount
	}
	for _, ov := range sumB.UnattributedOverflow {
		sumTotalB += ov.EventCount
		if !ov.AttributionDegraded || !ov.SeqRangeLost {
			t.Fatalf("overflow record must explicitly mark AttributionDegraded and SeqRangeLost, got %+v", ov)
		}
	}
	if sumB.DroppedTotal != 571 || sumTotalB != 571 {
		t.Fatalf("expected exact aggregate preserved total 571 across DroppedTotal=%d and sum=%d", sumB.DroppedTotal, sumTotalB)
	}
}

func TestStorage_ExternalLossBridge_QueueOverflowAndSidecarRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "queue_overflow.db")

	// Part 1: Normal bridge wired to EventQueue -> CloseAndFlush -> DB restart preserves queue losses.
	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	bridge := NewExternalLossBridge(s1, dbPath+".queue_loss_unrecorded.json")
	bridge.Start(ctx)

	q := eventqueue.New(1, 1)
	q.SetExternalLossSink(bridge)
	_ = q.Enqueue(ctx, makeValidCanonicalEvent(1, "tenant-q", "fs", "file", "INFO", nil))
	if ok, _ := q.TryEnqueue(makeValidCanonicalEvent(2, "tenant-q", "fs", "file", "INFO", nil)); ok {
		t.Fatalf("expected TryEnqueue to reject overflow")
	}
	q.Close()
	<-q.Out()
	q.WaitDrain()

	if err := bridge.CloseAndFlush(ctx); err != nil {
		t.Fatalf("CloseAndFlush failed: %v", err)
	}
	_ = s1.Close()

	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	sum1, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum1.ExternalQueueDroppedTotal != 1 {
		t.Fatalf("expected 1 persisted queue drop across restart, got %+v", sum1)
	}
	foundExt := false
	for _, r := range sum1.Ranges {
		if r.LossKind == LossKindExternalQueueDrop && r.TenantID == "tenant-q" && r.EventCount == 1 {
			foundExt = true
		}
	}
	if !foundExt {
		t.Fatalf("expected EXTERNAL_QUEUE_DROP range preserved for tenant-q, got %+v", sum1.Ranges)
	}
	_ = s2.Close()

	// Part 2: Simulated DB unavailability during flush writes sidecar; restart Init reconciles automatically!
	brokenBridge := NewExternalLossBridge(&SQLiteStorage{}, dbPath+".queue_loss_unrecorded.json")
	brokenBridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID:   "tenant-q",
		Source:     "filesystem_collector",
		Severity:   "INFO",
		LossReason: "governor_emergency_throttle",
		Count:      3,
	})
	if err := brokenBridge.Flush(ctx); err == nil {
		t.Fatalf("expected Flush error when SQLite recorder unavailable")
	}
	if brokenBridge.FlushErrorsTotal() == 0 || brokenBridge.PendingTotal() != 3 {
		t.Fatalf("expected FlushErrorsTotal > 0 and 3 retained pending drops, got err=%d pending=%d",
			brokenBridge.FlushErrorsTotal(), brokenBridge.PendingTotal())
	}
	if _, statErr := os.Stat(dbPath + ".queue_loss_unrecorded.json"); statErr != nil {
		t.Fatalf("expected sidecar file created during DB unavailability: %v", statErr)
	}

	s3 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s3.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s3.Close()

	if _, statErr := os.Stat(dbPath + ".queue_loss_unrecorded.json"); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected sidecar reconciled and deleted on startup, got statErr=%v", statErr)
	}
	sumReconciled, err := s3.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumReconciled.ExternalQueueDroppedTotal != 4 {
		t.Fatalf("expected reconciled total ExternalQueueDroppedTotal=4 (1 + 3), got %+v", sumReconciled)
	}
}

func TestStorage_ExternalLossBridge_QueueDropVsCollectorThrottleSeparation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "queue_vs_collector_loss.db")

	s1 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	bridge := NewExternalLossBridge(s1, dbPath+".queue_loss_unrecorded.json")
	bridge.Start(ctx)

	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID:   "tenant-sep",
		Source:     "eventqueue",
		Severity:   "INFO",
		LossKind:   LossKindExternalQueueDrop,
		EventID:    makeValidUUID(91001),
		LossReason: "eventqueue_try_enqueue_full",
		Count:      2,
	})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID:   "tenant-sep",
		Source:     "filesystem_collector",
		Severity:   "INFO",
		LossKind:   LossKindCollectorThrottled,
		LossReason: "governor_resource_saver_throttle",
		Count:      5,
	})
	bridge.ReportExternalDrop(interfaces.ExternalLossRecord{
		TenantID:   "tenant-sep",
		Source:     "inventory_collector",
		Severity:   "INFO",
		LossKind:   LossKindCollectorThrottled,
		LossReason: "governor_emergency_throttle",
		Count:      3,
	})
	if err := bridge.CloseAndFlush(ctx); err != nil {
		t.Fatalf("CloseAndFlush failed: %v", err)
	}
	_ = s1.Close()

	s2 := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	sum, err := s2.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExternalQueueDroppedTotal != 2 || sum.CollectorThrottledTotal != 8 {
		t.Fatalf("expected separated counters ExternalQueueDroppedTotal=2 and CollectorThrottledTotal=8, got %+v", sum)
	}
	var qRange, cRange int64
	for _, r := range sum.Ranges {
		if r.LossKind == LossKindExternalQueueDrop {
			qRange += r.EventCount
		}
		if r.LossKind == LossKindCollectorThrottled {
			cRange += r.EventCount
		}
	}
	if qRange != 2 || cRange != 8 {
		t.Fatalf("expected distinct ledger LossKind rows qRange=2 cRange=8, got q=%d c=%d (%+v)", qRange, cRange, sum.Ranges)
	}
}

func TestStorage_EvidenceLifecycle_CompleteTransitionsTenantIsolationAndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "evidence_lifecycle.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	srcDLQ := makeValidCanonicalEvent(1, "tenant-A", "modbus", "net", "INFO", nil)
	srcFwd := makeValidCanonicalEvent(2, "tenant-A", "fs", "file", "INFO", nil)
	srcTenantB := makeValidCanonicalEvent(3, "tenant-B", "fs", "file", "INFO", nil)
	for _, ev := range []*events.CanonicalEvent{srcDLQ, srcFwd, srcTenantB} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	findDLQSrc := makeValidCanonicalEvent(10, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{"evidence_event_ids": []string{srcDLQ.EventID}})
	findDLQSelf := makeValidCanonicalEvent(11, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{"evidence_event_ids": []string{srcFwd.EventID}})
	findACKAfterFwd := makeValidCanonicalEvent(12, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{"evidence_event_ids": []string{srcFwd.EventID}})
	findCrossTenant := makeValidCanonicalEvent(13, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{"evidence_event_ids": []string{srcTenantB.EventID}})
	for _, ev := range []*events.CanonicalEvent{findDLQSrc, findDLQSelf, findACKAfterFwd, findCrossTenant} {
		if err := s.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	// Cross-tenant source ref must reject attribution as SOURCE_TENANT_MISMATCH.
	crossRefs, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findCrossTenant.EventID)
	if len(crossRefs) != 1 || crossRefs[0].EvidenceState != EvidenceStateTenantMismatch {
		t.Fatalf("expected SOURCE_TENANT_MISMATCH for cross-tenant source ref, got %+v", crossRefs)
	}

	// 1. Source moved to DLQ -> ACTIVE becomes SOURCE_IN_DLQ (restart verifies persistence).
	if err := s.MoveToDLQ(ctx, srcDLQ, "http_400", "bad schema"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	refs1, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findDLQSrc.EventID)
	if len(refs1) != 1 || refs1[0].EvidenceState != EvidenceStateSourceInDLQ {
		t.Fatalf("expected SOURCE_IN_DLQ across restart, got %+v", refs1)
	}

	// 2. Finding moved to DLQ -> FINDING_IN_DLQ across restart.
	if err := s.MoveToDLQ(ctx, findDLQSelf, "http_400", "invalid finding"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	refs2, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findDLQSelf.EventID)
	if len(refs2) != 1 || refs2[0].EvidenceState != EvidenceStateFindingInDLQ {
		t.Fatalf("expected FINDING_IN_DLQ across restart, got %+v", refs2)
	}

	// 3. Source forwarded (RemoveEvent) -> FORWARDED_ACKED, then Finding ACK -> resolved ref cleaned up cleanly!
	if err := s.RemoveEvent(ctx, srcFwd.EventID); err != nil {
		t.Fatal(err)
	}
	refs3a, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findACKAfterFwd.EventID)
	if len(refs3a) != 1 || refs3a[0].EvidenceState != EvidenceStateForwardedAcked {
		t.Fatalf("expected FORWARDED_ACKED before finding ACK, got %+v", refs3a)
	}
	if err := s.RemoveEvent(ctx, findACKAfterFwd.EventID); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	refs3b, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findACKAfterFwd.EventID)
	if len(refs3b) != 0 {
		t.Fatalf("expected resolved finding ref cleaned up after finding ACK, got %+v", refs3b)
	}

	// 4. Source pruned -> PRUNED_UNEXPORTED, then Finding ACK -> ACKED_AFTER_EVIDENCE_LOSS (loss retained across restart!).
	srcPrune := makeValidCanonicalEvent(20, "tenant-A", "fs", "file", "INFO", nil)
	findAfterPrune := makeValidCanonicalEvent(21, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{"evidence_event_ids": []string{srcPrune.EventID}})
	_ = s.Store(ctx, srcPrune)
	_ = s.Store(ctx, findAfterPrune)
	// Prune srcPrune using pruneQuotaBatchLocked directly so we cleanly target INFO rows without touching CRITICAL findAfterPrune.
	if n, err := s.pruneQuotaBatchLocked(ctx, "INFO", 50); err != nil || n == 0 {
		t.Fatalf("expected INFO source pruned, n=%d err=%v", n, err)
	}
	refs4a, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findAfterPrune.EventID)
	if len(refs4a) != 1 || refs4a[0].EvidenceState != EvidenceStatePrunedUnexported {
		t.Fatalf("expected PRUNED_UNEXPORTED, got %+v", refs4a)
	}
	if err := s.RemoveEvent(ctx, findAfterPrune.EventID); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	refs4b, _ := s.InspectFindingEvidenceForTenant(ctx, "tenant-A", findAfterPrune.EventID)
	if len(refs4b) != 1 || refs4b[0].EvidenceState != EvidenceStateAckedAfterLoss {
		t.Fatalf("expected ACKED_AFTER_EVIDENCE_LOSS after finding ACK, got %+v", refs4b)
	}
	sumFinal, _ := s.InspectLossSummary(ctx)
	if sumFinal.EvidenceLossTotal == 0 {
		t.Fatalf("expected EvidenceLossTotal retained across restart, got %+v", sumFinal)
	}
}

func TestStorage_EvidenceLifecycle_BoundedTerminalRefCompaction(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bounded_evidence_refs.db")
	s := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 270; i++ {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
			VALUES (?, ?, 'tenant-A', 'WARNING', 'FINDING_PRUNED', 'QUOTA_PRUNED_FINDING')
		`, makeValidUUID(800000+i), makeValidUUID(850000+i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 2; i++ {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
			VALUES (?, ?, 'tenant-A', 'CRITICAL', 'ACTIVE', '')
		`, makeValidUUID(900000+i), makeValidUUID(950000+i)); err != nil {
			t.Fatal(err)
		}
	}
	if sat, err := compactEvidenceRefsTx(ctx, tx); err != nil || !sat {
		t.Fatalf("expected compactEvidenceRefsTx sat=true, got sat=%v err=%v", sat, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	s.mu.Unlock()

	var termCount, activeCount int
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state != 'ACTIVE'`).Scan(&termCount)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state = 'ACTIVE'`).Scan(&activeCount)
	if termCount != maxEvidenceLossRefRows || activeCount != 2 {
		t.Fatalf("expected terminal refs capped at %d and ACTIVE=2 preserved, got term=%d active=%d",
			maxEvidenceLossRefRows, termCount, activeCount)
	}
	sum, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sum.EvidenceRefsSaturated || sum.CompactedEvidenceRefsTotal != 14 {
		t.Fatalf("expected EvidenceRefsSaturated=true and CompactedEvidenceRefsTotal=14, got %+v", sum)
	}

	// Verify live MoveToDLQ compaction emits visible EVIDENCE_REFS_SATURATED health signal.
	recLiveSat := &mockSignalRecorder{}
	s.SetHealthNotifier(recLiveSat)
	extraFind := makeValidCanonicalEvent(999111, "tenant-A", "detection", "detection/finding", "CRITICAL", nil)
	if err := s.Store(ctx, extraFind); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	_, _ = s.db.ExecContext(ctx, `
		INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
		VALUES (?, ?, 'tenant-A', 'CRITICAL', 'ACTIVE', '')
	`, extraFind.EventID, makeValidUUID(999222))
	s.mu.Unlock()
	if err := s.MoveToDLQ(ctx, extraFind, "http_400", "bad"); err != nil {
		t.Fatal(err)
	}
	if recLiveSat.countState(health.StorageStateEvidenceRefsSat) != 1 {
		t.Fatalf("expected live EVIDENCE_REFS_SATURATED signal during MoveToDLQ compaction, got %+v", recLiveSat.snapshot())
	}
	_ = s.Close()

	// Saturated evidence-ref flag and count remain discoverable and emit startup signal across restart.
	sRestart := NewSQLiteStorage(dbPath, "", 10*1024*1024)
	recSat := &mockSignalRecorder{}
	sRestart.SetHealthNotifier(recSat)
	if err := sRestart.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRestart.Close()

	sumRestart, err := sRestart.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sumRestart.EvidenceRefsSaturated || sumRestart.CompactedEvidenceRefsTotal != 15 {
		t.Fatalf("expected EvidenceRefsSaturated and CompactedEvidenceRefsTotal=15 preserved across restart, got %+v", sumRestart)
	}
	if recSat.countState(health.StorageStateEvidenceRefsSat) != 1 {
		t.Fatalf("expected startup EVIDENCE_REFS_SATURATED health signal on restart, got %+v", recSat.snapshot())
	}
}

func TestStorage_LossAccounting_AttributionDegradationSignalAndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "attr_deg_signal.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	recLive := &mockSignalRecorder{}
	s.SetHealthNotifier(recLive)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// Drive >512 unique (tenant, source) rejected streams on EMERGENCY so attribution overflow triggers via RecordPath.
	seedEmergencyStorage(t, s, 256*1024)
	for i := 1; i <= 540; i++ {
		tenant := fmt.Sprintf("tenant-%02d", i%12)
		source := fmt.Sprintf("src-%03d", i)
		_ = s.Store(ctx, makeValidCanonicalEvent(95000+i, tenant, source, "telemetry", "INFO", nil))
	}

	if recLive.countState(health.StorageStateAttributionDegraded) != 1 {
		t.Fatalf("expected live ATTRIBUTION_DEGRADED health signal when rollups overflowed, got %+v", recLive.snapshot())
	}
	sumLive, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !sumLive.AttributionDegraded || len(sumLive.UnattributedOverflow) == 0 {
		t.Fatalf("expected AttributionDegraded=true and UnattributedOverflow rows, got %+v", sumLive)
	}
	_ = s.Close()

	// Restart: startup MUST re-signal ATTRIBUTION_DEGRADED and keep exact aggregate count.
	sRestart := NewSQLiteStorage(dbPath, "", 256*1024)
	recStartup := &mockSignalRecorder{}
	sRestart.SetHealthNotifier(recStartup)
	if err := sRestart.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRestart.Close()

	if recStartup.countState(health.StorageStateAttributionDegraded) != 1 {
		t.Fatalf("expected startup ATTRIBUTION_DEGRADED signal after restart, got %+v", recStartup.snapshot())
	}
	sumRestart, err := sRestart.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ledgerSum int64
	for _, r := range sumRestart.Ranges {
		ledgerSum += r.EventCount
	}
	for _, ar := range sumRestart.AttributionRollups {
		ledgerSum += ar.EventCount
	}
	for _, ov := range sumRestart.UnattributedOverflow {
		ledgerSum += ov.EventCount
	}
	if ledgerSum != sumRestart.RejectedBeforeCommitTotal+sumRestart.DroppedTotal {
		t.Fatalf("expected exact post-restart conservation: ledgerSum=%d vs counters=%d",
			ledgerSum, sumRestart.RejectedBeforeCommitTotal+sumRestart.DroppedTotal)
	}
}

func TestStorage_HealthSignals_LogSuppressionAndRetainedRetryOnFullChannel(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_log_suppress.db")
	s := NewSQLiteStorage(dbPath, "", 384*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Permanently fill size-1 channel without reading.
	ch := make(chan *health.Signal, 1)
	mgr := health.NewManager("dev", "tenant-1", "site-1", ch)
	_ = mgr.Notify(&health.Signal{Type: health.SignalTypeStorageNormal, State: health.StorageStateNormal})
	s.SetHealthNotifier(mgr)

	var buf bytes.Buffer
	oldOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(oldOut)

	// Push CRITICAL + INFO to trigger repeated PRUNING & EMERGENCY attempts on full channel.
	pad := strings.Repeat("H", 16*1024)
	for i := 1; i <= 30; i++ {
		_ = s.Store(ctx, makeValidCanonicalEvent(i, "tenant-1", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad}))
	}
	for i := 100; i < 120; i++ {
		_ = s.Store(ctx, makeValidCanonicalEvent(i, "tenant-1", "modbus", "telemetry", "INFO", nil))
	}

	if s.HealthDeliveryFailures() == 0 || s.HealthSuppressedFailureLogs() == 0 {
		t.Fatalf("expected failures tracked and duplicates suppressed, got failures=%d suppressed=%d",
			s.HealthDeliveryFailures(), s.HealthSuppressedFailureLogs())
	}
	storageErrLogs := strings.Count(buf.String(), "[SQLiteStorage Health] Failed to deliver")
	if storageErrLogs > 3 {
		t.Fatalf("expected bounded storage failure log lines (<= 3 distinct state/type transitions), got %d:\n%s",
			storageErrLogs, buf.String())
	}

	// Drain full channel and verify retained pending EMERGENCY signal retries & delivers cleanly!
	<-ch
	s.FlushHealthSignals()
	select {
	case got := <-ch:
		if got.State != health.StorageStateEmergency {
			t.Fatalf("expected retained pending EMERGENCY signal delivered on flush, got %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for retained signal delivery after FlushHealthSignals")
	}
}

func TestStorage_HealthSignals_StartupEmergencyAndStalePruningRecoveryAndRepeat(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "startup_health_states.db")

	// Part A: Persisted EMERGENCY notifies both when SetHealthNotifier is called AFTER Init() (endpoint pattern)
	// and BEFORE Init().
	s1 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seedEmergencyStorage(t, s1, 256*1024)
	_ = s1.Close()

	// Delayed SetHealthNotifier (like endpoint/main.go):
	s2 := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	recAfter := &mockSignalRecorder{}
	s2.SetHealthNotifier(recAfter)
	if recAfter.countState(health.StorageStateEmergency) != 1 {
		t.Fatalf("expected startup EMERGENCY signal when SetHealthNotifier attached post-Init, got %+v", recAfter.snapshot())
	}
	_ = s2.Close()

	// Pre-attached SetHealthNotifier:
	s3 := NewSQLiteStorage(dbPath, "", 256*1024)
	recBefore := &mockSignalRecorder{}
	s3.SetHealthNotifier(recBefore)
	if err := s3.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if recBefore.countState(health.StorageStateEmergency) != 1 {
		t.Fatalf("expected startup EMERGENCY signal when SetHealthNotifier attached pre-Init, got %+v", recBefore.snapshot())
	}
	_ = s3.Close()

	// Part B: Stale persisted PRUNING on small DB (<0.9 * quota) notifies PRUNING at startup, recovers to OK/RECOVERED,
	// and allows a subsequent EMERGENCY episode to notify cleanly!
	stalePath := filepath.Join(t.TempDir(), "stale_pruning.db")
	st1 := NewSQLiteStorage(stalePath, "", 1024*1024)
	if err := st1.Init(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = st1.db.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'PRUNING' WHERE id = 1`)
	_ = st1.Close()

	st2 := NewSQLiteStorage(stalePath, "", 1024*1024)
	recStale := &mockSignalRecorder{}
	st2.SetHealthNotifier(recStale)
	if err := st2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if recStale.countState(health.StorageStatePruning) != 1 {
		t.Fatalf("expected startup notification for persisted PRUNING state, got %+v", recStale.snapshot())
	}
	if err := st2.CheckPressureRecovery(ctx); err != nil {
		t.Fatal(err)
	}
	if recStale.countState(health.StorageStateRecovered) != 1 || st2.HealthState() != health.StorageStateNormal {
		t.Fatalf("expected recovery clearing stale PRUNING to NORMAL/RECOVERED, got state=%s signals=%+v", st2.HealthState(), recStale.snapshot())
	}

	// Repeat emergency after recovery!
	pad := strings.Repeat("E", 16*1024)
	for i := 1; i <= 75; i++ {
		if err := st2.Store(ctx, makeValidCanonicalEvent(9000+i, "tenant-r", "plc", "alert", "CRITICAL", map[string]interface{}{"pad": pad})); err != nil {
			t.Fatal(err)
		}
	}
	if recStale.countState(health.StorageStateEmergency) != 1 || st2.HealthState() != health.StorageStateEmergency {
		t.Fatalf("expected repeated EMERGENCY after startup recovery to emit EMERGENCY signal, got state=%s signals=%+v",
			st2.HealthState(), recStale.snapshot())
	}
}

func TestStorage_HealthSignals_IdleAfterEmergencyFailureDoesNotSelfRetry(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_idle_retry.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Fill size-1 channel cleanly before EMERGENCY.
	ch := make(chan *health.Signal, 1)
	mgr := health.NewManager("dev-idle", "tenant-1", "site-1", ch)
	if err := mgr.Notify(&health.Signal{Type: health.SignalTypeStorageNormal, State: health.StorageStateNormal}); err != nil {
		t.Fatal(err)
	}
	s.SetHealthNotifier(mgr)

	// 2. Drive storage into EMERGENCY while channel is full (delivery fails without panicking/blocking).
	seedEmergencyStorage(t, s, 256*1024)
	if s.HealthState() != health.StorageStateEmergency || s.HealthDeliveryFailures() == 0 {
		t.Fatalf("expected EMERGENCY state and >0 delivery failures, got state=%s fails=%d",
			s.HealthState(), s.HealthDeliveryFailures())
	}

	// 3. Drain channel completely and wait idle with NO further storage ops & NO FlushHealthSignals().
	for len(ch) > 0 {
		<-ch
	}
	select {
	case unexpected := <-ch:
		t.Fatalf("did not expect unapproved background retry delivery while idle, got %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
		// Verified: remains pending without a background timer; durably visible in SQLite.
	}

	// 4. Verify durable DB visibility while idle, then flush triggers delivery immediately.
	var dbState string
	if err := s.db.QueryRowContext(ctx, `SELECT storage_pressure_state FROM agent_state WHERE id = 1`).Scan(&dbState); err != nil || dbState != "EMERGENCY" {
		t.Fatalf("expected persisted EMERGENCY visible in SQLite while idle, got %q err=%v", dbState, err)
	}

	s.FlushHealthSignals()
	select {
	case sig := <-ch:
		if sig.State != health.StorageStateEmergency {
			t.Fatalf("expected pending EMERGENCY delivered upon FlushHealthSignals, got %+v", sig)
		}
	case <-time.After(time.Second):
		t.Fatalf("expected pending EMERGENCY delivery on FlushHealthSignals")
	}
	_ = s.Close()

	// 5. Verify fresh restart also delivers persisted EMERGENCY immediately without needing prior storage op.
	sRestart := NewSQLiteStorage(dbPath, "", 256*1024)
	chRestart := make(chan *health.Signal, 4)
	mgrRestart := health.NewManager("dev-idle", "tenant-1", "site-1", chRestart)
	sRestart.SetHealthNotifier(mgrRestart)
	if err := sRestart.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRestart.Close()
	select {
	case sig := <-chRestart:
		if sig.State != health.StorageStateEmergency {
			t.Fatalf("expected startup EMERGENCY signal after restart, got %+v", sig)
		}
	case <-time.After(time.Second):
		t.Fatalf("expected startup EMERGENCY signal after restart")
	}
}

func TestStorage_MigrationTempDir_CrossPlatformResolutionAndTempStoreFile(t *testing.T) {
	// 1. Windows temp dir resolution aligns with GetTempPathW, ignores POSIX SQLITE_TMPDIR unless PRAGMA overridden,
	//    and normalizes Windows drive/slash/UNC paths identically across Windows and Linux hosts.
	gotWin := resolveWindowsTempDirWith("", func() (string, error) { return `C:\WinTemp\FromGetTempPath\`, nil }, `C:\Fallback`)
	if gotWin != `C:\WinTemp\FromGetTempPath` {
		t.Fatalf("expected Windows GetTempPath resolution, got %s", gotWin)
	}
	gotWinPragma := resolveWindowsTempDirWith(`D:\ExplicitPragmaTemp\`, func() (string, error) { return `C:\WinTemp`, nil }, `C:\Fallback`)
	if gotWinPragma != `D:\ExplicitPragmaTemp` {
		t.Fatalf("expected PRAGMA temp_store_directory override on Windows, got %s", gotWinPragma)
	}

	winCases := []struct {
		name      string
		pragmaDir string
		getTemp   func() (string, error)
		fallback  string
		want      string
	}{
		{
			name:     "drive_root_backslash_preserved",
			getTemp:  func() (string, error) { return `C:\`, nil },
			fallback: `C:\Fallback`,
			want:     `C:\`,
		},
		{
			name:     "drive_root_slash_and_duplicate_separators",
			getTemp:  func() (string, error) { return `C:///`, nil },
			fallback: `C:\Fallback`,
			want:     `C:\`,
		},
		{
			name:     "drive_relative_path_normalized",
			getTemp:  func() (string, error) { return `C:Temp\Sub\`, nil },
			fallback: `C:\Fallback`,
			want:     `C:Temp\Sub`,
		},
		{
			name:     "mixed_separators_and_dot_segments",
			getTemp:  func() (string, error) { return `C:/WinTemp/./Inner/../Final/`, nil },
			fallback: `C:\Fallback`,
			want:     `C:\WinTemp\Final`,
		},
		{
			name:      "explicit_pragma_forward_slashes_overrides_gettemp",
			pragmaDir: `E:/PragmaTemp/Sub\Dir/`,
			getTemp:   func() (string, error) { return `C:\WinTemp\`, nil },
			fallback:  `C:\Fallback`,
			want:      `E:\PragmaTemp\Sub\Dir`,
		},
		{
			name:      "explicit_pragma_drive_root_slash",
			pragmaDir: `D:/`,
			getTemp:   func() (string, error) { return `C:\WinTemp\`, nil },
			fallback:  `C:\Fallback`,
			want:      `D:\`,
		},
		{
			name:     "unc_share_without_trailing_separator",
			getTemp:  func() (string, error) { return `\\fileserver\temp`, nil },
			fallback: `C:\Fallback`,
			want:     `\\fileserver\temp`,
		},
		{
			name:     "unc_share_root_trailing_separator_preserved",
			getTemp:  func() (string, error) { return `\\fileserver\temp\`, nil },
			fallback: `C:\Fallback`,
			want:     `\\fileserver\temp\`,
		},
		{
			name:      "unc_subdir_mixed_slashes_normalized",
			pragmaDir: `//fileserver/share/sqlite/./tmp/../cache/`,
			getTemp:   func() (string, error) { return `C:\WinTemp\`, nil },
			fallback:  `C:\Fallback`,
			want:      `\\fileserver\share\sqlite\cache`,
		},
		{
			name:     "device_prefix_drive_path_normalized",
			getTemp:  func() (string, error) { return `\\?\D:\OT\Temp\`, nil },
			fallback: `C:\Fallback`,
			want:     `\\?\D:\OT\Temp`,
		},
		{
			name:     "device_prefix_drive_root_preserved",
			getTemp:  func() (string, error) { return `\\?\D:\`, nil },
			fallback: `C:\Fallback`,
			want:     `\\?\D:\`,
		},
		{
			name:      "whitespace_pragma_falls_back_to_gettemp",
			pragmaDir: "   \t  ",
			getTemp:   func() (string, error) { return `C:\WinTemp\Trimmed\`, nil },
			fallback:  `C:\Fallback`,
			want:      `C:\WinTemp\Trimmed`,
		},
		{
			name:     "gettemp_error_uses_fallback",
			getTemp:  func() (string, error) { return "", errors.New("GetTempPathW failed") },
			fallback: `C:\Fallback`,
			want:     `C:\Fallback`,
		},
	}
	for _, tc := range winCases {
		got := resolveWindowsTempDirWith(tc.pragmaDir, tc.getTemp, tc.fallback)
		if got != tc.want {
			t.Fatalf("case %s: resolveWindowsTempDirWith(%q) = %q, want %q", tc.name, tc.pragmaDir, got, tc.want)
		}
		if runtime.GOOS == "windows" {
			rawInput := strings.TrimSpace(tc.pragmaDir)
			if rawInput == "" && tc.getTemp != nil {
				if p, err := tc.getTemp(); err == nil {
					rawInput = strings.TrimSpace(p)
				}
			}
			if rawInput != "" {
				if stdClean := filepath.Clean(rawInput); got != stdClean {
					t.Fatalf("case %s: diverged from Windows filepath.Clean(%q): got %q std=%q", tc.name, rawInput, got, stdClean)
				}
			}
		}
	}

	// 2. Unix temp dir resolution checks PRAGMA -> SQLITE_TMPDIR -> TMPDIR -> /var/tmp -> /usr/tmp -> /tmp -> cwd -> fallback.
	writableSet := map[string]bool{
		"/var/tmp": true,
		"/usr/tmp": true,
		"/tmp":     true,
		"/work":    true,
	}
	isW := func(d string) bool { return writableSet[d] }
	if g := resolveUnixTempDirWith("", "/sqlite-tmp", "/posix-tmp", "/work", func(d string) bool {
		return d == "/sqlite-tmp" || isW(d)
	}, "/fallback"); filepath.ToSlash(g) != "/sqlite-tmp" {
		t.Fatalf("expected SQLITE_TMPDIR first on Unix, got %s", g)
	}
	if g := resolveUnixTempDirWith("", "/missing", "/posix-tmp", "/work", func(d string) bool {
		return d == "/posix-tmp" || isW(d)
	}, "/fallback"); filepath.ToSlash(g) != "/posix-tmp" {
		t.Fatalf("expected TMPDIR second on Unix, got %s", g)
	}
	if g := resolveUnixTempDirWith("", "", "", "/work", isW, "/fallback"); filepath.ToSlash(g) != "/var/tmp" {
		t.Fatalf("expected /var/tmp third on Unix, got %s", g)
	}
	if g := resolveUnixTempDirWith("", "", "", "/work", func(d string) bool { return d == "/tmp" || d == "/work" }, "/fallback"); filepath.ToSlash(g) != "/tmp" {
		t.Fatalf("expected /tmp after /var/tmp and /usr/tmp, got %s", g)
	}
	if g := resolveUnixTempDirWith("", "", "", "/work", func(d string) bool { return d == "/work" }, "/fallback"); filepath.ToSlash(g) != "/work" {
		t.Fatalf("expected cwd /work after /tmp, got %s", g)
	}

	// 3. Live legacy DB migration runs VACUUM with TempStoreMode="FILE" (then restores MEMORY) and checks temp-volume free space.
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_tempstore_file.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"PRAGMA auto_vacuum = NONE;",
		"PRAGMA journal_mode = WAL;",
		`CREATE TABLE events (event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, seq_no INTEGER NOT NULL, severity TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL, attempt_count INTEGER DEFAULT 0, next_attempt_at DATETIME, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(device_id, seq_no));`,
	} {
		if _, err := rawDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	ev := makeValidCanonicalEvent(1, "tenant-mig", "plc", "telemetry", "INFO", map[string]interface{}{"pad": strings.Repeat("M", 2048)})
	b, _ := ev.Serialize()
	_, _ = rawDB.Exec(`INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'legacy', 1, 'INFO', ?, 'PENDING')`, ev.EventID, string(b))
	_, _ = rawDB.Exec("PRAGMA wal_checkpoint(TRUNCATE);")
	_ = rawDB.Close()

	// Fail ONLY on temp dir insufficient space while DB dir has plenty of space: DB stays untouched at auto_vacuum=0.
	sBlocked := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	dbDirClean := filepath.Clean(filepath.Dir(dbPath))
	sBlocked.testFreeSpaceFn = func(dir string) (uint64, error) {
		if strings.EqualFold(filepath.Clean(dir), dbDirClean) {
			return 500 * 1024 * 1024, nil
		}
		return 512, nil // temp dir tight
	}
	if err := sBlocked.Init(ctx); !errors.Is(err, ErrMigrationInsufficientSpace) {
		t.Fatalf("expected ErrMigrationInsufficientSpace when temp dir constrained, got %v", err)
	}

	// Retry normally -> succeeds with TempStoreMode == "FILE" and restores temp_store = MEMORY (2) post-migration.
	sOk := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := sOk.Init(ctx); err != nil {
		t.Fatalf("expected migration recovery when temp dir free, got %v", err)
	}
	defer sOk.Close()

	mig := sOk.MigrationStatusSnapshot()
	if mig.Status != "MIGRATED_INCREMENTAL" || mig.TempStoreMode != "FILE" {
		t.Fatalf("expected MIGRATED_INCREMENTAL with TempStoreMode=FILE, got %+v", mig)
	}
	var tempStore int
	_ = sOk.db.QueryRowContext(ctx, "PRAGMA temp_store;").Scan(&tempStore)
	if tempStore != 2 {
		t.Fatalf("expected PRAGMA temp_store restored to MEMORY (2) after VACUUM, got %d", tempStore)
	}
}

func TestStorage_ActiveFindingEvidenceRefs_CapacityScaleAndLifecycle(t *testing.T) {
	ctx := context.Background()

	statSz := func(p string) int64 {
		info, err := os.Stat(p)
		if err != nil {
			return 0
		}
		return info.Size()
	}

	// 1. Measure raw finding_evidence_refs ACTIVE row storage cost at 1,000 and 10,000 rows (plus page/freelist stats).
	measureTableOnly := func(rowCount int) int64 {
		dbPath := filepath.Join(t.TempDir(), fmt.Sprintf("active_table_%d.db", rowCount))
		s := NewSQLiteStorage(dbPath, "", 50*1024*1024)
		if err := s.Init(ctx); err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		_, _ = s.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`)
		baseDB := statSz(dbPath)

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= rowCount; i++ {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
				VALUES (?, ?, 'tenant-scale', 'CRITICAL', 'ACTIVE', '')
			`, makeValidUUID(1000000+i), makeValidUUID(2000000+i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		preDB, preWAL, preSHM := statSz(dbPath), statSz(dbPath+"-wal"), statSz(dbPath+"-shm")
		_, _ = s.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`)
		var pgCnt, freeCnt, activeCnt int64
		_ = s.db.QueryRowContext(ctx, `PRAGMA page_count;`).Scan(&pgCnt)
		_ = s.db.QueryRowContext(ctx, `PRAGMA freelist_count;`).Scan(&freeCnt)
		_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state = 'ACTIVE'`).Scan(&activeCnt)
		postDB := statSz(dbPath)
		if activeCnt != int64(rowCount) {
			t.Fatalf("expected %d ACTIVE rows, got %d", rowCount, activeCnt)
		}
		deltaDB := postDB - baseDB
		t.Logf("ACTIVE_REFS_TABLE_SCALE count=%d base_db=%d pre={db=%d wal=%d shm=%d total=%d} post_ckpt_db=%d delta_db=%d net_b_per_row=%.2f pages=%d free=%d",
			rowCount, baseDB, preDB, preWAL, preSHM, preDB+preWAL+preSHM, postDB, deltaDB, float64(deltaDB)/float64(rowCount), pgCnt, freeCnt)
		return postDB
	}

	_ = measureTableOnly(1000)
	_ = measureTableOnly(10000)

	// 2. Real Store() path: unresolved CRITICAL findings outgrow tight quota (256 KiB) with ACTIVE refs untouched,
	//    persist across restart alongside bounded 256 terminal refs, handle ACK after source loss/DLQ, and isolate tenants/devices.
	dbPath := filepath.Join(t.TempDir(), "active_full_lifecycle.db")
	const tightQuota = 256 * 1024
	s := NewSQLiteStorage(dbPath, "", tightQuota)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	const realActiveTarget = 300
	for i := 1; i <= realActiveTarget; i++ {
		src := makeValidCanonicalEvent(300000+i, "tenant-A", "plc", "network", "CRITICAL", nil)
		if err := s.Store(ctx, src); err != nil {
			t.Fatalf("store src %d: %v", i, err)
		}
		find := makeValidCanonicalEvent(400000+i, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
			"evidence_event_ids": []string{src.EventID},
		})
		if err := s.Store(ctx, find); err != nil {
			t.Fatalf("store finding %d: %v", i, err)
		}
	}

	// Inject >256 terminal rows and trigger compaction: ALL 300 ACTIVE refs MUST stay untouched while terminal rows cap at 256.
	s.mu.Lock()
	txTerm, _ := s.db.BeginTx(ctx, nil)
	for i := 1; i <= 280; i++ {
		_, _ = txTerm.ExecContext(ctx, `
			INSERT INTO finding_evidence_refs (finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason)
			VALUES (?, ?, 'tenant-A', 'WARNING', 'FINDING_PRUNED', 'QUOTA_PRUNED_FINDING')
		`, makeValidUUID(500000+i), makeValidUUID(600000+i))
	}
	_, compErr := compactEvidenceRefsTx(ctx, txTerm)
	if compErr != nil {
		t.Fatal(compErr)
	}
	_ = txTerm.Commit()
	s.mu.Unlock()

	if _, _, _, _, err := s.statSQLiteSizes(); err != nil {
		t.Fatal(err)
	}
	physBefore, _ := s.getTotalSize()
	if physBefore <= tightQuota {
		t.Fatalf("expected unresolved CRITICAL findings + ACTIVE refs to exceed %d quota, got %d", tightQuota, physBefore)
	}
	_ = s.Close()

	// Restart persistence verification:
	s2 := NewSQLiteStorage(dbPath, "", tightQuota)
	if err := s2.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	var actAfter, termAfter int
	_ = s2.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state = 'ACTIVE'`).Scan(&actAfter)
	_ = s2.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM finding_evidence_refs WHERE evidence_state != 'ACTIVE'`).Scan(&termAfter)
	if actAfter != realActiveTarget || termAfter != maxEvidenceLossRefRows {
		t.Fatalf("expected ACTIVE=%d preserved and terminal=%d capped after restart, got active=%d term=%d",
			realActiveTarget, maxEvidenceLossRefRows, actAfter, termAfter)
	}

	// Verify finding ACK after source unavailable (pruned INFO source + DLQ source) below terminal cap:
	ackDBPath := filepath.Join(t.TempDir(), "active_ack_after_loss.db")
	sAck := NewSQLiteStorage(ackDBPath, "", 10*1024*1024)
	if err := sAck.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sAck.Close()

	infoSrc := makeValidCanonicalEvent(700001, "tenant-A", "fs", "file", "INFO", nil)
	findForPruned := makeValidCanonicalEvent(700002, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []string{infoSrc.EventID},
	})
	_ = sAck.Store(ctx, infoSrc)
	_ = sAck.Store(ctx, findForPruned)
	sAck.mu.Lock()
	_, _ = sAck.pruneQuotaBatchLocked(ctx, "INFO", 50)
	sAck.mu.Unlock()
	if err := sAck.RemoveEvent(ctx, findForPruned.EventID); err != nil {
		t.Fatal(err)
	}
	refsPrunedAck, _ := sAck.InspectFindingEvidenceForTenant(ctx, "tenant-A", findForPruned.EventID)
	if len(refsPrunedAck) != 1 || refsPrunedAck[0].EvidenceState != EvidenceStateAckedAfterLoss {
		t.Fatalf("expected ACKED_AFTER_EVIDENCE_LOSS after source pruned + finding ACK, got %+v", refsPrunedAck)
	}

	dlqSrc := makeValidCanonicalEvent(700003, "tenant-A", "plc", "alert", "INFO", nil)
	findForDLQ := makeValidCanonicalEvent(700004, "tenant-A", "detection", "detection/finding", "CRITICAL", map[string]interface{}{
		"evidence_event_ids": []string{dlqSrc.EventID},
	})
	_ = sAck.Store(ctx, dlqSrc)
	_ = sAck.Store(ctx, findForDLQ)
	_ = sAck.MoveToDLQ(ctx, dlqSrc, "http_400", "malformed")
	_ = sAck.RemoveEvent(ctx, findForDLQ.EventID)
	refsDLQAck, _ := sAck.InspectFindingEvidenceForTenant(ctx, "tenant-A", findForDLQ.EventID)
	if len(refsDLQAck) != 1 || refsDLQAck[0].EvidenceState != EvidenceStateAckedAfterLoss {
		t.Fatalf("expected ACKED_AFTER_EVIDENCE_LOSS after source DLQ + finding ACK, got %+v", refsDLQAck)
	}

	// Multi-tenant isolation check + multi-device_id schema inspection check:
	tenantBRefs, _ := s2.InspectFindingEvidenceForTenant(ctx, "tenant-B", makeValidUUID(400001))
	if len(tenantBRefs) != 0 {
		t.Fatalf("expected tenant-B query to see 0 tenant-A ACTIVE refs, got %+v", tenantBRefs)
	}
	otherDevEv := makeValidCanonicalEvent(700099, "tenant-A", "plc", "alert", "INFO", nil)
	otherDevRaw, _ := otherDevEv.Serialize()
	if _, insErr := s2.db.ExecContext(ctx, `
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state)
		VALUES (?, 'legacy-imported-device-id', 1, 'INFO', ?, 'PENDING')
	`, otherDevEv.EventID, string(otherDevRaw)); insErr != nil {
		t.Fatalf("expected schema to permit multiple device_id values in events table, got error: %v", insErr)
	}
	var distinctDevIDs int
	_ = s2.db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT device_id) FROM events`).Scan(&distinctDevIDs)
	if distinctDevIDs < 2 {
		t.Fatalf("expected >= 2 distinct device_id rows observable in events table, got %d", distinctDevIDs)
	}
	t.Logf("ACTIVE_REFS_LIFECYCLE active_rows=%d term_rows=%d phys_total=%d quota=%d distinct_device_ids_in_events=%d",
		actAfter, termAfter, physBefore, tightQuota, distinctDevIDs)
}

func TestStorage_HealthSignals_FullOfflineIdleAndRestartReconnectLifecycle(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "health_full_lifecycle.db")
	s := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// Step 1: Channel full before EMERGENCY.
	ch1 := make(chan *health.Signal, 1)
	mgr1 := health.NewManager("dev-lifecycle", "tenant-1", "site-1", ch1)
	if err := mgr1.Notify(&health.Signal{Type: health.SignalTypeStorageNormal, State: health.StorageStateNormal}); err != nil {
		t.Fatal(err)
	}
	s.SetHealthNotifier(mgr1)

	// Step 2: Storage enters EMERGENCY and persists EMERGENCY durably while channel is full.
	seedEmergencyStorage(t, s, 256*1024)
	if s.HealthState() != health.StorageStateEmergency || s.HealthDeliveryFailures() == 0 {
		t.Fatalf("expected EMERGENCY state + logged failure on full channel, got state=%s failures=%d",
			s.HealthState(), s.HealthDeliveryFailures())
	}

	// Step 3 & 4: Channel drains while process stays RUNNING and IDLE (no further storage op, no explicit FlushHealthSignals).
	for len(ch1) > 0 {
		<-ch1
	}
	select {
	case unexpected := <-ch1:
		t.Fatalf("no background scheduler should emit signal while idle: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
		// Idle behavior confirmed: alert remains pending in memory until next storage op, explicit flush, or restart.
	}
	var dbState string
	if err := s.db.QueryRowContext(ctx, `SELECT storage_pressure_state FROM agent_state WHERE id = 1`).Scan(&dbState); err != nil || dbState != "EMERGENCY" {
		t.Fatalf("expected EMERGENCY persisted durably in SQLite while idle, got %q err=%v", dbState, err)
	}

	// Close without flushing in-process -> verifies persisted durability survives restart!
	_ = s.Close()

	// Step 5 & 6: Process restarts (`Init()` before `SetHealthNotifier`, matching production `endpoint/main.go`),
	// then fresh health.Manager reconnects (`SetHealthNotifier`) -> persisted EMERGENCY is immediately delivered!
	sRestart := NewSQLiteStorage(dbPath, "", 256*1024)
	if err := sRestart.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer sRestart.Close()

	ch2 := make(chan *health.Signal, 4)
	mgr2 := health.NewManager("dev-lifecycle", "tenant-1", "site-1", ch2)
	sRestart.SetHealthNotifier(mgr2)

	select {
	case got := <-ch2:
		if got.State != health.StorageStateEmergency {
			t.Fatalf("expected EMERGENCY delivered upon health manager reconnect after restart, got %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for EMERGENCY signal upon health manager reconnect after restart")
	}
}

func TestStorage_Validation_LossOverflowCurrentGapsAndExternalUnknownInputs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "loss_overflow_validation.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Verify production schema enforces approved SQL CHECK constraints and bounded overflow buckets.
	for _, tbl := range []string{"telemetry_loss_ranges", "telemetry_loss_attribution_rollups", "telemetry_loss_unattributed_overflow"} {
		var ddl string
		if err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name = ?`, tbl).Scan(&ddl); err != nil {
			t.Fatalf("inspect sqlite_master for %s: %v", tbl, err)
		}
		if !strings.Contains(ddl, "loss_kind IN ('QUOTA_PRUNED'") || !strings.Contains(ddl, "severity IN ('DEBUG'") {
			t.Fatalf("expected approved canonical SQL CHECK constraints on %s, got: %s", tbl, ddl)
		}
	}
	var overflowDDL string
	if err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name = 'telemetry_loss_unattributed_overflow'`).Scan(&overflowDDL); err != nil {
		t.Fatalf("inspect overflow DDL: %v", err)
	}
	if !strings.Contains(overflowDDL, "device_bucket IN ('ACTIVE_DEVICE', '__GLOBAL_DEVICE_OVERFLOW__')") ||
		!strings.Contains(overflowDDL, "PRIMARY KEY (device_bucket, loss_kind, severity)") {
		t.Fatalf("expected 98-row device_bucket PK/CHECK enforcement, got: %s", overflowDDL)
	}

	// 2. Verify multiple historical device_ids + >512 unique streams preserve exact aggregate counts
	//    while folding overflow into at most 2 device_buckets (ACTIVE_DEVICE + __GLOBAL_DEVICE_OVERFLOW__).
	s.mu.Lock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	devIDs := []string{s.deviceID, "hist-device-a", "hist-device-b"}
	seqPerDev := map[string]int64{}
	for i := 1; i <= 600; i++ {
		dev := devIDs[i%len(devIDs)]
		seqPerDev[dev]++
		ev := makeValidCanonicalEvent(800000+i, fmt.Sprintf("tenant-%02d", i%8), fmt.Sprintf("src-%03d", i), "telemetry", "INFO", nil)
		raw, _ := ev.Serialize()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (event_id, device_id, seq_no, severity, payload, state)
			VALUES (?, ?, ?, 'INFO', ?, 'PENDING')
		`, ev.EventID, dev, seqPerDev[dev], string(raw)); err != nil {
			s.mu.Unlock()
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	for {
		n, pErr := s.pruneQuotaBatchLocked(ctx, "INFO", 50)
		if pErr != nil {
			s.mu.Unlock()
			t.Fatal(pErr)
		}
		if n == 0 {
			break
		}
	}
	s.mu.Unlock()

	sumMulti, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ledgerSum int64
	overflowBuckets := map[string]bool{}
	for _, r := range sumMulti.Ranges {
		ledgerSum += r.EventCount
	}
	for _, ar := range sumMulti.AttributionRollups {
		ledgerSum += ar.EventCount
	}
	for _, ov := range sumMulti.UnattributedOverflow {
		ledgerSum += ov.EventCount
		overflowBuckets[ov.DeviceBucket] = true
	}
	if sumMulti.DroppedTotal != 600 || ledgerSum != 600 {
		t.Fatalf("expected exact count conservation across multi-device pruning (600), got dropped=%d sum=%d", sumMulti.DroppedTotal, ledgerSum)
	}
	if len(overflowBuckets) > 2 || !overflowBuckets[LossDeviceBucketGlobal] {
		t.Fatalf("expected bounded <= 2 overflow device_buckets including __GLOBAL_DEVICE_OVERFLOW__, got %v", overflowBuckets)
	}
	if !sumMulti.AttributionDegraded || !sumMulti.DeviceAttributionLost {
		t.Fatalf("expected attribution_degraded and device_attribution_lost flags true after global device fold, got %+v", sumMulti)
	}

	// 3. Verify unlisted LossKind & Severity canonicalize to SATURATED_OVERFLOW / UNKNOWN and route
	//    into saturated_overflow_total (never polluting external_queue_dropped_total).
	if err := s.RecordExternalLossBatch(ctx, []interfaces.ExternalLossRecord{
		{
			TenantID:   "tenant-ext",
			Source:     "custom_sensor",
			Severity:   "VERBOSE_CUSTOM",
			LossKind:   "UNLISTED_CUSTOM_KIND",
			LossReason: "validation_unknown_input_check",
			Count:      7,
		},
	}); err != nil {
		t.Fatalf("RecordExternalLossBatch failed: %v", err)
	}
	sumExt, err := s.InspectLossSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sumExt.SaturatedOverflowTotal != 7 || sumExt.ExternalQueueDroppedTotal != 0 {
		t.Fatalf("expected unlisted LossKind routed into SaturatedOverflowTotal=7 (extDrop=0), got sat=%d ext=%d",
			sumExt.SaturatedOverflowTotal, sumExt.ExternalQueueDroppedTotal)
	}

	// 4. Verify live production overflow table rejects invalid loss_kind, invalid severity, third bucket, and negative count.
	badStmts := []string{
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'UNLISTED', 'INFO', 'dev-x', 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'TRACE_BAD', 'dev-x', 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('third-historical-device', 'QUOTA_PRUNED', 'INFO', 'third-historical-device', 1, 1)`,
		`INSERT INTO telemetry_loss_unattributed_overflow (device_bucket, loss_kind, severity, device_id, event_count, distinct_streams_folded) VALUES ('ACTIVE_DEVICE', 'QUOTA_PRUNED', 'INFO', 'dev-x', -1, 1)`,
	}
	for idx, q := range badStmts {
		if _, qErr := s.db.ExecContext(ctx, q); qErr == nil {
			t.Fatalf("production SQL CHECK constraint failed to reject invalid statement #%d: %s", idx, q)
		}
	}

	t.Logf("VAL_LOSS_OVERFLOW_BOUNDED overflow_buckets=%d sat_overflow_total=%d ext_drop_total=%d",
		len(overflowBuckets), sumExt.SaturatedOverflowTotal, sumExt.ExternalQueueDroppedTotal)
}

func TestStorage_Validation_ScanStatusScopeAndRemoveEventIndependence(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "scan_status_validation.db")
	s := NewSQLiteStorage(dbPath, "", 5*1024*1024)
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Verify seq_no is device-scoped (UNIQUE(device_id, seq_no)), NOT globally unique across DB history.
	evActive := makeValidCanonicalEvent(910001, "tenant-scope", "plc", "alert", "CRITICAL", nil)
	if err := s.Store(ctx, evActive); err != nil {
		t.Fatal(err)
	}
	if evActive.SeqNo != 1 {
		t.Fatalf("expected first event seq_no=1, got %d", evActive.SeqNo)
	}
	evLegacy := makeValidCanonicalEvent(910002, "tenant-scope", "plc", "alert", "CRITICAL", nil)
	rawLegacy, _ := evLegacy.Serialize()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO events (event_id, device_id, seq_no, severity, payload, state)
		VALUES (?, 'legacy-device-99', 1, 'CRITICAL', ?, 'PENDING')
	`, evLegacy.EventID, string(rawLegacy)); err != nil {
		t.Fatalf("expected two distinct device_ids to validly share seq_no=1 in events: %v", err)
	}

	// 2. Verify RemoveEvent(source_event_id) does NOT acknowledge or delete detection_scan_status!
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		SourceEventID:  evActive.EventID,
		TenantID:       evActive.TenantID,
		Status:         "FAILED",
		TotalRules:     4,
		RulesEvaluated: 2,
		Errors:         []string{"rule error during scan"},
		DurationMS:     12,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveEvent(ctx, evActive.EventID); err != nil {
		t.Fatal(err)
	}
	var evRemain int
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, evActive.EventID).Scan(&evRemain)
	gotStatus, err := s.GetScanStatusRecord(ctx, evActive.TenantID, evActive.EventID)
	if evRemain != 0 || err != nil || gotStatus.Status != "FAILED" {
		t.Fatalf("RemoveEvent must remove source event without erasing/acking detection_scan_status, got remain=%d err=%v status=%+v",
			evRemain, err, gotStatus)
	}

	// 3. Verify interrupted/unscanned event vs unseen UUID are indistinguishable today via GetScanStatusRecord:
	//    committed event (with seq_no) lacking a detection_scan_status row returns ErrScanStatusNotFound.
	evInterrupted := makeValidCanonicalEvent(910003, "tenant-scope", "fs", "file", "INFO", nil)
	if err := s.Store(ctx, evInterrupted); err != nil {
		t.Fatal(err)
	}
	_, errInterrupted := s.GetScanStatusRecord(ctx, "tenant-scope", evInterrupted.EventID)
	_, errUnseen := s.GetScanStatusRecord(ctx, "tenant-scope", makeValidUUID(999888))
	if !errors.Is(errInterrupted, interfaces.ErrScanStatusNotFound) || !errors.Is(errUnseen, interfaces.ErrScanStatusNotFound) {
		t.Fatalf("expected ErrScanStatusNotFound for both interrupted and unseen lookups today, got interrupted=%v unseen=%v",
			errInterrupted, errUnseen)
	}
}
