package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"redcyberfox/pkg/events"
)

func TestCentralRetentionPolicyConfig_ValidationAndZeroDisabled(t *testing.T) {
	var zero CentralRetentionPolicyConfig
	if err := zero.Validate(); err != nil {
		t.Fatalf("zero config should validate cleanly: %v", err)
	}
	if zero.IsEnabled() {
		t.Fatal("zero config must keep central retention disabled")
	}

	invalidCases := []CentralRetentionPolicyConfig{
		{ScanStatusMaxAgeDays: -1},
		{ScanStatusConflictMaxAgeDays: -2},
		{StreamConflictMaxAgeDays: -3},
		{QuarantinedConflictMaxAgeDays: -4},
	}
	for _, tc := range invalidCases {
		if err := tc.Validate(); !errors.Is(err, ErrInvalidScanStatus) {
			t.Fatalf("expected ErrInvalidScanStatus for negative bound %+v, got %v", tc, err)
		}
		if tc.IsEnabled() {
			t.Fatalf("invalid config %+v must report IsEnabled=false", tc)
		}
	}

	enabled := CentralRetentionPolicyConfig{ScanStatusMaxAgeDays: 30}
	if err := enabled.Validate(); err != nil || !enabled.IsEnabled() {
		t.Fatalf("expected enabled policy to validate and enable, got enabled=%v err=%v", enabled.IsEnabled(), err)
	}

	var nilRepo *Repository
	if _, err := nilRepo.InspectRetentionReadiness(context.Background(), ""); err == nil {
		t.Fatal("expected error for nil repository pool")
	}
	if _, err := nilRepo.PreviewCentralRetention(context.Background(), "", time.Now().UTC(), zero); err == nil {
		t.Fatal("expected error on preview with nil repository pool")
	}
}

func TestRepository_CentralRetentionReadiness_AndDryRunPreview(t *testing.T) {
	repo, pool := setupIsolatedPostgresRepo(t)
	ctx := context.Background()

	genA := uuid.New().String()
	genB := uuid.New().String()

	evA1 := uuid.New().String()
	evA2 := uuid.New().String()
	evA3 := uuid.New().String()
	evB1 := uuid.New().String()

	stA1 := makePGTestScanStatus("tenant-alpha", "dev-a1", genA, evA1, 1, events.ScanStatusCompleteNoFindings, 0, nil)
	stA2 := makePGTestScanStatus("tenant-alpha", "dev-a1", genA, evA2, 2, events.ScanStatusCompleteWithFindings, 1, nil)
	stA3 := makePGTestScanStatus("tenant-alpha", "dev-a1", genA, evA3, 3, events.ScanStatusFailed, 0, []string{"scan error"})
	stB1 := makePGTestScanStatus("tenant-beta", "dev-b1", genB, evB1, 1, events.ScanStatusPartialRuleTimeout, 0, []string{"timeout"})

	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-a1", []events.DurableScanStatus{stA1, stA2, stA3}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-beta", "dev-b1", []events.DurableScanStatus{stB1}); err != nil {
		t.Fatal(err)
	}

	// Create 1 scan_status_conflict for tenant-alpha.
	stA1Conflict := stA1
	stA1Conflict.ScanStatus = events.ScanStatusFailed
	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-a1", []events.DurableScanStatus{stA1Conflict}); err != nil {
		t.Fatal(err)
	}

	// Create 1 stream_generation_conflict + AES_256_GCM quarantined event for tenant-alpha.
	orig := makePostgresTestEvent("tenant-alpha", "site-1", "dev-a1", genA, 1, "CRITICAL", map[string]interface{}{"k": "v"})
	if _, err := repo.PersistEvent(ctx, orig); err != nil {
		t.Fatal(err)
	}
	conf := makePostgresTestEvent("tenant-alpha", "site-1", "dev-a1", genA, 1, "INFO", map[string]interface{}{"k": "conflict"})
	if _, err := repo.PersistEvent(ctx, conf); !errors.Is(err, ErrStreamGenerationConflict) {
		t.Fatalf("expected stream generation conflict, got %v", err)
	}

	// Backdate one scan status and conflict timestamp explicitly to verify cutoff selection without mutation.
	oldTime := time.Now().UTC().Add(-45 * 24 * time.Hour)
	if _, err := pool.Exec(ctx, `UPDATE detection_scan_statuses SET committed_at = $1 WHERE status_id = $2::uuid`, oldTime, stA1.StatusID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE scan_status_conflicts SET detected_at = $1 WHERE tenant_id = 'tenant-alpha'`, oldTime); err != nil {
		t.Fatal(err)
	}

	globalReadiness, err := repo.InspectRetentionReadiness(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if globalReadiness.RetentionPolicyConfigured || globalReadiness.ArchivalActive || globalReadiness.ConflictTTLActive ||
		!globalReadiness.DryRunOnly || globalReadiness.LiveMutationsActive {
		t.Fatalf("unexpected global policy flags: %+v", globalReadiness)
	}
	if globalReadiness.ScanStatuses.TotalRows != 4 ||
		globalReadiness.ScanStatuses.CompleteNoFindingsRows != 1 ||
		globalReadiness.ScanStatuses.CompleteWithFindingsRows != 1 ||
		globalReadiness.ScanStatuses.PartialRows != 1 ||
		globalReadiness.ScanStatuses.FailedRows != 1 ||
		globalReadiness.ScanStatuses.DistinctTenants != 2 ||
		!globalReadiness.ScanStatuses.Metadata.Exists ||
		globalReadiness.ScanStatuses.Metadata.Partitioned {
		t.Fatalf("unexpected global ScanStatuses readiness: %+v", globalReadiness.ScanStatuses)
	}
	if globalReadiness.ScanStatusConflicts.TotalRows != 1 ||
		globalReadiness.StreamGenerationConflicts.TotalRows != 1 ||
		globalReadiness.QuarantinedConflictEvents.TotalRows != 1 ||
		globalReadiness.QuarantinedConflictEvents.AES256GCMRows != 1 {
		t.Fatalf("unexpected global conflict/quarantine readiness: ssc=%+v sgc=%+v qce=%+v",
			globalReadiness.ScanStatusConflicts, globalReadiness.StreamGenerationConflicts, globalReadiness.QuarantinedConflictEvents)
	}

	// Tenant isolation: tenant-beta sees strictly its 1 partial status and zero alpha conflicts.
	betaReadiness, err := repo.InspectRetentionReadiness(ctx, "tenant-beta")
	if err != nil {
		t.Fatal(err)
	}
	if betaReadiness.ScanStatuses.TotalRows != 1 ||
		betaReadiness.ScanStatuses.PartialRows != 1 ||
		betaReadiness.ScanStatuses.Metadata.TotalRelationBytes != 0 ||
		betaReadiness.ScanStatusConflicts.TotalRows != 0 ||
		betaReadiness.StreamGenerationConflicts.TotalRows != 0 ||
		betaReadiness.QuarantinedConflictEvents.TotalRows != 0 {
		t.Fatalf("tenant-beta readiness leaked global/cross-tenant state: %+v", betaReadiness)
	}

	// Zero-config preview selects 0 eligible archival/expiration rows.
	now := time.Now().UTC()
	zeroPrev, err := repo.PreviewCentralRetention(ctx, "tenant-alpha", now, CentralRetentionPolicyConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !zeroPrev.DryRunOnly || zeroPrev.DatabaseMutated || zeroPrev.PolicyConfigured ||
		zeroPrev.EligibleScanStatusArchivalRows != 0 || zeroPrev.RetainedScanStatusRows != 3 {
		t.Fatalf("unexpected zero-config central preview: %+v", zeroPrev)
	}

	// Active candidate preview identifies the 45-day-old scan status and conflict without mutating rows.
	candPrev, err := repo.PreviewCentralRetention(ctx, "tenant-alpha", now, CentralRetentionPolicyConfig{
		ScanStatusMaxAgeDays:          30,
		ScanStatusConflictMaxAgeDays:  30,
		StreamConflictMaxAgeDays:      30,
		QuarantinedConflictMaxAgeDays: 30,
		ArchiveEnabled:                true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !candPrev.DryRunOnly || candPrev.DatabaseMutated || !candPrev.PolicyConfigured ||
		candPrev.EligibleScanStatusArchivalRows != 1 || candPrev.RetainedScanStatusRows != 2 ||
		candPrev.EligibleScanStatusConflictRows != 1 || candPrev.RetainedScanStatusConflictRows != 0 ||
		candPrev.EligibleStreamConflictRows != 0 || candPrev.RetainedStreamConflictRows != 1 ||
		candPrev.EligibleQuarantinedConflictRows != 0 || candPrev.RetainedQuarantinedConflictRows != 1 {
		t.Fatalf("unexpected candidate central dry-run preview: %+v", candPrev)
	}

	// Confirm PostgreSQL row counts remain completely unchanged after preview.
	afterReadiness, err := repo.InspectRetentionReadiness(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if afterReadiness.ScanStatuses.TotalRows != 4 ||
		afterReadiness.ScanStatusConflicts.TotalRows != 1 ||
		afterReadiness.StreamGenerationConflicts.TotalRows != 1 ||
		afterReadiness.QuarantinedConflictEvents.TotalRows != 1 {
		t.Fatalf("central inspection/preview unexpectedly modified PostgreSQL row counts: %+v", afterReadiness)
	}
}
