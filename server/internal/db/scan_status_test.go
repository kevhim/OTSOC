package db

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"

	"redcyberfox/pkg/events"
)

func makePGTestScanStatus(tenant, dev, genID, srcEvID string, seq int64, status string, findings int, errs []string) events.DurableScanStatus {
	return events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID(tenant, srcEvID),
		TenantID:           tenant,
		DeviceID:           dev,
		StreamGenerationID: genID,
		SourceEventID:      srcEvID,
		SourceSeqNo:        seq,
		ScanStatus:         status,
		TotalRules:         4,
		RulesEvaluated:     4,
		FindingsCount:      findings,
		PartialReasons:     []string{},
		Errors:             errs,
		DurationMS:         11,
	}
}

func TestRepository_ScanStatus_IdempotencyConflictIsolationConcurrencyAndCrashHooks(t *testing.T) {
	repo, pool := setupIsolatedPostgresRepo(t)
	ctx := context.Background()

	genA := uuid.New().String()
	ev1 := uuid.New().String()
	ev2 := uuid.New().String()
	ev3 := uuid.New().String()
	evCrash := uuid.New().String()

	st1 := makePGTestScanStatus("tenant-alpha", "dev-alpha", genA, ev1, 1, events.ScanStatusFailed, 0, []string{"yara error"})
	st2 := makePGTestScanStatus("tenant-alpha", "dev-alpha", genA, ev2, 2, events.ScanStatusCompleteWithFindings, 1, nil)
	stCrash := makePGTestScanStatus("tenant-alpha", "dev-alpha", genA, evCrash, 9, events.ScanStatusCompleteNoFindings, 0, nil)

	// 1. Pre-commit crash leaves ZERO durable rows and ZERO receipts.
	repo.testBeforeScanStatusCommit = func() error {
		return errors.New("simulated crash before pg commit")
	}
	if _, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-alpha", []events.DurableScanStatus{stCrash}); err == nil {
		t.Fatalf("expected error on simulated pre-commit crash")
	}
	repo.testBeforeScanStatusCommit = nil
	if _, err := repo.GetCommittedScanStatus(ctx, "tenant-alpha", "dev-alpha", stCrash.StatusID); !errors.Is(err, ErrScanStatusNotExists) {
		t.Fatalf("pre-commit crash leaked row into PostgreSQL: err=%v", err)
	}

	// 2. Durable commit of st1 + idempotent duplicate retry.
	out1, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-alpha", []events.DurableScanStatus{st1})
	if err != nil || len(out1.Committed) != 1 || out1.Committed[0] != st1.StatusID {
		t.Fatalf("expected st1 committed cleanly, got out=%+v err=%v", out1, err)
	}
	outDup, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-alpha", []events.DurableScanStatus{st1})
	if err != nil || len(outDup.Committed) != 1 || outDup.Committed[0] != st1.StatusID || len(outDup.Conflicted) != 0 {
		t.Fatalf("expected idempotent duplicate delivery to succeed without conflict, got out=%+v err=%v", outDup, err)
	}
	var countRows int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM detection_scan_statuses WHERE status_id = $1::uuid`, st1.StatusID).Scan(&countRows); err != nil || countRows != 1 {
		t.Fatalf("expected exactly 1 row for duplicate status_id, got count=%d err=%v", countRows, err)
	}

	// 3. Partial batch: st1 conflicting payload + st2 new valid + st3 invalid validation.
	st1Conflict := st1
	st1Conflict.ScanStatus = events.ScanStatusCompleteNoFindings
	st3Bad := makePGTestScanStatus("tenant-alpha", "dev-alpha", genA, ev3, 0, events.ScanStatusFailed, 0, nil) // seq=0 invalid

	outPartial, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-alpha", []events.DurableScanStatus{st1Conflict, st2, st3Bad})
	if err != nil {
		t.Fatalf("partial batch failed unexpectedly: %v", err)
	}
	if len(outPartial.Committed) != 1 || outPartial.Committed[0] != st2.StatusID ||
		len(outPartial.Conflicted) != 1 || outPartial.Conflicted[0].StatusID != st1.StatusID ||
		len(outPartial.Rejected) != 1 || outPartial.Rejected[0].StatusID != st3Bad.StatusID {
		t.Fatalf("unexpected partial batch breakdown: %+v", outPartial)
	}

	// Verify original st1 row remained untouched and conflict was durably recorded in scan_status_conflicts.
	stored1, err := repo.GetCommittedScanStatus(ctx, "tenant-alpha", "dev-alpha", st1.StatusID)
	if err != nil || stored1.ScanStatus != events.ScanStatusFailed {
		t.Fatalf("conflicting delivery altered committed row: %+v err=%v", stored1, err)
	}
	conflicts, err := repo.ListScanStatusConflicts(ctx, "tenant-alpha", 10)
	if err != nil || len(conflicts) != 1 || conflicts[0].StatusID != st1.StatusID || conflicts[0].ConflictReason != "STATUS_ID_PAYLOAD_CONFLICT" {
		t.Fatalf("expected durable conflict record for st1, got %+v err=%v", conflicts, err)
	}

	// 4. Tenant and device isolation: neither tenant-beta nor dev-other can read/verify receipts or overwrite st1.
	sha1, _ := st1.PayloadSHA256()
	recWrongTenant, err := repo.VerifyCommittedScanStatusReceipts(ctx, "tenant-beta", "dev-alpha", []events.ScanStatusReceiptQuery{{
		StatusID: st1.StatusID, PayloadSHA256: sha1,
	}})
	if err != nil || len(recWrongTenant.Committed) != 0 {
		t.Fatalf("cross-tenant receipt verification leaked st1: %+v err=%v", recWrongTenant, err)
	}
	recWrongDevice, err := repo.VerifyCommittedScanStatusReceipts(ctx, "tenant-alpha", "dev-other", []events.ScanStatusReceiptQuery{{
		StatusID: st1.StatusID, PayloadSHA256: sha1,
	}})
	if err != nil || len(recWrongDevice.Committed) != 0 {
		t.Fatalf("cross-device receipt verification leaked st1: %+v err=%v", recWrongDevice, err)
	}
	recOwn, err := repo.VerifyCommittedScanStatusReceipts(ctx, "tenant-alpha", "dev-alpha", []events.ScanStatusReceiptQuery{{
		StatusID: st1.StatusID, PayloadSHA256: sha1,
	}})
	if err != nil || len(recOwn.Committed) != 1 || recOwn.Committed[0] != st1.StatusID {
		t.Fatalf("owning tenant/device receipt lookup failed: %+v err=%v", recOwn, err)
	}

	// Same status_id spoofed from another device inside same tenant conflicts safely without leaking existing device.
	stSpoofDev := st1
	stSpoofDev.DeviceID = "dev-rogue"
	outSpoof, err := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-rogue", []events.DurableScanStatus{stSpoofDev})
	if err != nil || len(outSpoof.Conflicted) != 1 || outSpoof.Conflicted[0].Reason != "STATUS_TENANT_OR_DEVICE_MISMATCH" {
		t.Fatalf("expected STATUS_TENANT_OR_DEVICE_MISMATCH conflict, got %+v err=%v", outSpoof, err)
	}

	// 5. Concurrent submissions of same status_id across 12 workers settle with 1 durable row and zero errors.
	concurrentEv := uuid.New().String()
	stConc := makePGTestScanStatus("tenant-alpha", "dev-alpha", genA, concurrentEv, 20, events.ScanStatusCompleteNoFindings, 0, nil)
	const workers = 12
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	errsCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			out, pErr := repo.PersistScanStatusBatch(ctx, "tenant-alpha", "dev-alpha", []events.DurableScanStatus{stConc})
			if pErr != nil || len(out.Committed) != 1 || out.Committed[0] != stConc.StatusID {
				errsCh <- pErr
			}
		}()
	}
	close(startCh)
	wg.Wait()
	close(errsCh)
	for e := range errsCh {
		t.Fatalf("concurrent scan-status persist failed: %v", e)
	}
	var concRows int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM detection_scan_statuses WHERE status_id = $1::uuid`, stConc.StatusID).Scan(&concRows)
	if concRows != 1 {
		t.Fatalf("expected exactly 1 row after %d concurrent submissions, got %d", workers, concRows)
	}
}
