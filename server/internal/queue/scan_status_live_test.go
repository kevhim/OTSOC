package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/db"
)

func TestScanStatus_ValkeyQueue202VsPostgresCommitAndPELRecovery(t *testing.T) {
	repo, pool, rdb, _, _ := setupLivePostgresAndValkey(t)
	ctx := context.Background()

	stream := fmtStreamName("test_scan_status_stream")
	group := fmtStreamName("test_scan_status_group")

	producer := NewScanStatusProducer(rdb, stream)
	asyncHandler := api.NewAsyncScanStatusHandler(producer)
	receiptHandler := api.NewScanStatusReceiptHandler(repo)

	genID := uuid.New().String()
	srcEv := uuid.New().String()
	st := events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID("tenant-live-q", srcEv),
		TenantID:           "tenant-live-q",
		DeviceID:           "dev-live-q",
		StreamGenerationID: genID,
		SourceEventID:      srcEv,
		SourceSeqNo:        7,
		ScanStatus:         events.ScanStatusFailed,
		TotalRules:         4,
		RulesEvaluated:     4,
		Errors:             []string{"live valkey failure"},
		DurationMS:         8,
	}
	sha, err := st.PayloadSHA256()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Async POST /v1/scan-statuses enqueues into Valkey and returns HTTP 202 with db_committed=false.
	batchBody, _ := json.Marshal(events.ScanStatusBatchRequest{
		DeviceID: "dev-live-q",
		Statuses: []events.DurableScanStatus{st},
	})
	rec202 := httptest.NewRecorder()
	asyncHandler.ServeHTTP(rec202, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-live-q", bytes.NewReader(batchBody)))
	if rec202.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202 from async scan-status handler, got %d", rec202.Code)
	}

	// Immediately query /v1/scan-statuses/receipts BEFORE worker commits -> MUST be empty!
	receiptReqBody, _ := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: "dev-live-q",
		Statuses: []events.ScanStatusReceiptQuery{{StatusID: st.StatusID, PayloadSHA256: sha}},
	})
	recBefore := httptest.NewRecorder()
	receiptHandler.ServeHTTP(recBefore, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-live-q", bytes.NewReader(receiptReqBody)))
	var beforeResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recBefore.Body.Bytes(), &beforeResp)
	if len(beforeResp.CommittedStatusIDs) != 0 {
		t.Fatalf("HTTP 202 enqueue in Valkey must NOT produce PG commit receipts before worker commits: %+v", beforeResp)
	}

	// 2. Worker A reads from Valkey, simulates crash after PostgreSQL commit BEFORE XAck.
	workerACtx, cancelA := context.WithCancel(ctx)
	consumerA := NewScanStatusConsumer(rdb, repo, stream, group, "worker-a")
	consumerA.recoveryInterval = 15 * time.Millisecond
	consumerA.minIdleTime = 20 * time.Millisecond
	var committedPreAck atomic.Bool
	consumerA.testBeforeXAck = func(msgID string, outcome *db.ScanStatusCommitOutcome) {
		committedPreAck.Store(true)
		cancelA() // Crash worker A BEFORE XAck!
	}
	if err := consumerA.Start(workerACtx); err != nil {
		t.Fatalf("workerA unexpected error: %v", err)
	}
	if !committedPreAck.Load() {
		t.Fatalf("expected worker A to commit before simulated crash")
	}

	// Message MUST still be pending in Valkey PEL (un-ACKed).
	pendSummary, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pendSummary.Count != 1 {
		t.Fatalf("expected 1 un-ACKed PEL entry after crash before XAck, got %+v err=%v", pendSummary, err)
	}

	// Receipt handler STILL proves PG committed durably even while worker crashed before XAck!
	recMid := httptest.NewRecorder()
	receiptHandler.ServeHTTP(recMid, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-live-q", bytes.NewReader(receiptReqBody)))
	var midResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recMid.Body.Bytes(), &midResp)
	if len(midResp.CommittedStatusIDs) != 1 || midResp.CommittedStatusIDs[0] != st.StatusID {
		t.Fatalf("expected receipt available immediately after PG commit across worker crash, got %+v", midResp)
	}

	// 3. Restarted worker B (different consumer identity) reclaims PEL via XAUTOCLAIM, processes idempotently, and XACKs!
	time.Sleep(35 * time.Millisecond)
	workerBCtx, cancelB := context.WithCancel(ctx)
	defer cancelB()
	consumerB := NewScanStatusConsumer(rdb, repo, stream, group, "worker-b")
	consumerB.recoveryInterval = 15 * time.Millisecond
	consumerB.minIdleTime = 20 * time.Millisecond
	doneB := make(chan struct{})
	go func() {
		_ = consumerB.Start(workerBCtx)
		close(doneB)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		p, pErr := rdb.XPending(ctx, stream, group).Result()
		if pErr == nil && p.Count == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancelB()
	<-doneB

	pFinal, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pFinal.Count != 0 {
		t.Fatalf("expected PEL drained after XAUTOCLAIM recovery by worker B, got %+v err=%v", pFinal, err)
	}

	var dbCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM detection_scan_statuses WHERE status_id = $1::uuid`, st.StatusID).Scan(&dbCount); err != nil || dbCount != 1 {
		t.Fatalf("expected exactly 1 durable row after PEL recovery idempotent replay, got %d err=%v", dbCount, err)
	}
}

func fmtStreamName(prefix string) string {
	return prefix + "_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:12]
}

// TestScanStatus_PELRecovery_PreCommitPGFailure_SameWorkerWhileRunning verifies that
// when PostgreSQL fails BEFORE commit, ScanStatusConsumer leaves the batch un-ACKed in Valkey PEL
// with zero durable PostgreSQL rows, and recovers it via background XAUTOCLAIM while remaining running.
func TestScanStatus_PELRecovery_PreCommitPGFailure_SameWorkerWhileRunning(t *testing.T) {
	repo, pool, rdb, stream, group := setupLivePostgresAndValkey(t)
	ctx := context.Background()
	producer := NewScanStatusProducer(rdb, stream)

	if _, err := pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION fail_scan_status_precommit() RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'simulated transient scan-status PG failure before commit';
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER trg_fail_scan_status_precommit
			BEFORE INSERT ON detection_scan_statuses
			FOR EACH ROW EXECUTE FUNCTION fail_scan_status_precommit();
	`); err != nil {
		t.Fatalf("install scan-status failure trigger: %v", err)
	}

	c := NewScanStatusConsumer(rdb, repo, stream, group, "status-same-worker")
	c.recoveryInterval = 30 * time.Millisecond
	c.minIdleTime = 20 * time.Millisecond

	cCtx, cCancel := context.WithCancel(ctx)
	cDone := make(chan struct{})
	go func() {
		_ = c.Start(cCtx)
		close(cDone)
	}()

	srcEv := uuid.New().String()
	st := events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID("tenant-live-precommit", srcEv),
		TenantID:           "tenant-live-precommit",
		DeviceID:           "dev-live-precommit",
		StreamGenerationID: uuid.New().String(),
		SourceEventID:      srcEv,
		SourceSeqNo:        3,
		ScanStatus:         events.ScanStatusPartialRuleTimeout,
		TotalRules:         5,
		RulesEvaluated:     4,
		RulesTimedOut:      1,
		PartialReasons:     []string{"rule_timeout"},
		DurationMS:         15,
	}
	if err := producer.PublishScanStatusBatch(ctx, "tenant-live-precommit", events.ScanStatusBatchRequest{
		DeviceID: "dev-live-precommit",
		Statuses: []events.DurableScanStatus{st},
	}); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "pre-commit PG failure leaves message in scan-status PEL", func() bool {
		pend, err := rdb.XPending(ctx, stream, group).Result()
		return err == nil && pend.Count == 1
	})

	var dbBefore int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM detection_scan_statuses WHERE status_id = $1::uuid`, st.StatusID).Scan(&dbBefore); err != nil || dbBefore != 0 {
		t.Fatalf("expected 0 durable rows while pre-commit PG fails, got %d err=%v", dbBefore, err)
	}

	// Remove PG failure while keeping the SAME worker running continuously.
	if _, err := pool.Exec(ctx, `DROP TRIGGER trg_fail_scan_status_precommit ON detection_scan_statuses;`); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "same running scan-status worker recovers PEL entry via XAUTOCLAIM", func() bool {
		pend, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil || pend.Count != 0 {
			return false
		}
		var dbAfter int
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM detection_scan_statuses WHERE status_id = $1::uuid`, st.StatusID).Scan(&dbAfter)
		return dbAfter == 1
	})

	cCancel()
	<-cDone
}

// TestDualConsumersShutdown verifies both the telemetry Consumer and ScanStatusConsumer exit cleanly
// with zero leaked recovery goroutines when stopped concurrently.
func TestDualConsumersShutdown(t *testing.T) {
	valkeyAddr := os.Getenv("VALKEY_ADDR")
	if valkeyAddr == "" {
		valkeyAddr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Valkey not available at %s, skipping dual consumer shutdown test: %v", valkeyAddr, err)
	}

	cEv := NewConsumer(rdb, nil, fmtStreamName("test_dual_ev"), fmtStreamName("test_dual_ev_grp"), "dual-worker")
	cSt := NewScanStatusConsumer(rdb, nil, fmtStreamName("test_dual_st"), fmtStreamName("test_dual_st_grp"), "dual-worker")

	ctx, cancel := context.WithCancel(context.Background())
	time.Sleep(100 * time.Millisecond)
	numBefore := runtime.NumGoroutine()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = cEv.Start(ctx)
	}()
	go func() {
		defer wg.Done()
		_ = cSt.Start(ctx)
	}()

	time.Sleep(400 * time.Millisecond)
	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("dual consumers did not return within 3s after cancellation")
	}

	numAfter := runtime.NumGoroutine()
	if numAfter > numBefore+2 {
		t.Errorf("potential goroutine leak after dual shutdown: before=%d after=%d", numBefore, numAfter)
	}
}
