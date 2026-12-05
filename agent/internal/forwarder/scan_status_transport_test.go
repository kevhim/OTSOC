package forwarder

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func seedScanStatusFixture(t *testing.T, s *storage.SQLiteStorage, idSeed int, tenant, scanStatus string) (*events.CanonicalEvent, string) {
	t.Helper()
	ctx := context.Background()
	ev := &events.CanonicalEvent{
		EventID:       uuidFromSeed(idSeed),
		TenantID:      tenant,
		SiteID:        "site-01",
		OccurredAt:    time.Now().UTC(),
		Source:        "proc",
		Category:      "process",
		Severity:      "CRITICAL",
		SchemaVersion: events.CurrentSchemaVersion,
	}
	if err := s.Store(ctx, ev); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
		Status:             scanStatus,
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         4,
		RulesEvaluated:     2,
		Errors:             []string{"test status payload"},
		DurationMS:         9,
	}); err != nil {
		t.Fatal(err)
	}
	return ev, events.DeterministicScanStatusID(ev.TenantID, ev.EventID)
}

func uuidFromSeed(n int) string {
	return "00000000-0000-4000-8000-" + strings.ReplaceAll(strings.ToLower(strings.TrimSpace(
		func(x int) string {
			const hex = "0123456789abcdef"
			var buf [12]byte
			for i := 11; i >= 0; i-- {
				buf[i] = hex[x%16]
				x /= 16
			}
			return string(buf[:])
		}(n))), " ", "")
}

func TestForwarder_ScanStatus_HTTP202AndEventRemoveNeverAckUntilPGCommit(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_202_no_ack.db")
	st := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	st.SetClock(func() time.Time { return now })
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ev, statusID := seedScanStatusFixture(t, st, 6001, "tenant-a", events.ScanStatusFailed)

	var statusCommitted atomic.Bool
	var committedMu sync.Mutex
	committedIDs := make(map[string]string)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/ingest":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("Accepted\n"))
		case "/v1/scan-statuses":
			body, _ := io.ReadAll(r.Body)
			var req events.ScanStatusBatchRequest
			if err := json.Unmarshal(body, &req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			// Simulate adversarial or async HTTP 202 queuing response BEFORE DB commit
			// (even falsely claiming committed_status_ids inside a 202 response).
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				DBCommitted:        false,
				Queued:             true,
				TenantID:           "tenant-a",
				DeviceID:           req.DeviceID,
				CommittedStatusIDs: []string{statusID}, // Must be ignored on HTTP 202!
				QueuedStatusIDs:    []string{statusID},
			})
		case "/v1/scan-statuses/receipts":
			body, _ := io.ReadAll(r.Body)
			var qReq events.ScanStatusReceiptRequest
			_ = json.Unmarshal(body, &qReq)
			var acks []string
			committedMu.Lock()
			if statusCommitted.Load() {
				for _, q := range qReq.Statuses {
					if committedIDs[q.StatusID] == q.PayloadSHA256 {
						acks = append(acks, q.StatusID)
					}
				}
			}
			committedMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				DBCommitted:        true,
				TenantID:           "tenant-a",
				DeviceID:           qReq.DeviceID,
				CommittedStatusIDs: acks,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	f := NewForwarder(srv.URL, "tenant-a", st)
	// Step 1: Forwarder processes source event (HTTP 202 -> RemoveEvent) AND queued status (HTTP 202, zero PG commit).
	f.processPending(ctx)
	f.processPendingScanStatuses(ctx)

	var evRemain int
	_ = st.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE event_id = ?`, ev.EventID).Scan(&evRemain)
	if evRemain != 0 {
		t.Fatalf("expected source event deleted after /v1/ingest 202")
	}
	if ok, err := st.IsScanStatusCompactable(ctx, "tenant-a", ev.EventID); err != nil || ok {
		t.Fatalf("HTTP 202 + RemoveEvent MUST NOT acknowledge scan status locally, got ok=%v err=%v", ok, err)
	}
	acc := f.Accounting()
	if acc.StatusHTTPAcceptedWithoutCommitTotal != 1 || acc.StatusLocalAckedTotal != 0 || acc.StatusRetryTotal != 1 {
		t.Fatalf("unexpected accounting on 202 without PG commit: %+v", acc)
	}

	// Watermark must remain 0 even though event was forwarded cleanly if scan status isn't dropped,
	// and must not advance merely because event was removed! Let's check seq ledger watermark == 1 (only SCANNED locally, NOT compacted).
	sum, err := st.InspectSequenceLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Watermarks) != 1 || sum.Watermarks[0].ScannedTotal != 1 {
		t.Fatalf("unexpected sequence ledger state: %+v", sum.Watermarks)
	}

	// Step 2: Central worker commits status durably into PostgreSQL; advance clock past backoff and retry.
	committedMu.Lock()
	pending, _ := st.GetPendingScanStatuses(ctx, 10)
	if len(pending) != 0 {
		committedMu.Unlock()
		t.Fatalf("expected retry backoff holding status until clock advances")
	}
	now = now.Add(30 * time.Second)
	pending, _ = st.GetPendingScanStatuses(ctx, 10)
	sha, _ := pending[0].PayloadSHA256()
	committedIDs[statusID] = sha
	statusCommitted.Store(true)
	committedMu.Unlock()

	f.processPendingScanStatuses(ctx)
	if ok, err := st.IsScanStatusCompactable(ctx, "tenant-a", ev.EventID); err != nil || !ok {
		t.Fatalf("expected scan status ACKed after real PG receipt confirmation, got ok=%v err=%v", ok, err)
	}
}

func TestForwarder_ScanStatus_ServerCrashBeforeAndAfterCommit_PartialBatch_AndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_crash_partial_restart.db")
	st := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
	st.SetClock(func() time.Time { return now })
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}

	ev1, sid1 := seedScanStatusFixture(t, st, 6101, "tenant-b", events.ScanStatusFailed)
	ev2, sid2 := seedScanStatusFixture(t, st, 6102, "tenant-b", events.ScanStatusCompleteWithFindings)
	ev3, sid3 := seedScanStatusFixture(t, st, 6103, "tenant-b", events.ScanStatusPartialRuleTimeout)

	var mode atomic.Int32 // 0=crash before commit (503), 1=crash after commit before response (close conn), 2=partial/committed response
	var committedMu sync.Mutex
	serverStore := make(map[string]string)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req events.ScanStatusBatchRequest
		_ = json.Unmarshal(body, &req)

		switch mode.Load() {
		case 0:
			// Crash BEFORE commit: DB untouched, HTTP 503.
			w.WriteHeader(http.StatusServiceUnavailable)
		case 1:
			// Crash AFTER DB commit before HTTP response reaches endpoint!
			committedMu.Lock()
			for i := range req.Statuses {
				if req.Statuses[i].StatusID == sid1 {
					sha, _ := req.Statuses[i].PayloadSHA256()
					serverStore[sid1] = sha
				}
			}
			committedMu.Unlock()
			hj, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
		case 2:
			// Partial batch: sid1 already committed idempotently, sid2 commits now, sid2 conflict tested on sid3!
			committedMu.Lock()
			var acks []string
			var conflicts []events.ScanStatusRejectedItem
			for i := range req.Statuses {
				item := req.Statuses[i]
				sha, _ := item.PayloadSHA256()
				switch item.StatusID {
				case sid1, sid2:
					if existing, exists := serverStore[item.StatusID]; !exists || existing == sha {
						serverStore[item.StatusID] = sha
						acks = append(acks, item.StatusID)
					}
				case sid3:
					conflicts = append(conflicts, events.ScanStatusRejectedItem{
						StatusID: sid3,
						Reason:   "STATUS_ID_PAYLOAD_CONFLICT",
					})
				}
			}
			// Also inject a forged cross-device ID in CommittedStatusIDs to ensure forwarder ignores unknown IDs.
			acks = append(acks, uuidFromSeed(6999))
			committedMu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				DBCommitted:        true,
				TenantID:           "tenant-b",
				DeviceID:           req.DeviceID,
				CommittedStatusIDs: acks,
				ConflictedStatuses: conflicts,
			})
		}
	}))
	defer srv.Close()

	// Attempt 1: crash BEFORE commit -> nothing in serverStore, all local status_acked=0.
	f1 := NewForwarder(srv.URL, "tenant-b", st)
	mode.Store(0)
	f1.processPendingScanStatuses(ctx)
	committedMu.Lock()
	if len(serverStore) != 0 {
		committedMu.Unlock()
		t.Fatalf("expected 0 committed statuses on pre-commit crash")
	}
	committedMu.Unlock()

	// Attempt 2: crash AFTER sid1 committed BEFORE HTTP response arrived.
	now = now.Add(30 * time.Second)
	mode.Store(1)
	f1.processPendingScanStatuses(ctx)
	if ok1, _ := st.IsScanStatusCompactable(ctx, "tenant-b", ev1.EventID); ok1 {
		t.Fatalf("lost HTTP response must keep local status_acked=0 until verified retry")
	}

	// Simulate full endpoint process restart!
	_ = st.Close()
	stRestart := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	now = now.Add(2 * time.Minute)
	stRestart.SetClock(func() time.Time { return now })
	if err := stRestart.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer stRestart.Close()

	// Attempt 3: restarted forwarder retries and receives partial batch (sid1 idempotent + sid2 new + sid3 conflict).
	fRestart := NewForwarder(srv.URL, "tenant-b", stRestart)
	mode.Store(2)
	fRestart.processPendingScanStatuses(ctx)

	if ok1, _ := stRestart.IsScanStatusCompactable(ctx, "tenant-b", ev1.EventID); !ok1 {
		t.Fatalf("expected sid1 ACKed after post-crash restart retry")
	}
	if ok2, _ := stRestart.IsScanStatusCompactable(ctx, "tenant-b", ev2.EventID); !ok2 {
		t.Fatalf("expected sid2 ACKed in partial batch")
	}
	if ok3, _ := stRestart.IsScanStatusCompactable(ctx, "tenant-b", ev3.EventID); ok3 {
		t.Fatalf("conflicted sid3 MUST NOT be ACKed locally")
	}
	// Verify unknown/forged ID didn't cause failure and sid3 is stopped as transport_conflict.
	pendingAfter, _ := stRestart.GetPendingScanStatuses(ctx, 10)
	if len(pendingAfter) != 0 {
		t.Fatalf("expected 0 active retries remaining after ACK + conflict marking, got %+v", pendingAfter)
	}
}

func TestForwarder_ScanStatus_ConcurrentDeliveryAndMutationUnderRace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_race.db")
	st := storage.NewSQLiteStorage(dbPath, "", 10*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/scan-statuses" {
			body, _ := io.ReadAll(r.Body)
			var req events.ScanStatusBatchRequest
			_ = json.Unmarshal(body, &req)
			acks := make([]string, 0, len(req.Statuses))
			for _, item := range req.Statuses {
				acks = append(acks, item.StatusID)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				DBCommitted:        true,
				TenantID:           "tenant-r",
				DeviceID:           req.DeviceID,
				CommittedStatusIDs: acks,
			})
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	f := NewForwarder(srv.URL, "tenant-r", st)
	if err := f.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Stop() }()

	var wg sync.WaitGroup
	const workers = 8
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = seedScanStatusFixture(t, st, 6300+i, "tenant-r", events.ScanStatusCompleteNoFindings)
			f.Wakeup()
		}()
	}
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		sum, err := st.InspectProtectedStatusRetention(ctx)
		if err == nil && sum.AckedRows == workers && sum.UnackedRows == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	sum, _ := st.InspectProtectedStatusRetention(ctx)
	t.Fatalf("expected all %d scan statuses concurrently delivered and ACKed, got %+v", workers, sum)
}

func TestForwarder_ScanStatus_Stale409AndPayloadByteChunking(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_chunk_and_race.db")
	st := storage.NewSQLiteStorage(dbPath, "", 20*1024*1024)
	if err := st.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// 1. Stale 409 response for V1 during concurrent local update to V2 must NOT quarantine V2!
	evRace, sidRace := seedScanStatusFixture(t, st, 6401, "tenant-c", events.ScanStatusFailed)
	var attempt atomic.Int32
	srvRace := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/scan-statuses" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req events.ScanStatusBatchRequest
		_ = json.Unmarshal(body, &req)
		if attempt.Add(1) == 1 {
			// Simulate concurrent local re-scan to V2 while V1 HTTP request is in flight!
			_ = st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
				Status:             events.ScanStatusCompleteWithFindings,
				SourceEventID:      evRace.EventID,
				TenantID:           evRace.TenantID,
				DeviceID:           evRace.DeviceID,
				StreamGenerationID: evRace.StreamGenerationID,
				SeqNo:              evRace.SeqNo,
				TotalRules:         4,
				RulesEvaluated:     4,
				FindingsCount:      2,
				DurationMS:         12,
			})
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
				TenantID: "tenant-c",
				DeviceID: req.DeviceID,
				ConflictedStatuses: []events.ScanStatusRejectedItem{{
					StatusID: sidRace,
					Reason:   "STATUS_ID_PAYLOAD_CONFLICT",
				}},
			})
			return
		}
		acks := make([]string, 0, len(req.Statuses))
		for _, item := range req.Statuses {
			acks = append(acks, item.StatusID)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
			DBCommitted:        true,
			TenantID:           "tenant-c",
			DeviceID:           req.DeviceID,
			CommittedStatusIDs: acks,
		})
	}))
	defer srvRace.Close()

	fRace := NewForwarder(srvRace.URL, "tenant-c", st)
	fRace.processPendingScanStatuses(ctx) // Receives stale 409 for V1
	if ok, _ := st.IsScanStatusCompactable(ctx, "tenant-c", evRace.EventID); ok {
		t.Fatalf("stale 409 must not ACK row")
	}
	// V2 MUST still be immediately eligible (not quarantined/backed off by stale V1 409) and deliver cleanly!
	pendingV2, err := st.GetPendingScanStatuses(ctx, 10)
	if err != nil || len(pendingV2) != 1 || pendingV2[0].ScanStatus != events.ScanStatusCompleteWithFindings {
		t.Fatalf("expected V2 un-conflicted and immediately pending after stale V1 409, got %+v err=%v", pendingV2, err)
	}
	fRace.processPendingScanStatuses(ctx)
	if ok, _ := st.IsScanStatusCompactable(ctx, "tenant-c", evRace.EventID); !ok {
		t.Fatalf("expected V2 committed and ACKed cleanly on subsequent delivery")
	}

	// 2. Multi-item batch exceeding 1 MiB (20 valid statuses x ~58 KiB each = ~1.16 MiB > 1 MiB)
	//    must be chunked cleanly <= 1 MiB without triggering HTTP 413!
	perItemErrs := make([]string, 16)
	errSeg := strings.Repeat("x", 3584) // 3.5 KiB (< 8 KiB max item), 16 * 3.5 KiB = 56 KiB (< 64 KiB total)
	for j := range perItemErrs {
		perItemErrs[j] = errSeg
	}
	var batchEvIDs []string
	for i := 0; i < 20; i++ {
		ev := &events.CanonicalEvent{
			EventID:       uuidFromSeed(6500 + i),
			TenantID:      "tenant-c",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "proc",
			Category:      "process",
			Severity:      "CRITICAL",
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := st.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := st.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
			Status:             events.ScanStatusFailed,
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			TotalRules:         16,
			RulesEvaluated:     16,
			Errors:             perItemErrs,
			DurationMS:         3,
		}); err != nil {
			t.Fatal(err)
		}
		batchEvIDs = append(batchEvIDs, ev.EventID)
	}

	var maxSeenBytes atomic.Int64
	var reqCount atomic.Int32
	srvChunk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		for {
			curMax := maxSeenBytes.Load()
			if int64(len(raw)) <= curMax || maxSeenBytes.CompareAndSwap(curMax, int64(len(raw))) {
				break
			}
		}
		if len(raw) > maxScanStatusRequestBytes {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		reqCount.Add(1)
		var req events.ScanStatusBatchRequest
		_ = json.Unmarshal(raw, &req)
		acks := make([]string, 0, len(req.Statuses))
		for _, item := range req.Statuses {
			acks = append(acks, item.StatusID)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
			DBCommitted:        true,
			TenantID:           "tenant-c",
			DeviceID:           req.DeviceID,
			CommittedStatusIDs: acks,
		})
	}))
	defer srvChunk.Close()

	fChunk := NewForwarder(srvChunk.URL, "tenant-c", st)
	fChunk.processPendingScanStatuses(ctx)

	if maxSeenBytes.Load() > maxScanStatusRequestBytes {
		t.Fatalf("forwarder sent chunk exceeding 1 MiB (%d bytes)", maxSeenBytes.Load())
	}
	if reqCount.Load() < 2 {
		t.Fatalf("expected 20x~58KiB batch split across >= 2 bounded HTTP requests, got %d", reqCount.Load())
	}
	for _, evID := range batchEvIDs {
		if ok, err := st.IsScanStatusCompactable(ctx, "tenant-c", evID); err != nil || !ok {
			t.Fatalf("expected chunked status %s ACKed cleanly, ok=%v err=%v", evID, ok, err)
		}
	}

	// 3. Single status hitting HTTP 413 from upstream proxy must transition to PERMANENT_OVERSIZED
	//    and NEVER remain in an endless retry loop.
	evSingle413, _ := seedScanStatusFixture(t, st, 6601, "tenant-c", events.ScanStatusFailed)
	var hits413 atomic.Int32
	srv413 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits413.Add(1)
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer srv413.Close()

	f413 := NewForwarder(srv413.URL, "tenant-c", st)
	f413.processPendingScanStatuses(ctx)
	f413.processPendingScanStatuses(ctx) // Second pass must NOT re-attempt permanently oversized item!
	if hits413.Load() != 1 {
		t.Fatalf("expected permanent halt after single-item HTTP 413, got %d HTTP attempts", hits413.Load())
	}
	if ok, _ := st.IsScanStatusCompactable(ctx, "tenant-c", evSingle413.EventID); ok {
		t.Fatalf("HTTP 413 permanent oversized row must remain status_acked = 0")
	}
	if acc := f413.Accounting(); acc.StatusPermanentFailureTotal != 1 {
		t.Fatalf("expected StatusPermanentFailureTotal=1, got %+v", acc)
	}

	// 4. Synchronous server HTTP 400 returning RejectedStatuses JSON transitions cleanly to PERMANENT_REJECTED
	//    and never enters an endless retry loop.
	ev400, sid400 := seedScanStatusFixture(t, st, 6602, "tenant-c", events.ScanStatusFailed)
	var hits400 atomic.Int32
	srv400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits400.Add(1)
		body, _ := io.ReadAll(r.Body)
		var req events.ScanStatusBatchRequest
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(events.ScanStatusBatchResponse{
			DBCommitted: true,
			TenantID:    "tenant-c",
			DeviceID:    req.DeviceID,
			RejectedStatuses: []events.ScanStatusRejectedItem{{
				StatusID: sid400,
				Reason:   "schema validation rejected",
			}},
		})
	}))
	defer srv400.Close()

	f400 := NewForwarder(srv400.URL, "tenant-c", st)
	f400.processPendingScanStatuses(ctx)
	f400.processPendingScanStatuses(ctx)
	if hits400.Load() != 1 {
		t.Fatalf("expected permanent halt after JSON 400 RejectedStatuses, got %d attempts", hits400.Load())
	}
	if ok, _ := st.IsScanStatusCompactable(ctx, "tenant-c", ev400.EventID); ok {
		t.Fatalf("PERMANENT_REJECTED row must keep status_acked = 0")
	}
	if acc := f400.Accounting(); acc.StatusPermanentFailureTotal != 1 {
		t.Fatalf("expected StatusPermanentFailureTotal=1 for 400 RejectedStatuses, got %+v", acc)
	}
}
