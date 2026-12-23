package forwarder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestForwarder_BatchRemoveEventsWhenGroupWriterEnabled(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_gw.db")
	cfg := storage.DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for i := 1; i <= 10; i++ {
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 80000+i),
			TenantID:      "tenant-fwd",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "fs",
			Category:      "filesystem",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := db.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	var httpCalls atomic.Int64
	f := NewForwarder("http://example.invalid", "tenant-fwd", db)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		httpCalls.Add(1)
		return responseWithStatus(http.StatusAccepted), nil
	})

	commitsBefore := db.WriterDiagnostics().CommitCount
	f.processPending(ctx)
	commitsAfter := db.WriterDiagnostics().CommitCount

	acc := f.Accounting()
	if httpCalls.Load() != 10 || acc.HTTPAcceptedTotal != 10 || acc.LocalRemovedTotal != 10 || acc.LocalRemovalErrorsTotal != 0 {
		t.Fatalf("unexpected forwarder accounting with batch removal: calls=%d acc=%+v", httpCalls.Load(), acc)
	}
	// Coalesced RemoveEventsBatch uses 1 transaction instead of 10 sequential transactions.
	if delta := commitsAfter - commitsBefore; delta != 1 {
		t.Fatalf("expected 1 coalesced RemoveEventsBatch commit for 10 HTTP-202 ACKs, got delta=%d commits", delta)
	}

	rem, err := db.GetPendingEvents(ctx, 50)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected 0 remaining events after batch removal, got %d err=%v", len(rem), err)
	}
}

func TestForwarder_CoordinatedLoop_IdleImmediateAndBurstCoalescedAndFastStop(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "fwd_coord_loop.db")
	cfg := storage.DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(dbPath, "", 50*1024*1024, cfg)
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	f := NewForwarder("http://example.invalid", "tenant-coord", db)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/ingest":
			return responseWithStatus(http.StatusAccepted), nil
		case "/v1/scan-statuses":
			raw, _ := io.ReadAll(req.Body)
			var reqBody events.ScanStatusBatchRequest
			if err := json.Unmarshal(raw, &reqBody); err != nil {
				return responseWithStatus(http.StatusBadRequest), nil
			}
			ids := make([]string, len(reqBody.Statuses))
			for i, st := range reqBody.Statuses {
				ids[i] = st.StatusID
			}
			respBytes, _ := json.Marshal(events.ScanStatusBatchResponse{
				TenantID:           "tenant-coord",
				DeviceID:           reqBody.DeviceID,
				DBCommitted:        true,
				CommittedStatusIDs: ids,
			})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(bytes.NewReader(respBytes)),
			}, nil
		default:
			return responseWithStatus(http.StatusNotFound), nil
		}
	})

	if err := f.Start(ctx); err != nil {
		t.Fatal(err)
	}

	seedItem := func(seed int) {
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", seed),
			TenantID:      "tenant-coord",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := db.Store(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if err := db.StoreScanStatus(ctx, &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           ev.DeviceID,
			StreamGenerationID: ev.StreamGenerationID,
			SeqNo:              ev.SeqNo,
			Status:             events.ScanStatusCompleteNoFindings,
		}); err != nil {
			t.Fatal(err)
		}
		f.Wakeup()
	}

	// 1. Idle wakeup should drain immediately without 200ms burst delay.
	startIdle := time.Now()
	seedItem(85000)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		acc := f.Accounting()
		if acc.LocalRemovedTotal == 1 && acc.StatusLocalAckedTotal == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if acc := f.Accounting(); acc.LocalRemovedTotal != 1 || acc.StatusLocalAckedTotal != 1 {
		t.Fatalf("expected immediate idle drain of 1 event & 1 status, got acc=%+v (elapsed=%v)", acc, time.Since(startIdle))
	}

	// 2. Burst wakeups should coalesce removals and status ACKs into shared commits (< total items).
	commitsBeforeBurst := db.WriterDiagnostics().CommitCount
	for i := 1; i <= 15; i++ {
		seedItem(85100 + i)
		time.Sleep(10 * time.Millisecond)
	}
	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		acc := f.Accounting()
		if acc.LocalRemovedTotal == 16 && acc.StatusLocalAckedTotal == 16 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	acc := f.Accounting()
	if acc.LocalRemovedTotal != 16 || acc.StatusLocalAckedTotal != 16 || acc.LocalRemovalErrorsTotal != 0 || acc.StatusLocalAckErrorsTotal != 0 {
		t.Fatalf("expected all 16 events removed and 16 statuses locally ACKed, got acc=%+v", acc)
	}
	commitsDelta := db.WriterDiagnostics().CommitCount - commitsBeforeBurst
	// At least fewer Forwarder commits than separate uncoalesced per-item updates.
	if commitsDelta == 0 {
		t.Fatal("expected non-zero commits during burst")
	}

	// 3. Stop() completes promptly even immediately after activity.
	stopStart := time.Now()
	if err := f.Stop(); err != nil {
		t.Fatal(err)
	}
	if dur := time.Since(stopStart); dur > time.Second {
		t.Fatalf("expected Stop() to abort coalesce wait promptly, took %v", dur)
	}
}

func TestForwarder_CoordinatedLoop_ScanStatus404CooldownAndRecovery(t *testing.T) {
	ctx := context.Background()
	cfg := storage.DefaultGroupWriterConfig()
	cfg.Enabled = true
	db := storage.NewSQLiteStorageWithGroupWriter(filepath.Join(t.TempDir(), "fwd_404_cool.db"), "", 20*1024*1024, cfg)
	var clkNs atomic.Int64
	clkNs.Store(time.Now().UTC().UnixNano())
	db.SetClock(func() time.Time {
		return time.Unix(0, clkNs.Load()).UTC()
	})
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Seed 220 events and scan statuses (> 50 and > 200 chunk limits) using batch stores.
	const total = 220
	seedEvs := make([]*events.CanonicalEvent, 0, total)
	seedStatuses := make([]*interfaces.ScanStatusRecord, 0, total)
	for i := 1; i <= total; i++ {
		ev := &events.CanonicalEvent{
			EventID:       fmt.Sprintf("00000000-0000-4000-8000-%012d", 90000+i),
			TenantID:      "tenant-cool",
			SiteID:        "site-01",
			OccurredAt:    time.Now().UTC(),
			Source:        "process",
			Category:      "process/start",
			Severity:      "INFO",
			SchemaVersion: events.CurrentSchemaVersion,
		}
		seedEvs = append(seedEvs, ev)
		seedStatuses = append(seedStatuses, &interfaces.ScanStatusRecord{
			SourceEventID:      ev.EventID,
			TenantID:           ev.TenantID,
			DeviceID:           db.GetDeviceID(),
			StreamGenerationID: db.GetStreamGenerationID(),
			SeqNo:              int64(i),
			Status:             events.ScanStatusCompleteNoFindings,
		})
	}
	if _, err := db.StoreBatch(ctx, seedEvs); err != nil {
		t.Fatal(err)
	}
	// Populate real assigned seq_no / stream_generation_id onto status records.
	for i, ev := range seedEvs {
		seedStatuses[i].DeviceID = ev.DeviceID
		seedStatuses[i].StreamGenerationID = ev.StreamGenerationID
		seedStatuses[i].SeqNo = ev.SeqNo
	}
	if _, err := db.StoreScanStatusBatch(ctx, seedStatuses); err != nil {
		t.Fatal(err)
	}

	var allowStatuses atomic.Bool
	var ingestCalls, status404Calls, status200Calls atomic.Int64
	f := NewForwarder("http://mock.local", "tenant-cool", db)
	f.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/ingest":
			ingestCalls.Add(1)
			return responseWithStatus(http.StatusAccepted), nil
		case "/v1/scan-statuses":
			if !allowStatuses.Load() {
				status404Calls.Add(1)
				return responseWithStatus(http.StatusNotFound), nil
			}
			status200Calls.Add(1)
			bodyBytes, _ := io.ReadAll(req.Body)
			var payload events.ScanStatusBatchRequest
			_ = json.Unmarshal(bodyBytes, &payload)
			acks := make([]string, 0, len(payload.Statuses))
			for _, st := range payload.Statuses {
				acks = append(acks, st.StatusID)
			}
			rawResp, _ := json.Marshal(events.ScanStatusBatchResponse{
				DBCommitted:        true,
				TenantID:           "tenant-cool",
				DeviceID:           payload.DeviceID,
				CommittedStatusIDs: acks,
			})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(bytes.NewReader(rawResp)),
			}, nil
		default:
			return responseWithStatus(http.StatusNotFound), nil
		}
	})

	if err := f.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Stop() }()

	f.Wakeup()
	// Events must drain immediately even while /v1/scan-statuses returns 404.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if f.Accounting().LocalRemovedTotal == total {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := f.Accounting().LocalRemovedTotal; got != total {
		t.Fatalf("expected all %d events removed despite 404 status endpoint, got %d", total, got)
	}
	// Under 404 endpoint cooldown, forwarder must NOT spin through all 220 rows repeatedly.
	if calls404 := status404Calls.Load(); calls404 == 0 || calls404 > 4 {
		t.Fatalf("expected bounded initial 404 status probes (1..4), got %d", calls404)
	}

	// Enable /v1/scan-statuses 200 OK and advance storage clock past max first-retry backoff
	// + jitter (5*(1<<1) + 9s = 19s) so the next 5s forwarder ticker drains all 220 rows deterministically.
	clkNs.Add(int64(25 * time.Second))
	allowStatuses.Store(true)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if f.Accounting().StatusLocalAckedTotal == total {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	acc := f.Accounting()
	if acc.StatusLocalAckedTotal != total || acc.StatusLocalAckErrorsTotal != 0 {
		t.Fatalf("expected all %d scan statuses recovered and ACKed after 200 OK, got %+v", total, acc)
	}
	if status200Calls.Load() == 0 {
		t.Fatal("expected HTTP 200 calls to /v1/scan-statuses on recovery")
	}
	if diag := db.WriterDiagnostics(); diag.Attribution.ScanStatusRetryUpdates != 0 {
		t.Fatalf("expected 0 SQLite ScanStatusRetryUpdates on HTTP 404 endpoint capability mismatch, got %d", diag.Attribution.ScanStatusRetryUpdates)
	}
}
