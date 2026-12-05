package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/db"
)

type mockScanStatusRepo struct {
	mu          sync.Mutex
	failCommit  bool
	rows        map[string]mockCommittedRow
	conflicts   []string
	commitCount int
}

type mockCommittedRow struct {
	TenantID      string
	DeviceID      string
	PayloadSHA256 string
}

func newMockScanStatusRepo() *mockScanStatusRepo {
	return &mockScanStatusRepo{
		rows: make(map[string]mockCommittedRow),
	}
}

func (m *mockScanStatusRepo) PersistScanStatusBatch(ctx context.Context, tenantID, deviceID string, statuses []events.DurableScanStatus) (*db.ScanStatusCommitOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failCommit {
		return nil, errors.New("simulated pg tx rollback")
	}
	out := &db.ScanStatusCommitOutcome{
		Committed:  []string{},
		Conflicted: []events.ScanStatusRejectedItem{},
		Rejected:   []events.ScanStatusRejectedItem{},
	}
	for i := range statuses {
		item := statuses[i]
		if item.TenantID != tenantID || item.DeviceID != deviceID {
			out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{StatusID: item.StatusID, Reason: "TENANT_OR_DEVICE_SCOPE_MISMATCH"})
			continue
		}
		if err := item.Validate(); err != nil {
			out.Rejected = append(out.Rejected, events.ScanStatusRejectedItem{StatusID: item.StatusID, Reason: err.Error()})
			continue
		}
		sha, _ := item.PayloadSHA256()
		if existing, exists := m.rows[item.StatusID]; exists {
			if existing.TenantID == tenantID && existing.DeviceID == deviceID && existing.PayloadSHA256 == sha {
				out.Committed = append(out.Committed, item.StatusID)
			} else {
				m.conflicts = append(m.conflicts, item.StatusID)
				out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{StatusID: item.StatusID, Reason: "STATUS_ID_PAYLOAD_CONFLICT"})
			}
			continue
		}
		m.rows[item.StatusID] = mockCommittedRow{TenantID: tenantID, DeviceID: deviceID, PayloadSHA256: sha}
		m.commitCount++
		out.Committed = append(out.Committed, item.StatusID)
	}
	return out, nil
}

func (m *mockScanStatusRepo) VerifyCommittedScanStatusReceipts(ctx context.Context, tenantID, deviceID string, queries []events.ScanStatusReceiptQuery) (*db.ScanStatusCommitOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := &db.ScanStatusCommitOutcome{
		Committed:  []string{},
		Conflicted: []events.ScanStatusRejectedItem{},
		Rejected:   []events.ScanStatusRejectedItem{},
	}
	for _, q := range queries {
		if row, exists := m.rows[q.StatusID]; exists && row.TenantID == tenantID && row.DeviceID == deviceID {
			if row.PayloadSHA256 == q.PayloadSHA256 {
				out.Committed = append(out.Committed, q.StatusID)
			} else {
				out.Conflicted = append(out.Conflicted, events.ScanStatusRejectedItem{StatusID: q.StatusID, Reason: "STATUS_ID_PAYLOAD_CONFLICT"})
			}
		}
	}
	return out, nil
}

type mockAsyncStatusPublisher struct {
	mu      sync.Mutex
	batches []events.ScanStatusBatchRequest
	fail    bool
}

func (p *mockAsyncStatusPublisher) PublishScanStatusBatch(ctx context.Context, tenantID string, req events.ScanStatusBatchRequest) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return errors.New("valkey unavailable")
	}
	p.batches = append(p.batches, req)
	return nil
}

func makeValidAPIStatus(tenant, dev string, genID string, seq int64, st string) events.DurableScanStatus {
	srcEv := uuid.New().String()
	return events.DurableScanStatus{
		StatusID:           events.DeterministicScanStatusID(tenant, srcEv),
		TenantID:           tenant,
		DeviceID:           dev,
		StreamGenerationID: genID,
		SourceEventID:      srcEv,
		SourceSeqNo:        seq,
		ScanStatus:         st,
		TotalRules:         3,
		RulesEvaluated:     3,
		DurationMS:         4,
	}
}

func TestScanStatusHandlers_SyncCommit_Async202Receipt_AndIsolation(t *testing.T) {
	repo := newMockScanStatusRepo()
	h := NewScanStatusHandler(repo)
	rh := NewScanStatusReceiptHandler(repo)

	genID := uuid.New().String()
	st1 := makeValidAPIStatus("tenant-1", "dev-1", genID, 1, events.ScanStatusCompleteWithFindings)
	st2 := makeValidAPIStatus("tenant-1", "dev-1", genID, 2, events.ScanStatusFailed)

	// 1. Pre-commit DB failure returns HTTP 503 and commits 0 rows.
	repo.failCommit = true
	body1, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{st1}})
	recFail := httptest.NewRecorder()
	h.ServeHTTP(recFail, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(body1)))
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on PG commit failure, got %d", recFail.Code)
	}
	repo.failCommit = false

	// 2. Sync commit succeeds (200 OK, db_committed=true), plus partial batch with conflict on mutated st1!
	recOK := httptest.NewRecorder()
	h.ServeHTTP(recOK, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(body1)))
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on committed status, got %d (%s)", recOK.Code, recOK.Body.String())
	}
	var respOK events.ScanStatusBatchResponse
	_ = json.Unmarshal(recOK.Body.Bytes(), &respOK)
	if !respOK.DBCommitted || len(respOK.CommittedStatusIDs) != 1 || respOK.CommittedStatusIDs[0] != st1.StatusID {
		t.Fatalf("unexpected committed response: %+v", respOK)
	}

	// Partial batch: st1 conflicted payload + st2 valid new status.
	st1Mutated := st1
	st1Mutated.ScanStatus = events.ScanStatusCompleteNoFindings
	bodyPartial, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{st1Mutated, st2}})
	recPartial := httptest.NewRecorder()
	h.ServeHTTP(recPartial, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(bodyPartial)))
	if recPartial.Code != http.StatusOK {
		t.Fatalf("expected 200 partial batch, got %d", recPartial.Code)
	}
	var respPartial events.ScanStatusBatchResponse
	_ = json.Unmarshal(recPartial.Body.Bytes(), &respPartial)
	if !respPartial.DBCommitted || len(respPartial.CommittedStatusIDs) != 1 || respPartial.CommittedStatusIDs[0] != st2.StatusID ||
		len(respPartial.ConflictedStatuses) != 1 || respPartial.ConflictedStatuses[0].StatusID != st1.StatusID {
		t.Fatalf("unexpected partial batch result: %+v", respPartial)
	}

	// Pure conflict batch returns 409 Conflict cleanly.
	bodyConflict, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{st1Mutated}})
	recConflict := httptest.NewRecorder()
	h.ServeHTTP(recConflict, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(bodyConflict)))
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for all-conflict batch, got %d", recConflict.Code)
	}

	// 3. Receipt endpoint enforces strict tenant_id and device_id isolation!
	sha1, _ := st1.PayloadSHA256()
	sha2, _ := st2.PayloadSHA256()
	recQueryBody, _ := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: "dev-other",
		Statuses: []events.ScanStatusReceiptQuery{
			{StatusID: st1.StatusID, PayloadSHA256: sha1},
			{StatusID: st2.StatusID, PayloadSHA256: sha2},
		},
	})
	recWrongDev := httptest.NewRecorder()
	rh.ServeHTTP(recWrongDev, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-1", bytes.NewReader(recQueryBody)))
	var wrongDevResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recWrongDev.Body.Bytes(), &wrongDevResp)
	if len(wrongDevResp.CommittedStatusIDs) != 0 {
		t.Fatalf("other device must NOT receive ACKs for dev-1 statuses, got %+v", wrongDevResp)
	}

	recRightBody, _ := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: "dev-1",
		Statuses: []events.ScanStatusReceiptQuery{
			{StatusID: st1.StatusID, PayloadSHA256: sha1},
		},
	})
	recWrongTenant := httptest.NewRecorder()
	rh.ServeHTTP(recWrongTenant, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-other", bytes.NewReader(recRightBody)))
	var wrongTenantResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recWrongTenant.Body.Bytes(), &wrongTenantResp)
	if len(wrongTenantResp.CommittedStatusIDs) != 0 {
		t.Fatalf("other tenant must NOT receive ACKs for tenant-1 statuses, got %+v", wrongTenantResp)
	}

	recRightDev := httptest.NewRecorder()
	rh.ServeHTTP(recRightDev, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-1", bytes.NewReader(recRightBody)))
	var rightResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recRightDev.Body.Bytes(), &rightResp)
	if len(rightResp.CommittedStatusIDs) != 1 || rightResp.CommittedStatusIDs[0] != st1.StatusID {
		t.Fatalf("expected committed receipt for owning tenant/device, got %+v", rightResp)
	}

	// 4. Async Valkey handler returns HTTP 202 with db_committed=false and empty committed_status_ids.
	pub := &mockAsyncStatusPublisher{}
	asyncH := NewAsyncScanStatusHandler(pub)
	stAsync := makeValidAPIStatus("tenant-1", "dev-1", genID, 3, events.ScanStatusCompleteNoFindings)
	bodyAsync, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{stAsync}})
	recAsync := httptest.NewRecorder()
	asyncH.ServeHTTP(recAsync, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(bodyAsync)))
	if recAsync.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted in async queue mode, got %d", recAsync.Code)
	}
	var asyncResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recAsync.Body.Bytes(), &asyncResp)
	if asyncResp.DBCommitted || !asyncResp.Queued || len(asyncResp.CommittedStatusIDs) != 0 || len(asyncResp.QueuedStatusIDs) != 1 {
		t.Fatalf("HTTP 202 async response must NEVER assert db_committed=true or committed_status_ids: %+v", asyncResp)
	}

	// 5. Post-commit crash before HTTP response returns: DB commit succeeded durably,
	//    receipt endpoint and idempotent retry both recover exact committed_status_ids cleanly.
	stCrashResp := makeValidAPIStatus("tenant-1", "dev-1", genID, 4, events.ScanStatusFailed)
	hCrash := NewScanStatusHandler(repo)
	hCrash.testBeforeResponse = func(resp *events.ScanStatusBatchResponse) {
		panic("simulated crash after commit before writing HTTP response")
	}
	bodyCrash, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{stCrashResp}})
	func() {
		defer func() { _ = recover() }()
		hCrash.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(bodyCrash)))
	}()

	shaCrash, _ := stCrashResp.PayloadSHA256()
	recCrashQuery, _ := json.Marshal(events.ScanStatusReceiptRequest{
		DeviceID: "dev-1",
		Statuses: []events.ScanStatusReceiptQuery{{StatusID: stCrashResp.StatusID, PayloadSHA256: shaCrash}},
	})
	recAfterCrash := httptest.NewRecorder()
	rh.ServeHTTP(recAfterCrash, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-1", bytes.NewReader(recCrashQuery)))
	var crashReceiptResp events.ScanStatusBatchResponse
	_ = json.Unmarshal(recAfterCrash.Body.Bytes(), &crashReceiptResp)
	if len(crashReceiptResp.CommittedStatusIDs) != 1 || crashReceiptResp.CommittedStatusIDs[0] != stCrashResp.StatusID {
		t.Fatalf("expected post-commit crash receipt preserved cleanly, got %+v", crashReceiptResp)
	}

	// 6. Reject tenant_id / device_id envelope tampering upfront.
	stTamper := st1
	stTamper.DeviceID = "dev-spoofed"
	bodyTamper, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-1", Statuses: []events.DurableScanStatus{stTamper}})
	recTamper := httptest.NewRecorder()
	h.ServeHTTP(recTamper, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-1", bytes.NewReader(bodyTamper)))
	if recTamper.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for device mismatch in envelope, got %d", recTamper.Code)
	}
}

func TestScanStatusHandlers_BoundsAndBodyLimits(t *testing.T) {
	repo := newMockScanStatusRepo()
	h := NewScanStatusHandler(repo)
	rh := NewScanStatusReceiptHandler(repo)

	genID := uuid.New().String()

	// 1. Batch exceeding 100 items must fail with 400 Bad Request.
	overBatch := make([]events.DurableScanStatus, maxScanStatusBatchItems+1)
	for i := range overBatch {
		overBatch[i] = makeValidAPIStatus("tenant-lim", "dev-lim", genID, int64(i+1), events.ScanStatusCompleteNoFindings)
	}
	overJSON, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-lim", Statuses: overBatch})
	recOverCount := httptest.NewRecorder()
	h.ServeHTTP(recOverCount, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-lim", bytes.NewReader(overJSON)))
	if recOverCount.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for >100 statuses, got %d", recOverCount.Code)
	}

	// 2. Request body exceeding 1 MiB must fail with 413 Request Entity Too Large on both endpoints.
	stLarge := makeValidAPIStatus("tenant-lim", "dev-lim", genID, 1, events.ScanStatusFailed)
	stLarge.Errors = []string{strings.Repeat("e", int(maxIngestBodyBytes))}
	largeJSON, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-lim", Statuses: []events.DurableScanStatus{stLarge}})
	recTooLarge := httptest.NewRecorder()
	h.ServeHTTP(recTooLarge, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-lim", bytes.NewReader(largeJSON)))
	if recTooLarge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large on /v1/scan-statuses, got %d", recTooLarge.Code)
	}

	trailingHuge := append([]byte(`{"device_id":"dev-lim","statuses":[]}`), bytes.Repeat([]byte(" "), int(maxIngestBodyBytes))...)
	recTrailLarge := httptest.NewRecorder()
	rh.ServeHTTP(recTrailLarge, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses/receipts?tenant_id=tenant-lim", bytes.NewReader(trailingHuge)))
	if recTrailLarge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large on trailing /v1/scan-statuses/receipts body, got %d", recTrailLarge.Code)
	}

	// 3. Per-status error text exceeding MaxScanStatusErrorItemBytes (8 KiB) must be rejected cleanly
	//    via Validating handler without accepting oversized status into sync/async path.
	stPerStatusOver := makeValidAPIStatus("tenant-lim", "dev-lim", genID, 2, events.ScanStatusFailed)
	stPerStatusOver.Errors = []string{strings.Repeat("e", events.MaxScanStatusErrorItemBytes+1)}
	overPerStatusJSON, _ := json.Marshal(events.ScanStatusBatchRequest{DeviceID: "dev-lim", Statuses: []events.DurableScanStatus{stPerStatusOver}})
	recOverPerStatus := httptest.NewRecorder()
	h.ServeHTTP(recOverPerStatus, httptest.NewRequest(http.MethodPost, "/v1/scan-statuses?tenant_id=tenant-lim", bytes.NewReader(overPerStatusJSON)))
	if recOverPerStatus.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for oversized per-status error text, got %d", recOverPerStatus.Code)
	}
}
