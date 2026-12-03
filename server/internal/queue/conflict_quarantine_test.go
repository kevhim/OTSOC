package queue

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"redcyberfox/pkg/events"
	"redcyberfox/server/internal/api"
	"redcyberfox/server/internal/db"
)

func setupLivePostgresAndValkey(t *testing.T) (*db.Repository, *pgxpool.Pool, *redis.Client, string, string) {
	t.Helper()
	pgURL := os.Getenv("DATABASE_URL")
	if pgURL == "" {
		t.Skipf("DATABASE_URL not set, live PostgreSQL/Valkey quarantine test requires PostgreSQL")
	}
	valkeyAddr := os.Getenv("VALKEY_ADDR")
	if valkeyAddr == "" {
		valkeyAddr = "localhost:6379"
	}

	rdb := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		rdb.Close()
		t.Skipf("Valkey not available at %s, skipping live queue conflict quarantine test: %v", valkeyAddr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	adminPool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatalf("connect admin pg pool: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Fatalf("ping pg: %v", err)
	}

	schema := fmt.Sprintf("test_q_quar_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %q", schema)); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %q CASCADE", schema))
		adminPool.Close()
	})

	migDir := filepath.Join("..", "..", "migrations")
	files, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}
	conn, err := adminPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire conn: %v", err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET search_path TO %q", schema)); err != nil {
		conn.Release()
		t.Fatalf("set search_path: %v", err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".sql") {
			continue
		}
		sqlBytes, readErr := os.ReadFile(filepath.Join(migDir, f.Name()))
		if readErr != nil {
			conn.Release()
			t.Fatalf("read migration %s: %v", f.Name(), readErr)
		}
		if _, execErr := conn.Exec(ctx, string(sqlBytes)); execErr != nil {
			conn.Release()
			t.Fatalf("apply migration %s: %v", f.Name(), execErr)
		}
	}
	conn.Release()

	cfg, err := pgxpool.ParseConfig(pgURL)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8
	cfg.AfterConnect = func(cctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(cctx, fmt.Sprintf("SET search_path TO %q", schema))
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	repo, err := db.NewRepositoryWithQuarantineConfig(pool, key, true)
	if err != nil {
		t.Fatal(err)
	}

	streamName := fmt.Sprintf("test_sg_stream_%d", time.Now().UnixNano())
	groupName := fmt.Sprintf("test_sg_group_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), streamName).Err()
	})

	return repo, pool, rdb, streamName, groupName
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestAsyncConflictQuarantine_PostgresAndValkeyEndToEnd(t *testing.T) {
	repo, pool, rdb, streamName, groupName := setupLivePostgresAndValkey(t)
	ctx := context.Background()

	producer := NewProducer(rdb, streamName)
	ingestHandler := api.NewIngestHandler(producer)
	readHandler := api.NewReadHandler(pool)

	postIngest := func(ev *events.CanonicalEvent) {
		payload, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/ingest?tenant_id="+ev.TenantID, bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		ingestHandler.ServeHTTP(w, req)
		if w.Code != http.StatusAccepted {
			t.Fatalf("expected HTTP 202 Accepted for event %s, got %d: %s", ev.EventID, w.Code, w.Body.String())
		}
	}

	devID := "edge-async-01"
	genID := uuid.New().String()

	// 1. Ingest winning event E1 via HTTP 202 -> consumed into PostgreSQL.
	ev1 := &events.CanonicalEvent{
		EventID:            uuid.New().String(),
		TenantID:           "tenant-async",
		SiteID:             "site-1",
		AssetID:            "hmi-01",
		DeviceID:           devID,
		StreamGenerationID: genID,
		OccurredAt:         time.Now().UTC(),
		SeqNo:              1,
		Source:             "process",
		Category:           "process/exec",
		Severity:           "INFO",
		Metadata:           map[string]interface{}{"exe": "/usr/bin/normal"},
		SchemaVersion:      events.CurrentSchemaVersion,
	}
	postIngest(ev1)

	consumer1 := NewConsumer(rdb, repo, streamName, groupName, "worker-1")
	consumer1.minIdleTime = 20 * time.Millisecond
	c1Ctx, c1Cancel := context.WithCancel(ctx)
	c1Done := make(chan struct{})
	go func() {
		_ = consumer1.Start(c1Ctx)
		close(c1Done)
	}()

	waitUntil(t, 5*time.Second, "E1 committed in events and ACKed in Valkey", func() bool {
		var cnt int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE event_id = $1::uuid`, ev1.EventID).Scan(&cnt); err != nil || cnt != 1 {
			return false
		}
		pend, pErr := rdb.XPending(ctx, streamName, groupName).Result()
		return pErr == nil && pend.Count == 0
	})
	c1Cancel()
	<-c1Done

	// 2. Test 6: Inject real PostgreSQL quarantine persistence failure via trigger before processing conflicting E2.
	if _, err := pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION fail_quarantine_insert_for_test() RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'simulated quarantine storage failure';
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER trg_fail_quarantine_for_test
			BEFORE INSERT ON quarantined_conflict_events
			FOR EACH ROW EXECUTE FUNCTION fail_quarantine_insert_for_test();
	`); err != nil {
		t.Fatalf("create quarantine failure trigger: %v", err)
	}

	ev2 := &events.CanonicalEvent{
		EventID:            uuid.New().String(),
		TenantID:           "tenant-async",
		SiteID:             "site-1",
		AssetID:            "hmi-01",
		DeviceID:           devID,
		StreamGenerationID: genID,
		OccurredAt:         time.Now().UTC(),
		SeqNo:              1,
		Source:             "process",
		Category:           "process/exec",
		Severity:           "CRITICAL",
		Src:                "192.168.55.120",
		Dst:                "10.88.77.66",
		Metadata: map[string]interface{}{
			"command_line": "SECRET_CONFLICT_CMD --token=topsecret",
		},
		SchemaVersion: events.CurrentSchemaVersion,
	}
	// Endpoint receives HTTP 202 and deletes its local SQLite copy.
	postIngest(ev2)

	dlqBefore, _ := rdb.XLen(ctx, "ot_events_dlq").Result()

	consumerFail := NewConsumer(rdb, repo, streamName, groupName, "worker-fail")
	consumerFail.minIdleTime = 20 * time.Millisecond
	cfCtx, cfCancel := context.WithCancel(ctx)
	cfDone := make(chan struct{})
	go func() {
		_ = consumerFail.Start(cfCtx)
		close(cfDone)
	}()

	// Verify message was attempted, left UN-ACKED in Valkey PEL (XPENDING == 1), zero quarantine committed, zero DLQ entry emitted.
	waitUntil(t, 5*time.Second, "conflicting E2 enters Valkey PEL while quarantine fails", func() bool {
		pend, pErr := rdb.XPending(ctx, streamName, groupName).Result()
		return pErr == nil && pend.Count == 1
	})
	time.Sleep(150 * time.Millisecond)
	cfCancel()
	<-cfDone

	var qCountDuringFail, cCountDuringFail int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&qCountDuringFail)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM stream_generation_conflicts WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&cCountDuringFail)
	if qCountDuringFail != 0 || cCountDuringFail != 0 {
		t.Fatalf("expected rollback on quarantine write failure, got conflicts=%d payloads=%d", cCountDuringFail, qCountDuringFail)
	}
	dlqAfterFail, _ := rdb.XLen(ctx, "ot_events_dlq").Result()
	if dlqAfterFail != dlqBefore {
		t.Fatalf("must NOT emit DLQ/ACK while quarantine persistence failed (before=%d after=%d)", dlqBefore, dlqAfterFail)
	}
	pendAfterFail, err := rdb.XPending(ctx, streamName, groupName).Result()
	if err != nil || pendAfterFail.Count != 1 {
		t.Fatalf("expected failed quarantine message to remain pending in Valkey PEL, got err=%v count=%+v", err, pendAfterFail)
	}

	// 3. Test 5 + Test 6 recovery: Drop failure trigger -> restart consumer -> redelivery persists quarantine BEFORE XAck.
	if _, err := pool.Exec(ctx, `DROP TRIGGER trg_fail_quarantine_for_test ON quarantined_conflict_events;`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // Ensure p.Idle > minIdleTime (20ms)

	var hookMu sync.Mutex
	var preAckQuarantined bool
	var preAckStillPendingInValkey bool
	var capturedConflictID string

	consumerRecover := NewConsumer(rdb, repo, streamName, groupName, "worker-recover")
	consumerRecover.minIdleTime = 20 * time.Millisecond
	consumerRecover.testBeforeXAck = func(msgID string, hookedEv *events.CanonicalEvent, conflictErr error) {
		hookMu.Lock()
		defer hookMu.Unlock()
		var ce *db.StreamGenerationConflictError
		if errors.As(conflictErr, &ce) {
			capturedConflictID = ce.ConflictID
		}
		var qCnt int
		_ = pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, hookedEv.EventID).Scan(&qCnt)
		pend, pErr := rdb.XPending(context.Background(), streamName, groupName).Result()
		preAckQuarantined = (qCnt == 1)
		preAckStillPendingInValkey = (pErr == nil && pend.Count == 1)
	}

	crCtx, crCancel := context.WithCancel(ctx)
	crDone := make(chan struct{})
	go func() {
		_ = consumerRecover.Start(crCtx)
		close(crDone)
	}()

	waitUntil(t, 5*time.Second, "redelivered E2 durably quarantined and ACKed", func() bool {
		pend, pErr := rdb.XPending(ctx, streamName, groupName).Result()
		return pErr == nil && pend.Count == 0
	})
	crCancel()
	<-crDone

	hookMu.Lock()
	okPreAckQ := preAckQuarantined
	okPreAckPend := preAckStillPendingInValkey
	cID := capturedConflictID
	hookMu.Unlock()

	if !okPreAckQ || !okPreAckPend || cID == "" {
		t.Fatalf("expected durable PG quarantine BEFORE XAck while pending in Valkey: preAckQ=%v preAckPend=%v conflictID=%q",
			okPreAckQ, okPreAckPend, cID)
	}

	// Verify winning event E1 untouched and NOT overwritten.
	var winningID string
	_ = pool.QueryRow(ctx, `SELECT event_id::text FROM events WHERE device_id = $1 AND stream_generation_id = $2::uuid AND seq_no = 1`, devID, genID).Scan(&winningID)
	if winningID != ev1.EventID {
		t.Fatalf("conflict overwrote winning event E1: got %q want %q", winningID, ev1.EventID)
	}

	// 4. Test 4: Simulate replay after consumer restart of an identical conflict event -> idempotent 1 conflict/quarantine row, clean XAck.
	postIngest(ev2)
	consumerRestart := NewConsumer(rdb, repo, streamName, groupName, "worker-restarted")
	consumerRestart.minIdleTime = 20 * time.Millisecond
	c3Ctx, c3Cancel := context.WithCancel(ctx)
	c3Done := make(chan struct{})
	go func() {
		_ = consumerRestart.Start(c3Ctx)
		close(c3Done)
	}()
	waitUntil(t, 5*time.Second, "replayed conflict E2 handled idempotently and ACKed", func() bool {
		pend, pErr := rdb.XPending(ctx, streamName, groupName).Result()
		return pErr == nil && pend.Count == 0
	})
	c3Cancel()
	<-c3Done

	var finalMetaCnt, finalPayloadCnt int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM stream_generation_conflicts WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&finalMetaCnt)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&finalPayloadCnt)
	if finalMetaCnt != 1 || finalPayloadCnt != 1 {
		t.Fatalf("expected idempotent 1 conflict and 1 quarantine row across replay, got meta=%d payload=%d", finalMetaCnt, finalPayloadCnt)
	}

	// 5. Verify normal event/alert read APIs NEVER expose quarantined E2, while authorized recovery recovers intact E2.
	reqEvents := httptest.NewRequest(http.MethodGet, "/v1/events?tenant_id=tenant-async", nil)
	wEvents := httptest.NewRecorder()
	readHandler.ServeEvents(wEvents, reqEvents)
	if wEvents.Code != http.StatusOK {
		t.Fatalf("GET /v1/events returned %d", wEvents.Code)
	}
	if strings.Contains(wEvents.Body.String(), ev2.EventID) || strings.Contains(wEvents.Body.String(), "SECRET_CONFLICT_CMD") {
		t.Fatalf("normal /v1/events exposed quarantined conflicting event: %s", wEvents.Body.String())
	}

	reqAlerts := httptest.NewRequest(http.MethodGet, "/v1/alerts?tenant_id=tenant-async", nil)
	wAlerts := httptest.NewRecorder()
	readHandler.ServeAlerts(wAlerts, reqAlerts)
	if wAlerts.Code != http.StatusOK || strings.Contains(wAlerts.Body.String(), ev2.EventID) {
		t.Fatalf("normal /v1/alerts exposed quarantined event or failed: code=%d body=%s", wAlerts.Code, wAlerts.Body.String())
	}

	// Verify authorized investigation recovers complete original conflicting event E2.
	recovered, err := repo.GetQuarantinedConflictEvent(ctx, "tenant-async", cID)
	if err != nil {
		t.Fatalf("authorized recovery failed: %v", err)
	}
	if recovered.Event.EventID != ev2.EventID ||
		recovered.Event.Src != "192.168.55.120" ||
		recovered.Event.Dst != "10.88.77.66" ||
		recovered.Event.Metadata["command_line"] != "SECRET_CONFLICT_CMD --token=topsecret" {
		t.Fatalf("recovered quarantined event lost required content: %+v", recovered.Event)
	}

	// Verify ot_events_dlq entry references conflict_id without leaking command lines or IPs.
	dlqMsgs, err := rdb.XRevRangeN(ctx, "ot_events_dlq", "+", "-", 10).Result()
	if err != nil || len(dlqMsgs) == 0 {
		t.Fatalf("expected sanitized DLQ diagnostic entry, err=%v len=%d", err, len(dlqMsgs))
	}
	var matchedDLQ string
	for _, m := range dlqMsgs {
		raw, _ := m.Values["original_payload"].(string)
		if strings.Contains(raw, cID) {
			matchedDLQ = raw
			break
		}
	}
	if matchedDLQ == "" ||
		strings.Contains(matchedDLQ, "SECRET_CONFLICT_CMD") ||
		strings.Contains(matchedDLQ, "192.168.55.120") ||
		strings.Contains(matchedDLQ, "10.88.77.66") {
		t.Fatalf("Valkey DLQ diagnostic entry leaked sensitive fields or missed conflict_id %q: %s", cID, matchedDLQ)
	}
}

func makePELConflictTestEvents(devID, genID string) (*events.CanonicalEvent, *events.CanonicalEvent) {
	ev1 := &events.CanonicalEvent{
		EventID:            uuid.New().String(),
		TenantID:           "tenant-pel",
		SiteID:             "site-pel",
		AssetID:            "plc-pel-01",
		DeviceID:           devID,
		StreamGenerationID: genID,
		OccurredAt:         time.Now().UTC(),
		SeqNo:              1,
		Source:             "process",
		Category:           "process/exec",
		Severity:           "INFO",
		SchemaVersion:      events.CurrentSchemaVersion,
	}
	ev2 := &events.CanonicalEvent{
		EventID:            uuid.New().String(),
		TenantID:           "tenant-pel",
		SiteID:             "site-pel",
		AssetID:            "plc-pel-01",
		DeviceID:           devID,
		StreamGenerationID: genID,
		OccurredAt:         time.Now().UTC(),
		SeqNo:              1,
		Source:             "process",
		Category:           "process/exec",
		Severity:           "CRITICAL",
		Src:                "192.168.100.10",
		Dst:                "10.100.200.5",
		Metadata:           map[string]interface{}{"command_line": "SECRET_PEL_CMD"},
		SchemaVersion:      events.CurrentSchemaVersion,
	}
	return ev1, ev2
}

// Proves that a message left pending after ErrQuarantineFailed is reclaimed and ACKed
// while the SAME worker remains running (background XAUTOCLAIM recovery loop).
func TestConsumer_PELRecovery_SameWorkerWhileRunning(t *testing.T) {
	repo, pool, rdb, streamName, groupName := setupLivePostgresAndValkey(t)
	ctx := context.Background()
	producer := NewProducer(rdb, streamName)

	ev1, ev2 := makePELConflictTestEvents("dev-pel-same", uuid.New().String())
	if _, err := repo.PersistEvent(ctx, ev1); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION fail_quarantine_same_worker() RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'simulated transient quarantine failure';
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER trg_fail_quarantine_same_worker
			BEFORE INSERT ON quarantined_conflict_events
			FOR EACH ROW EXECUTE FUNCTION fail_quarantine_same_worker();
	`); err != nil {
		t.Fatal(err)
	}

	c := NewConsumer(rdb, repo, streamName, groupName, "same-worker")
	c.recoveryInterval = 30 * time.Millisecond
	c.minIdleTime = 20 * time.Millisecond

	cCtx, cCancel := context.WithCancel(ctx)
	cDone := make(chan struct{})
	go func() {
		_ = c.Start(cCtx)
		close(cDone)
	}()

	if err := producer.Publish(ctx, ev2); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "failed conflict enters same-worker PEL", func() bool {
		pend, err := rdb.XPending(ctx, streamName, groupName).Result()
		return err == nil && pend.Count == 1
	})

	// Drop PG failure trigger while keeping the SAME worker running without restarting.
	if _, err := pool.Exec(ctx, `DROP TRIGGER trg_fail_quarantine_same_worker ON quarantined_conflict_events;`); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "same running worker recovers PEL entry via XAUTOCLAIM", func() bool {
		pend, err := rdb.XPending(ctx, streamName, groupName).Result()
		if err != nil || pend.Count != 0 {
			return false
		}
		var qCnt int
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&qCnt)
		return qCnt == 1
	})

	cCancel()
	<-cDone
}

// Proves that a message left pending after an interrupted quarantine transaction on worker-old
// is reclaimed and committed after restart by a DIFFERENT consumer identity (worker-new).
func TestConsumer_PELRecovery_RestartDifferentConsumerAfterQuarantineFailure(t *testing.T) {
	repo, pool, rdb, streamName, groupName := setupLivePostgresAndValkey(t)
	ctx := context.Background()
	producer := NewProducer(rdb, streamName)

	ev1, ev2 := makePELConflictTestEvents("dev-pel-diff", uuid.New().String())
	if _, err := repo.PersistEvent(ctx, ev1); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION fail_quarantine_restart() RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'simulated interrupted quarantine tx';
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER trg_fail_quarantine_restart
			BEFORE INSERT ON quarantined_conflict_events
			FOR EACH ROW EXECUTE FUNCTION fail_quarantine_restart();
	`); err != nil {
		t.Fatal(err)
	}

	oldWorker := NewConsumer(rdb, repo, streamName, groupName, "worker-old-identity")
	oldWorker.minIdleTime = 20 * time.Millisecond
	oldCtx, oldCancel := context.WithCancel(ctx)
	oldDone := make(chan struct{})
	go func() {
		_ = oldWorker.Start(oldCtx)
		close(oldDone)
	}()

	if err := producer.Publish(ctx, ev2); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 5*time.Second, "interrupted conflict pinned to worker-old-identity in PEL", func() bool {
		pend, err := rdb.XPending(ctx, streamName, groupName).Result()
		return err == nil && pend.Count == 1 && pend.Consumers["worker-old-identity"] == 1
	})
	oldCancel()
	<-oldDone

	if _, err := pool.Exec(ctx, `DROP TRIGGER trg_fail_quarantine_restart ON quarantined_conflict_events;`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)

	// Start brand-new worker with a DIFFERENT consumer identity; no new messages published.
	newWorker := NewConsumer(rdb, repo, streamName, groupName, "worker-new-identity")
	newWorker.minIdleTime = 20 * time.Millisecond
	newCtx, newCancel := context.WithCancel(ctx)
	newDone := make(chan struct{})
	go func() {
		_ = newWorker.Start(newCtx)
		close(newDone)
	}()

	waitUntil(t, 5*time.Second, "different consumer reclaims PEL entry on startup via XAUTOCLAIM", func() bool {
		pend, err := rdb.XPending(ctx, streamName, groupName).Result()
		if err != nil || pend.Count != 0 {
			return false
		}
		var qCnt, cCnt int
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&qCnt)
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM stream_generation_conflicts WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&cCnt)
		return qCnt == 1 && cCnt == 1
	})

	newCancel()
	<-newDone
}

// Proves that when quarantine succeeds and worker-crash terminates BEFORE XAck,
// a restarted consumer with a DIFFERENT identity reclaims the exact PEL entry idempotently
// (no duplicate quarantine/conflict rows) and completes XAck cleanly.
func TestConsumer_PELRecovery_CrashAfterQuarantineBeforeXAck_NoDuplicates(t *testing.T) {
	repo, pool, rdb, streamName, groupName := setupLivePostgresAndValkey(t)
	ctx := context.Background()
	producer := NewProducer(rdb, streamName)

	ev1, ev2 := makePELConflictTestEvents("dev-pel-crash", uuid.New().String())
	if _, err := repo.PersistEvent(ctx, ev1); err != nil {
		t.Fatal(err)
	}

	cCrash := NewConsumer(rdb, repo, streamName, groupName, "worker-crash-before-ack")
	cCrash.minIdleTime = 20 * time.Millisecond
	crashCtx, crashCancel := context.WithCancel(ctx)
	cCrash.testBeforeXAck = func(msgID string, hookedEv *events.CanonicalEvent, conflictErr error) {
		// Quarantine is already committed in PG; simulate immediate worker crash before XAck runs.
		crashCancel()
	}
	crashDone := make(chan struct{})
	go func() {
		_ = cCrash.Start(crashCtx)
		close(crashDone)
	}()

	if err := producer.Publish(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	<-crashDone

	pendCrash, err := rdb.XPending(ctx, streamName, groupName).Result()
	if err != nil || pendCrash.Count != 1 || pendCrash.Consumers["worker-crash-before-ack"] != 1 {
		t.Fatalf("expected un-ACKed PEL entry pinned to crashed worker, got err=%v pend=%+v", err, pendCrash)
	}
	var cPre, qPre int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM stream_generation_conflicts WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&cPre)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&qPre)
	if cPre != 1 || qPre != 1 {
		t.Fatalf("expected 1 committed conflict and 1 quarantine row before crash, got c=%d q=%d", cPre, qPre)
	}

	time.Sleep(40 * time.Millisecond)

	var conflictID string
	cRecovered := NewConsumer(rdb, repo, streamName, groupName, "worker-post-crash-peer")
	cRecovered.minIdleTime = 20 * time.Millisecond
	recCtx, recCancel := context.WithCancel(ctx)
	recDone := make(chan struct{})
	go func() {
		_ = cRecovered.Start(recCtx)
		close(recDone)
	}()

	waitUntil(t, 5*time.Second, "post-crash peer consumer reclaims PEL entry idempotently and XACKs", func() bool {
		pend, pErr := rdb.XPending(ctx, streamName, groupName).Result()
		return pErr == nil && pend.Count == 0
	})
	recCancel()
	<-recDone

	var cPost, qPost int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(MAX(conflict_id::text), '')
		FROM stream_generation_conflicts WHERE incoming_event_id = $1::uuid
	`, ev2.EventID).Scan(&cPost, &conflictID); err != nil {
		t.Fatal(err)
	}
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM quarantined_conflict_events WHERE incoming_event_id = $1::uuid`, ev2.EventID).Scan(&qPost)
	if cPost != 1 || qPost != 1 {
		t.Fatalf("expected ZERO duplicate conflict/quarantine records after PEL recovery, got c=%d q=%d", cPost, qPost)
	}

	recEv, err := repo.GetQuarantinedConflictEvent(ctx, "tenant-pel", conflictID)
	if err != nil || recEv.Event.EventID != ev2.EventID || recEv.Event.Metadata["command_line"] != "SECRET_PEL_CMD" {
		t.Fatalf("recovered event corrupted or missing: err=%v recEv=%+v", err, recEv)
	}
}
