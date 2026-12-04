package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"redcyberfox/pkg/events"
)

func TestExtractStreamIdentity_ValidationAndLegacyHandling(t *testing.T) {
	validGen := uuid.New().String()

	dev, gen, status, err := extractStreamIdentity(&events.CanonicalEvent{
		EventID: uuid.New().String(),
		SeqNo:   0,
	})
	if err != nil || dev != nil || gen != nil || status != IdentityStatusLegacyUnattributed {
		t.Fatalf("expected LEGACY_UNATTRIBUTED with nil dev/gen, got dev=%v gen=%v status=%q err=%v", dev, gen, status, err)
	}

	dev, gen, status, err = extractStreamIdentity(&events.CanonicalEvent{
		EventID:            uuid.New().String(),
		DeviceID:           "edge-dev-01",
		StreamGenerationID: strings.ToUpper(validGen),
		SeqNo:              5,
	})
	if err != nil || dev == nil || *dev != "edge-dev-01" || gen == nil || *gen != strings.ToLower(validGen) || status != IdentityStatusAttestedStream {
		t.Fatalf("expected normalized ATTESTED_STREAM, got dev=%v gen=%v status=%q err=%v", dev, gen, status, err)
	}

	invalidCases := []struct {
		name string
		ev   *events.CanonicalEvent
	}{
		{"nil_event", nil},
		{"device_without_generation", &events.CanonicalEvent{EventID: uuid.New().String(), DeviceID: "edge-1", SeqNo: 1}},
		{"generation_without_device", &events.CanonicalEvent{EventID: uuid.New().String(), StreamGenerationID: validGen, SeqNo: 1}},
		{"nil_uuid_generation", &events.CanonicalEvent{EventID: uuid.New().String(), DeviceID: "edge-1", StreamGenerationID: uuid.Nil.String(), SeqNo: 1}},
		{"invalid_uuid_generation", &events.CanonicalEvent{EventID: uuid.New().String(), DeviceID: "edge-1", StreamGenerationID: "not-uuid", SeqNo: 1}},
		{"zero_seq_with_generation", &events.CanonicalEvent{EventID: uuid.New().String(), DeviceID: "edge-1", StreamGenerationID: validGen, SeqNo: 0}},
		{"blank_device", &events.CanonicalEvent{EventID: uuid.New().String(), DeviceID: "   ", StreamGenerationID: validGen, SeqNo: 1}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, err := extractStreamIdentity(tc.ev); !errors.Is(err, ErrInvalidStreamIdentity) {
				t.Fatalf("expected ErrInvalidStreamIdentity, got %v", err)
			}
		})
	}
}

func TestStreamGenerationConflictError_DoesNotLeakSensitiveContent(t *testing.T) {
	err := &StreamGenerationConflictError{
		ConflictID:         "11111111-1111-4111-8111-111111111111",
		DeviceID:           "dev-01",
		StreamGenerationID: uuid.New().String(),
		SeqNo:              42,
		IncomingEventID:    uuid.New().String(),
		Reason:             "STREAM_GENERATION_CONFLICT",
	}
	if !errors.Is(err, ErrStreamGenerationConflict) {
		t.Fatalf("expected errors.Is(ErrStreamGenerationConflict)")
	}
	msg := err.Error()
	if !strings.Contains(msg, "STREAM_GENERATION_CONFLICT") || !strings.Contains(msg, "dev-01") || !strings.Contains(msg, "seq_no=42") {
		t.Fatalf("unexpected conflict error formatting: %s", msg)
	}
}

func TestQuarantineConfig_AndSealUnseal_AES256GCM(t *testing.T) {
	if _, err := NewRepositoryWithQuarantineConfig(nil, []byte("too-short"), false); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected short key error, got %v", err)
	}
	if _, err := NewRepositoryWithQuarantineConfig(nil, nil, true); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected requireEncryption without key error, got %v", err)
	}

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	repo, err := NewRepositoryWithQuarantineConfig(nil, key, true)
	if err != nil {
		t.Fatal(err)
	}

	ev := makePostgresTestEvent("tenant-a", "site-a", "edge-1", uuid.New().String(), 7, "CRITICAL", map[string]interface{}{
		"command_line": "powershell -enc TOP_SECRET_CMD",
		"file_path":    `C:\ot\plc\secret_recipe.acd`,
	})
	ev.Src = "192.168.40.15"
	ev.Dst = "10.200.5.9"

	shaHex, mode, nonce, sealed, err := repo.sealQuarantinedEvent(ev, ev.DeviceID, ev.StreamGenerationID, "STREAM_GENERATION_CONFLICT")
	if err != nil {
		t.Fatalf("sealQuarantinedEvent failed: %v", err)
	}
	if mode != QuarantineProtectionAES256GCM || len(nonce) != 12 {
		t.Fatalf("unexpected mode=%q nonceLen=%d", mode, len(nonce))
	}
	if bytes.Contains(sealed, []byte("TOP_SECRET_CMD")) ||
		bytes.Contains(sealed, []byte("192.168.40.15")) ||
		bytes.Contains(sealed, []byte("10.200.5.9")) ||
		bytes.Contains(sealed, []byte("secret_recipe.acd")) {
		t.Fatalf("ciphertext exposed plaintext sensitive fields")
	}

	// Authorized decryption preserves exact event fields cleanly.
	recovered, err := repo.unsealQuarantinedEvent(
		ev.TenantID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, ev.EventID,
		"STREAM_GENERATION_CONFLICT", shaHex, mode, nonce, sealed,
	)
	if err != nil {
		t.Fatalf("unsealQuarantinedEvent failed: %v", err)
	}
	if recovered.EventID != ev.EventID || recovered.Src != ev.Src || recovered.Dst != ev.Dst ||
		recovered.Metadata["command_line"] != "powershell -enc TOP_SECRET_CMD" {
		t.Fatalf("recovered event altered: %+v", recovered)
	}

	// Cross-tenant / AAD mismatch fails closed.
	if _, err := repo.unsealQuarantinedEvent(
		"tenant-wrong", ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, ev.EventID,
		"STREAM_GENERATION_CONFLICT", shaHex, mode, nonce, sealed,
	); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected AAD mismatch failure on wrong tenant, got %v", err)
	}

	// Tampered ciphertext fails authenticated decryption without leaking plaintext.
	tampered := append([]byte(nil), sealed...)
	tampered[0] ^= 0xff
	if _, err := repo.unsealQuarantinedEvent(
		ev.TenantID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, ev.EventID,
		"STREAM_GENERATION_CONFLICT", shaHex, mode, nonce, tampered,
	); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected GCM auth failure on tampered ciphertext, got %v", err)
	}

	// Wrong decryption key fails closed.
	wrongKey := make([]byte, 32)
	wrongKey[0] = 0x42
	wrongRepo, err := NewRepositoryWithQuarantineConfig(nil, wrongKey, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrongRepo.unsealQuarantinedEvent(
		ev.TenantID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, ev.EventID,
		"STREAM_GENERATION_CONFLICT", shaHex, mode, nonce, sealed,
	); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected failure with wrong decryption key, got %v", err)
	}

	// Tampered SHA-256 hash fails integrity check even when ciphertext is valid.
	if _, err := repo.unsealQuarantinedEvent(
		ev.TenantID, ev.DeviceID, ev.StreamGenerationID, ev.SeqNo, ev.EventID,
		"STREAM_GENERATION_CONFLICT", strings.Repeat("0", 64), mode, nonce, sealed,
	); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected SHA-256 integrity failure, got %v", err)
	}

	// Missing encryption key with requireEncryption=true fails closed even at seal time.
	strictNoKey := &Repository{requireEncryption: true}
	if _, _, _, _, err := strictNoKey.sealQuarantinedEvent(ev, ev.DeviceID, ev.StreamGenerationID, "STREAM_GENERATION_CONFLICT"); !errors.Is(err, ErrQuarantineFailed) {
		t.Fatalf("expected sealQuarantinedEvent to fail closed when strict encryption enabled without key, got %v", err)
	}
}

func setupIsolatedPostgresRepo(t *testing.T) (*Repository, *pgxpool.Pool) {
	t.Helper()
	pgURL := os.Getenv("DATABASE_URL")
	if pgURL == "" {
		t.Skipf("DATABASE_URL not set, live PostgreSQL repository tests require a real PostgreSQL instance")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	adminPool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatalf("connect admin postgres pool: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Fatalf("ping postgres: %v", err)
	}

	schema := fmt.Sprintf("test_repo_sg_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %q", schema)); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated test schema %s: %v", schema, err)
	}

	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %q CASCADE", schema))
		adminPool.Close()
	})

	migDir := filepath.Join("..", "..", "migrations")
	files, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read migrations dir %s: %v", migDir, err)
	}

	conn, err := adminPool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire setup conn: %v", err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET search_path TO %q", schema)); err != nil {
		conn.Release()
		t.Fatalf("set setup search_path: %v", err)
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
		t.Fatalf("parse pg config: %v", err)
	}
	cfg.MaxConns = 16
	cfg.AfterConnect = func(cctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(cctx, fmt.Sprintf("SET search_path TO %q", schema))
		return err
	}

	testPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create isolated test pool: %v", err)
	}
	t.Cleanup(testPool.Close)

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	repo, err := NewRepositoryWithQuarantineConfig(testPool, key, true)
	if err != nil {
		t.Fatal(err)
	}
	return repo, testPool
}

func makePostgresTestEvent(tenantID, siteID, devID, genID string, seqNo int64, sev string, meta map[string]interface{}) *events.CanonicalEvent {
	return &events.CanonicalEvent{
		EventID:            uuid.New().String(),
		TenantID:           tenantID,
		SiteID:             siteID,
		AssetID:            "unrelated-ot-asset-99",
		DeviceID:           devID,
		StreamGenerationID: genID,
		OccurredAt:         time.Now().UTC(),
		ReceivedAt:         time.Now().UTC(),
		SeqNo:              seqNo,
		Source:             "process",
		Category:           "process/exec",
		Severity:           sev,
		Src:                "10.10.10.25",
		Dst:                "10.10.20.50",
		Metadata:           meta,
		SchemaVersion:      events.CurrentSchemaVersion,
	}
}

// Tests 1, 2, 3, 7, 8 against real PostgreSQL transactions, constraints, encrypted quarantine, and concurrency.
func TestRepository_StreamGeneration_IdempotencyConflictConcurrencyAndTenantIsolation(t *testing.T) {
	repo, pool := setupIsolatedPostgresRepo(t)
	ctx := context.Background()

	devA := "edge-host-alpha"
	genA1 := uuid.New().String()
	genA2 := uuid.New().String()

	// Test 1: Same event replay is idempotent centrally (including retry after HTTP 202).
	ev1 := makePostgresTestEvent("tenant-alpha", "site-1", devA, genA1, 1, "CRITICAL", map[string]interface{}{
		"secret": "sensitive-command-secret",
	})
	alert1, err := repo.PersistEvent(ctx, ev1)
	if err != nil || !alert1 {
		t.Fatalf("expected first persist success with alert=true, got alert=%v err=%v", alert1, err)
	}
	alertReplay, err := repo.PersistEvent(ctx, ev1)
	if err != nil || alertReplay {
		t.Fatalf("expected idempotent replay alert=false err=nil, got alert=%v err=%v", alertReplay, err)
	}

	// Test 2 & 8: Different event IDs with same device/generation/sequence -> ErrStreamGenerationConflict,
	// original untouched, diagnostic metadata safe, full payload durably quarantined under AES-256-GCM.
	conflicting := makePostgresTestEvent("tenant-alpha", "site-1", devA, genA1, 1, "INFO", map[string]interface{}{
		"command_line": "SECRET_TOKEN_XYZ_DO_NOT_LEAK",
	})
	conflicting.Src = "192.168.99.11"
	conflicting.Dst = "172.16.88.22"
	alertConflict, err := repo.PersistEvent(ctx, conflicting)
	if !errors.Is(err, ErrStreamGenerationConflict) || alertConflict {
		t.Fatalf("expected ErrStreamGenerationConflict with alert=false, got alert=%v err=%v", alertConflict, err)
	}
	var conflictErr *StreamGenerationConflictError
	if !errors.As(err, &conflictErr) || conflictErr.ConflictID == "" {
		t.Fatalf("expected populated ConflictID in StreamGenerationConflictError, got %v", err)
	}
	if strings.Contains(err.Error(), "SECRET_TOKEN_XYZ_DO_NOT_LEAK") ||
		strings.Contains(err.Error(), "192.168.99.11") ||
		strings.Contains(err.Error(), "172.16.88.22") {
		t.Fatalf("conflict error leaked sensitive metadata or IPs: %s", err.Error())
	}

	// Replay same conflicting event -> idempotent quarantine (count remains 1 in both tables).
	if _, repErr := repo.PersistEvent(ctx, conflicting); !errors.Is(repErr, ErrStreamGenerationConflict) {
		t.Fatalf("expected idempotent ErrStreamGenerationConflict on conflict replay, got %v", repErr)
	}

	var storedID, storedMeta string
	if err := pool.QueryRow(ctx, `
		SELECT event_id::text, metadata::text FROM events WHERE tenant_id = 'tenant-alpha' AND device_id = $1 AND stream_generation_id = $2::uuid AND seq_no = 1
	`, devA, genA1).Scan(&storedID, &storedMeta); err != nil {
		t.Fatal(err)
	}
	if storedID != ev1.EventID || !strings.Contains(storedMeta, "sensitive-command-secret") {
		t.Fatalf("original committed event was altered or overwritten: id=%q meta=%q", storedID, storedMeta)
	}

	var quarantineMetaCount, quarantinePayloadCount int
	var rawCiphertext []byte
	var protMode string
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM stream_generation_conflicts
		WHERE device_id = $1 AND stream_generation_id = $2::uuid AND seq_no = 1 AND incoming_event_id = $3::uuid
	`, devA, genA1, conflicting.EventID).Scan(&quarantineMetaCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(MIN(protection_mode), '')
		FROM quarantined_conflict_events
		WHERE conflict_id = $1::uuid
	`, conflictErr.ConflictID).Scan(&quarantinePayloadCount, &protMode); err != nil {
		t.Fatal(err)
	}
	if quarantineMetaCount != 1 || quarantinePayloadCount != 1 || protMode != QuarantineProtectionAES256GCM {
		t.Fatalf("unexpected quarantine counts/mode: meta=%d payload=%d mode=%q", quarantineMetaCount, quarantinePayloadCount, protMode)
	}
	if err := pool.QueryRow(ctx, `
		SELECT protected_payload
		FROM quarantined_conflict_events
		WHERE conflict_id = $1::uuid
	`, conflictErr.ConflictID).Scan(&rawCiphertext); err != nil {
		t.Fatal(err)
	}
	if len(rawCiphertext) == 0 {
		t.Fatalf("expected non-empty quarantined_conflict_events ciphertext")
	}
	if bytes.Contains(rawCiphertext, []byte("SECRET_TOKEN_XYZ_DO_NOT_LEAK")) ||
		bytes.Contains(rawCiphertext, []byte("192.168.99.11")) ||
		bytes.Contains(rawCiphertext, []byte("172.16.88.22")) {
		t.Fatalf("quarantined_conflict_events ciphertext leaked sensitive plaintext bytes")
	}

	// Authorized recovery recovers the complete conflicting event and metadata.
	recovered, err := repo.GetQuarantinedConflictEvent(ctx, "tenant-alpha", conflictErr.ConflictID)
	if err != nil {
		t.Fatalf("GetQuarantinedConflictEvent failed: %v", err)
	}
	if recovered.Event.EventID != conflicting.EventID ||
		recovered.Event.Src != "192.168.99.11" ||
		recovered.Event.Metadata["command_line"] != "SECRET_TOKEN_XYZ_DO_NOT_LEAK" {
		t.Fatalf("recovered event incomplete: %+v", recovered.Event)
	}

	// Different generation with identical device and seq_no=1 accepted cleanly as distinct stream.
	evGen2 := makePostgresTestEvent("tenant-alpha", "site-1", devA, genA2, 1, "INFO", nil)
	if _, err := repo.PersistEvent(ctx, evGen2); err != nil {
		t.Fatalf("expected distinct stream_generation_id with same device+seq to be accepted: %v", err)
	}

	// Same event_id replayed with tampered seq_no -> quarantined and rejected, never overwriting.
	tamperedReplay := *ev1
	tamperedReplay.SeqNo = 99
	if _, err := repo.PersistEvent(ctx, &tamperedReplay); !errors.Is(err, ErrStreamGenerationConflict) {
		t.Fatalf("expected ErrStreamGenerationConflict on same event_id with altered seq_no, got %v", err)
	}

	// Test 3: Concurrent conflicting submissions cannot both be accepted.
	const workers = 12
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	outcomes := make([]error, workers)
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			ev := makePostgresTestEvent("tenant-alpha", "site-1", devA, genA1, 50, "CRITICAL", map[string]interface{}{
				"secret_payload": fmt.Sprintf("SENSITIVE_WORKER_%d", i),
			})
			<-startCh
			_, outcomes[i] = repo.PersistEvent(ctx, ev)
		}()
	}
	close(startCh)
	wg.Wait()

	acceptedCount := 0
	conflictCount := 0
	for _, o := range outcomes {
		if o == nil {
			acceptedCount++
		} else if errors.Is(o, ErrStreamGenerationConflict) {
			if strings.Contains(o.Error(), "SENSITIVE_WORKER_") {
				t.Fatalf("concurrent conflict error leaked sensitive metadata: %s", o.Error())
			}
			conflictCount++
		} else {
			t.Fatalf("unexpected concurrent error: %v", o)
		}
	}
	if acceptedCount != 1 || conflictCount != workers-1 {
		t.Fatalf("expected exactly 1 accepted and %d conflicts, got accepted=%d conflict=%d", workers-1, acceptedCount, conflictCount)
	}

	// Test 7: Tenant isolation on conflict error, diagnostic query, and quarantine recovery.
	crossTenantConflict := makePostgresTestEvent("tenant-beta", "site-9", devA, genA1, 1, "INFO", map[string]interface{}{
		"command_line": "BETA_SECRET_CMD",
	})
	_, err = repo.PersistEvent(ctx, crossTenantConflict)
	if !errors.Is(err, ErrStreamGenerationConflict) {
		t.Fatalf("expected cross-tenant claim on active (device, generation, seq) to conflict, got %v", err)
	}
	if strings.Contains(err.Error(), ev1.EventID) || strings.Contains(err.Error(), "tenant-alpha") || strings.Contains(err.Error(), "BETA_SECRET_CMD") {
		t.Fatalf("cross-tenant conflict error leaked owning tenant or payload details: %s", err.Error())
	}
	var betaConflictErr *StreamGenerationConflictError
	_ = errors.As(err, &betaConflictErr)

	// tenant-beta diagnostics must NOT reveal tenant-alpha's owning existing_event_id or existing_tenant_id.
	betaDiags, err := repo.ListStreamGenerationConflicts(ctx, "tenant-beta", 10)
	if err != nil || len(betaDiags) != 1 {
		t.Fatalf("expected 1 tenant-beta conflict diagnostic, got len=%d err=%v", len(betaDiags), err)
	}
	if betaDiags[0].ExistingEventID != "" || betaDiags[0].ExistingTenantID != "" {
		t.Fatalf("cross-tenant diagnostic leaked tenant-alpha identity: %+v", betaDiags[0])
	}

	// Cross-tenant recovery attempt by tenant-alpha on tenant-beta's conflict must return not found.
	if _, err := repo.GetQuarantinedConflictEvent(ctx, "tenant-alpha", betaConflictErr.ConflictID); !errors.Is(err, ErrQuarantinedEventNotFound) {
		t.Fatalf("expected ErrQuarantinedEventNotFound on cross-tenant quarantine lookup, got %v", err)
	}

	// Distinct tenants with their own devices and generations coexist cleanly.
	evBeta := makePostgresTestEvent("tenant-beta", "site-9", "edge-host-beta", uuid.New().String(), 1, "INFO", nil)
	if _, err := repo.PersistEvent(ctx, evBeta); err != nil {
		t.Fatalf("distinct tenant+device insert failed: %v", err)
	}

	// Legacy unattributed events remain backward-compatible without sharing one fake generation.
	leg1 := makePostgresTestEvent("tenant-legacy", "site-0", "", "", 1, "INFO", nil)
	leg2 := makePostgresTestEvent("tenant-legacy", "site-0", "", "", 1, "INFO", nil)
	if _, err := repo.PersistEvent(ctx, leg1); err != nil {
		t.Fatalf("legacy payload 1 failed: %v", err)
	}
	if _, err := repo.PersistEvent(ctx, leg2); err != nil {
		t.Fatalf("legacy payload 2 with same seq_no=1 must remain compatible without false collision: %v", err)
	}
	if _, err := repo.PersistEvent(ctx, leg1); err != nil {
		t.Fatalf("legacy idempotent replay failed: %v", err)
	}
}
