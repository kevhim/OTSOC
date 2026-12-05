package db

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"redcyberfox/pkg/events"
)

const (
	IdentityStatusLegacyUnattributed = "LEGACY_UNATTRIBUTED"
	IdentityStatusAttestedStream     = "ATTESTED_STREAM"

	QuarantineProtectionAES256GCM      = "AES_256_GCM"
	QuarantineProtectionRestrictedGzip = "RESTRICTED_GZIP"
)

var (
	ErrStreamGenerationConflict = errors.New("STREAM_GENERATION_CONFLICT")
	ErrInvalidStreamIdentity    = errors.New("INVALID_STREAM_IDENTITY")
	ErrQuarantineFailed         = errors.New("QUARANTINE_PERSISTENCE_FAILED")
	ErrQuarantinedEventNotFound = errors.New("quarantined conflict event not found")
)

// StreamGenerationConflictError describes a concurrency-safe database conflict
// on (device_id, stream_generation_id, seq_no) after durable quarantine succeeded,
// without exposing sensitive payloads or cross-tenant details.
type StreamGenerationConflictError struct {
	ConflictID         string
	DeviceID           string
	StreamGenerationID string
	SeqNo              int64
	IncomingEventID    string
	Reason             string
}

func (e *StreamGenerationConflictError) Error() string {
	return fmt.Sprintf("%s: conflict_id=%s device_id=%s stream_generation_id=%s seq_no=%d incoming_event_id=%s reason=%s",
		ErrStreamGenerationConflict, e.ConflictID, e.DeviceID, e.StreamGenerationID, e.SeqNo, e.IncomingEventID, e.Reason)
}

func (e *StreamGenerationConflictError) Unwrap() error {
	return ErrStreamGenerationConflict
}

// StreamGenerationConflictDiagnostic exposes non-sensitive conflict diagnostic metadata
// for operator investigation without revealing command lines, IP addresses, metadata, or cross-tenant IDs.
type StreamGenerationConflictDiagnostic struct {
	ConflictID         string    `json:"conflict_id"`
	TenantID           string    `json:"tenant_id"`
	DeviceID           string    `json:"device_id"`
	StreamGenerationID string    `json:"stream_generation_id"`
	SeqNo              int64     `json:"seq_no"`
	ExistingEventID    string    `json:"existing_event_id,omitempty"`
	ExistingTenantID   string    `json:"existing_tenant_id,omitempty"`
	IncomingEventID    string    `json:"incoming_event_id"`
	ConflictReason     string    `json:"conflict_reason"`
	IncomingSource     string    `json:"incoming_source"`
	IncomingCategory   string    `json:"incoming_category"`
	IncomingSeverity   string    `json:"incoming_severity"`
	IncomingOccurredAt time.Time `json:"incoming_occurred_at"`
	QuarantineID       string    `json:"quarantine_id,omitempty"`
	PayloadSHA256      string    `json:"payload_sha256,omitempty"`
	ProtectionMode     string    `json:"protection_mode,omitempty"`
	QuarantineState    string    `json:"quarantine_state,omitempty"`
	DetectedAt         time.Time `json:"detected_at"`
}

// QuarantinedConflictEvent holds a recovered conflicting event for authorized investigation/recovery.
type QuarantinedConflictEvent struct {
	QuarantineID   string                 `json:"quarantine_id"`
	ConflictID     string                 `json:"conflict_id"`
	ConflictReason string                 `json:"conflict_reason"`
	PayloadSHA256  string                 `json:"payload_sha256"`
	ProtectionMode string                 `json:"protection_mode"`
	QuarantinedAt  time.Time              `json:"quarantined_at"`
	Event          *events.CanonicalEvent `json:"event"`
}

type Repository struct {
	pool                       *pgxpool.Pool
	quarantineKey              []byte
	requireEncryption          bool
	testBeforeScanStatusCommit func() error
}

func (r *Repository) invokeScanStatusBeforeCommitHook() error {
	if r != nil && r.testBeforeScanStatusCommit != nil {
		return r.testBeforeScanStatusCommit()
	}
	return nil
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{
		pool: pool,
	}
}

// NewRepositoryWithQuarantineConfig constructs a Repository with optional AES-256-GCM
// conflict-quarantine encryption (32-byte key) and strict encryption enforcement.
func NewRepositoryWithQuarantineConfig(pool *pgxpool.Pool, key []byte, requireEncryption bool) (*Repository, error) {
	if len(key) != 0 && len(key) != 32 {
		return nil, fmt.Errorf("%w: quarantine encryption key must be 32 bytes (AES-256), got %d", ErrQuarantineFailed, len(key))
	}
	if requireEncryption && len(key) != 32 {
		return nil, fmt.Errorf("%w: quarantine encryption is required but no valid 32-byte key was configured", ErrQuarantineFailed)
	}
	var keyCopy []byte
	if len(key) == 32 {
		keyCopy = make([]byte, 32)
		copy(keyCopy, key)
	}
	return &Repository{
		pool:              pool,
		quarantineKey:     keyCopy,
		requireEncryption: requireEncryption,
	}, nil
}

func extractStreamIdentity(ev *events.CanonicalEvent) (deviceID *string, streamGenID *string, identityStatus string, err error) {
	if ev == nil {
		return nil, nil, "", fmt.Errorf("%w: nil event", ErrInvalidStreamIdentity)
	}
	if (ev.DeviceID == "") != (ev.StreamGenerationID == "") {
		return nil, nil, "", fmt.Errorf("%w: device_id and stream_generation_id must both be provided or both omitted", ErrInvalidStreamIdentity)
	}
	if ev.DeviceID == "" {
		return nil, nil, IdentityStatusLegacyUnattributed, nil
	}
	if strings.TrimSpace(ev.DeviceID) == "" {
		return nil, nil, "", fmt.Errorf("%w: device_id must not be blank", ErrInvalidStreamIdentity)
	}
	parsedGen, parseErr := uuid.Parse(ev.StreamGenerationID)
	if parseErr != nil {
		return nil, nil, "", fmt.Errorf("%w: invalid stream_generation_id: %v", ErrInvalidStreamIdentity, parseErr)
	}
	if parsedGen == uuid.Nil {
		return nil, nil, "", fmt.Errorf("%w: nil stream_generation_id is not permitted", ErrInvalidStreamIdentity)
	}
	if ev.SeqNo < 1 {
		return nil, nil, "", fmt.Errorf("%w: seq_no must be >= 1 for attested stream events", ErrInvalidStreamIdentity)
	}

	devCopy := ev.DeviceID
	genCanonical := strings.ToLower(parsedGen.String())
	return &devCopy, &genCanonical, IdentityStatusAttestedStream, nil
}

func conflictAAD(tenantID, deviceID, streamGenID string, seqNo int64, incomingEventID, reason string) []byte {
	return []byte(fmt.Sprintf("%s|%s|%s|%d|%s|%s",
		tenantID, deviceID, strings.ToLower(streamGenID), seqNo, strings.ToLower(incomingEventID), reason))
}

func (r *Repository) sealQuarantinedEvent(ev *events.CanonicalEvent, conflictDev, conflictGen, reason string) (shaHex, mode string, nonce, sealed []byte, err error) {
	raw, err := ev.Serialize()
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: serialize conflicting event: %v", ErrQuarantineFailed, err)
	}
	sum := sha256.Sum256(raw)
	shaHex = hex.EncodeToString(sum[:])

	if len(r.quarantineKey) == 32 {
		block, cErr := aes.NewCipher(r.quarantineKey)
		if cErr != nil {
			return "", "", nil, nil, fmt.Errorf("%w: create AES cipher: %v", ErrQuarantineFailed, cErr)
		}
		gcm, gErr := cipher.NewGCM(block)
		if gErr != nil {
			return "", "", nil, nil, fmt.Errorf("%w: create GCM: %v", ErrQuarantineFailed, gErr)
		}
		nonce = make([]byte, gcm.NonceSize())
		if _, rErr := io.ReadFull(rand.Reader, nonce); rErr != nil {
			return "", "", nil, nil, fmt.Errorf("%w: generate nonce: %v", ErrQuarantineFailed, rErr)
		}
		aad := conflictAAD(ev.TenantID, conflictDev, conflictGen, ev.SeqNo, ev.EventID, reason)
		sealed = gcm.Seal(nil, nonce, raw, aad)
		return shaHex, QuarantineProtectionAES256GCM, nonce, sealed, nil
	}

	if r.requireEncryption {
		return "", "", nil, nil, fmt.Errorf("%w: quarantine encryption required but key unavailable", ErrQuarantineFailed)
	}

	// Development fallback ONLY: RESTRICTED_GZIP is gzip compression plus DB table ACL isolation
	// (REVOKE ALL FROM PUBLIC) — IT IS NOT ENCRYPTION. Production deployments MUST set
	// QUARANTINE_ENCRYPTION_KEY (32 bytes) and QUARANTINE_REQUIRE_ENCRYPTION=true to enforce AES_256_GCM.
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, wErr := gw.Write(raw); wErr != nil {
		_ = gw.Close()
		return "", "", nil, nil, fmt.Errorf("%w: gzip seal payload: %v", ErrQuarantineFailed, wErr)
	}
	if cErr := gw.Close(); cErr != nil {
		return "", "", nil, nil, fmt.Errorf("%w: finalize gzip payload: %v", ErrQuarantineFailed, cErr)
	}
	return shaHex, QuarantineProtectionRestrictedGzip, nil, buf.Bytes(), nil
}

func (r *Repository) unsealQuarantinedEvent(
	tenantID, deviceID, streamGenID string,
	seqNo int64,
	incomingEventID, reason, expectedSHA, mode string,
	nonce, sealed []byte,
) (*events.CanonicalEvent, error) {
	var raw []byte
	switch mode {
	case QuarantineProtectionAES256GCM:
		if len(r.quarantineKey) != 32 {
			return nil, fmt.Errorf("%w: 32-byte quarantine decryption key required", ErrQuarantineFailed)
		}
		block, err := aes.NewCipher(r.quarantineKey)
		if err != nil {
			return nil, fmt.Errorf("%w: create AES cipher: %v", ErrQuarantineFailed, err)
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("%w: create GCM: %v", ErrQuarantineFailed, err)
		}
		if len(nonce) != gcm.NonceSize() {
			return nil, fmt.Errorf("%w: invalid nonce size %d", ErrQuarantineFailed, len(nonce))
		}
		aad := conflictAAD(tenantID, deviceID, streamGenID, seqNo, incomingEventID, reason)
		plain, err := gcm.Open(nil, nonce, sealed, aad)
		if err != nil {
			return nil, fmt.Errorf("%w: decrypt quarantined payload: %v", ErrQuarantineFailed, err)
		}
		raw = plain
	case QuarantineProtectionRestrictedGzip:
		gr, err := gzip.NewReader(bytes.NewReader(sealed))
		if err != nil {
			return nil, fmt.Errorf("%w: open gzip quarantined payload: %v", ErrQuarantineFailed, err)
		}
		defer gr.Close()
		plain, err := io.ReadAll(io.LimitReader(gr, 4<<20))
		if err != nil {
			return nil, fmt.Errorf("%w: read gzip quarantined payload: %v", ErrQuarantineFailed, err)
		}
		raw = plain
	default:
		return nil, fmt.Errorf("%w: unsupported protection mode %q", ErrQuarantineFailed, mode)
	}

	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != expectedSHA {
		return nil, fmt.Errorf("%w: quarantined payload SHA-256 verification failed", ErrQuarantineFailed)
	}
	ev, err := events.Deserialize(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: deserialize quarantined event: %v", ErrQuarantineFailed, err)
	}
	return ev, nil
}

func (r *Repository) recordStreamConflictAndQuarantineTx(
	ctx context.Context,
	tx pgx.Tx,
	ev *events.CanonicalEvent,
	conflictDev, conflictGen, existingEventID, existingTenantID, reason string,
) (string, error) {
	payloadSHA, mode, nonce, sealed, err := r.sealQuarantinedEvent(ev, conflictDev, conflictGen, reason)
	if err != nil {
		return "", err
	}

	candidateConflictID := uuid.New().String()
	var conflictID string
	err = tx.QueryRow(ctx, `
		WITH inserted AS (
			INSERT INTO stream_generation_conflicts (
				conflict_id, tenant_id, device_id, stream_generation_id, seq_no,
				existing_event_id, existing_tenant_id, incoming_event_id, conflict_reason,
				incoming_source, incoming_category, incoming_severity, incoming_occurred_at
			) VALUES (
				$1::uuid, $2, $3, $4::uuid, $5,
				$6::uuid, $7, $8::uuid, $9,
				$10, $11, $12, $13
			)
			ON CONFLICT ON CONSTRAINT uq_stream_gen_conflicts_tuple DO NOTHING
			RETURNING conflict_id::text
		)
		SELECT conflict_id FROM inserted
		UNION ALL
		SELECT conflict_id::text
		FROM stream_generation_conflicts
		WHERE tenant_id = $2
		  AND device_id = $3
		  AND stream_generation_id = $4::uuid
		  AND seq_no = $5
		  AND incoming_event_id = $8::uuid
		  AND conflict_reason = $9
		LIMIT 1
	`,
		candidateConflictID,
		ev.TenantID,
		conflictDev,
		conflictGen,
		ev.SeqNo,
		existingEventID,
		existingTenantID,
		ev.EventID,
		reason,
		ev.Source,
		ev.Category,
		ev.Severity,
		ev.OccurredAt,
	).Scan(&conflictID)
	if err != nil {
		return "", fmt.Errorf("%w: record diagnostic conflict metadata: %v", ErrQuarantineFailed, err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO quarantined_conflict_events (
			quarantine_id, conflict_id, tenant_id, device_id, stream_generation_id, seq_no,
			incoming_event_id, conflict_reason, payload_sha256, protection_mode, payload_nonce, protected_payload
		) VALUES (
			$1::uuid, $2::uuid, $3, $4, $5::uuid, $6,
			$7::uuid, $8, $9, $10, $11, $12
		)
		ON CONFLICT (conflict_id) DO NOTHING
	`,
		uuid.New().String(),
		conflictID,
		ev.TenantID,
		conflictDev,
		conflictGen,
		ev.SeqNo,
		ev.EventID,
		reason,
		payloadSHA,
		mode,
		nonce,
		sealed,
	)
	if err != nil {
		return "", fmt.Errorf("%w: persist protected quarantine payload: %v", ErrQuarantineFailed, err)
	}

	return conflictID, nil
}

// PersistEvent persists the CanonicalEvent idempotently and enforces transactional
// stream generation uniqueness via uq_events_device_generation_seq.
// When a conflict occurs, BOTH sanitized conflict diagnostics and the protected recoverable event
// are durably committed before returning ErrStreamGenerationConflict.
// If quarantine persistence fails, the transaction rolls back and ErrQuarantineFailed is returned
// (never ErrStreamGenerationConflict) so callers do not acknowledge/discard the upstream queue message.
func (r *Repository) PersistEvent(ctx context.Context, ev *events.CanonicalEvent) (bool, error) {
	devArg, genArg, identityStatus, idErr := extractStreamIdentity(ev)
	if idErr != nil {
		return false, idErr
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, "SAVEPOINT sp_event_insert"); err != nil {
		return false, fmt.Errorf("failed to create savepoint: %w", err)
	}

	// Idempotent insert on (tenant_id, event_id); distinct conflicts on (device_id, stream_generation_id, seq_no)
	// raise uq_events_device_generation_seq (SQLSTATE 23505) so conflicts are never silently dropped.
	res, err := tx.Exec(ctx, `
		INSERT INTO events (
			event_id, tenant_id, site_id, asset_id, sensor_id, device_id, stream_generation_id, identity_status, occurred_at, received_at,
			seq_no, source, category, severity, confidence, protocol, src, dst, action,
			metadata, rule_id, rule_version, attck_enterprise, attck_ics, quality_flags, schema_version
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7::uuid, $8, $9, $10,
			$11, $12, $13, $14, $15, $16, $17, $18, $19,
			$20, $21, $22, $23, $24, $25, $26
		)
		ON CONFLICT (tenant_id, event_id) DO NOTHING
	`,
		ev.EventID, ev.TenantID, ev.SiteID, ev.AssetID, ev.SensorID, devArg, genArg, identityStatus, ev.OccurredAt, ev.ReceivedAt,
		ev.SeqNo, ev.Source, ev.Category, ev.Severity, ev.Confidence, ev.Protocol, ev.Src, ev.Dst, ev.Action,
		ev.Metadata, ev.RuleID, ev.RuleVersion, ev.AttckEnterprise, ev.AttckICS, ev.QualityFlags, ev.SchemaVersion,
	)

	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_events_device_generation_seq" && devArg != nil && genArg != nil {
			if _, rbErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT sp_event_insert"); rbErr != nil {
				return false, fmt.Errorf("%w: failed rollback to savepoint: %v", ErrQuarantineFailed, rbErr)
			}

			var existingEventID, existingTenantID string
			lookupErr := tx.QueryRow(ctx, `
				SELECT event_id::text, tenant_id
				FROM events
				WHERE device_id = $1 AND stream_generation_id = $2::uuid AND seq_no = $3
			`, *devArg, *genArg, ev.SeqNo).Scan(&existingEventID, &existingTenantID)
			if lookupErr != nil {
				if errors.Is(lookupErr, pgx.ErrNoRows) || errors.Is(lookupErr, sql.ErrNoRows) {
					return false, fmt.Errorf("transient conflict resolution race on (%s, %s, %d): %w", *devArg, *genArg, ev.SeqNo, err)
				}
				return false, fmt.Errorf("%w: lookup conflicting stream row: %v", ErrQuarantineFailed, lookupErr)
			}

			conflictID, qErr := r.recordStreamConflictAndQuarantineTx(
				ctx, tx, ev, *devArg, *genArg, existingEventID, existingTenantID, "STREAM_GENERATION_CONFLICT",
			)
			if qErr != nil {
				return false, qErr
			}
			if cErr := tx.Commit(ctx); cErr != nil {
				return false, fmt.Errorf("%w: commit stream conflict quarantine: %v", ErrQuarantineFailed, cErr)
			}
			return false, &StreamGenerationConflictError{
				ConflictID:         conflictID,
				DeviceID:           *devArg,
				StreamGenerationID: *genArg,
				SeqNo:              ev.SeqNo,
				IncomingEventID:    ev.EventID,
				Reason:             "STREAM_GENERATION_CONFLICT",
			}
		}
		return false, fmt.Errorf("failed to insert event: %w", err)
	}

	if _, relErr := tx.Exec(ctx, "RELEASE SAVEPOINT sp_event_insert"); relErr != nil {
		return false, fmt.Errorf("failed to release savepoint: %w", relErr)
	}

	// If no rows were affected, verify whether (tenant_id, event_id) is a genuine idempotent replay
	// or a conflicting mutation of stream identity on the same event_id.
	if res.RowsAffected() == 0 {
		var existingDev, existingGen, existingStatus string
		var existingSeq int64
		qErr := tx.QueryRow(ctx, `
			SELECT COALESCE(device_id, ''), COALESCE(stream_generation_id::text, ''), seq_no, identity_status
			FROM events
			WHERE tenant_id = $1 AND event_id = $2::uuid
		`, ev.TenantID, ev.EventID).Scan(&existingDev, &existingGen, &existingSeq, &existingStatus)
		if qErr != nil {
			return false, fmt.Errorf("failed to verify existing event identity: %w", qErr)
		}

		incomingDev := ""
		incomingGen := ""
		if devArg != nil {
			incomingDev = *devArg
			incomingGen = *genArg
		}

		sameTuple := existingDev == incomingDev &&
			strings.EqualFold(existingGen, incomingGen) &&
			(existingStatus == IdentityStatusLegacyUnattributed && identityStatus == IdentityStatusLegacyUnattributed || existingSeq == ev.SeqNo)
		if sameTuple {
			if cErr := tx.Commit(ctx); cErr != nil {
				return false, fmt.Errorf("failed to commit idempotent replay check: %w", cErr)
			}
			return false, nil
		}

		conflictDev := incomingDev
		if conflictDev == "" {
			conflictDev = existingDev
		}
		conflictGen := incomingGen
		if conflictGen == "" {
			conflictGen = existingGen
		}
		if conflictDev == "" || conflictGen == "" {
			return false, fmt.Errorf("%w: incomplete mismatch quarantine tuple", ErrQuarantineFailed)
		}

		conflictID, qErr := r.recordStreamConflictAndQuarantineTx(
			ctx, tx, ev, conflictDev, conflictGen, ev.EventID, ev.TenantID, "EVENT_ID_STREAM_MISMATCH",
		)
		if qErr != nil {
			return false, qErr
		}
		if cErr := tx.Commit(ctx); cErr != nil {
			return false, fmt.Errorf("%w: commit event_id mismatch quarantine: %v", ErrQuarantineFailed, cErr)
		}
		return false, &StreamGenerationConflictError{
			ConflictID:         conflictID,
			DeviceID:           conflictDev,
			StreamGenerationID: conflictGen,
			SeqNo:              ev.SeqNo,
			IncomingEventID:    ev.EventID,
			Reason:             "EVENT_ID_STREAM_MISMATCH",
		}
	}

	alertGenerated := false

	// Phase-1 Alert Adapter: deterministic synthetic-event condition
	if ev.Severity == "CRITICAL" || ev.Severity == "FATAL" {
		alertID := uuid.New().String()
		_, err := tx.Exec(ctx, `
			INSERT INTO alerts (alert_id, event_id, tenant_id, severity, description, created_at)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (tenant_id, event_id) DO NOTHING
		`,
			alertID, ev.EventID, ev.TenantID, ev.Severity,
			fmt.Sprintf("Phase-1 Alert triggered by %s event from %s", ev.Severity, ev.Source),
			time.Now().UTC(),
		)
		if err != nil {
			return false, fmt.Errorf("failed to insert phase-1 alert: %w", err)
		}
		alertGenerated = true
		log.Printf("Generated Phase-1 Alert: %s", alertID)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to commit tx: %w", err)
	}

	return alertGenerated, nil
}

// ListStreamGenerationConflicts returns tenant-scoped non-sensitive diagnostic records.
// Cross-tenant existing_event_id and existing_tenant_id fields are omitted to preserve tenant isolation.
func (r *Repository) ListStreamGenerationConflicts(ctx context.Context, tenantID string, limit int) ([]StreamGenerationConflictDiagnostic, error) {
	if tenantID == "" {
		return nil, fmt.Errorf("%w: tenant_id is required", ErrInvalidStreamIdentity)
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}

	rows, err := r.pool.Query(ctx, `
		SELECT
			c.conflict_id::text, c.tenant_id, c.device_id, c.stream_generation_id::text, c.seq_no,
			c.existing_event_id::text, c.existing_tenant_id, c.incoming_event_id::text, c.conflict_reason,
			c.incoming_source, c.incoming_category, c.incoming_severity, c.incoming_occurred_at,
			COALESCE(q.quarantine_id::text, ''), COALESCE(q.payload_sha256, ''),
			COALESCE(q.protection_mode, ''), COALESCE(q.quarantine_state, ''), c.detected_at
		FROM stream_generation_conflicts c
		LEFT JOIN quarantined_conflict_events q ON q.conflict_id = c.conflict_id AND q.tenant_id = c.tenant_id
		WHERE c.tenant_id = $1
		ORDER BY c.detected_at DESC
		LIMIT $2
	`, tenantID, limit)
	if err != nil {
		return nil, fmt.Errorf("query stream generation conflicts: %w", err)
	}
	defer rows.Close()

	var out []StreamGenerationConflictDiagnostic
	for rows.Next() {
		var d StreamGenerationConflictDiagnostic
		var existingID, existingTenant string
		var occAt sql.NullTime
		if err := rows.Scan(
			&d.ConflictID, &d.TenantID, &d.DeviceID, &d.StreamGenerationID, &d.SeqNo,
			&existingID, &existingTenant, &d.IncomingEventID, &d.ConflictReason,
			&d.IncomingSource, &d.IncomingCategory, &d.IncomingSeverity, &occAt,
			&d.QuarantineID, &d.PayloadSHA256, &d.ProtectionMode, &d.QuarantineState, &d.DetectedAt,
		); err != nil {
			return nil, fmt.Errorf("scan stream generation conflict: %w", err)
		}
		if occAt.Valid {
			d.IncomingOccurredAt = occAt.Time
		}
		if existingTenant == tenantID {
			d.ExistingEventID = existingID
			d.ExistingTenantID = existingTenant
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// GetQuarantinedConflictEvent retrieves and verifies a quarantined conflicting event
// strictly within the owning tenant scope for authorized investigation/recovery.
func (r *Repository) GetQuarantinedConflictEvent(ctx context.Context, tenantID, conflictID string) (*QuarantinedConflictEvent, error) {
	if tenantID == "" || conflictID == "" {
		return nil, ErrQuarantinedEventNotFound
	}
	if _, err := uuid.Parse(conflictID); err != nil {
		return nil, ErrQuarantinedEventNotFound
	}

	var q QuarantinedConflictEvent
	var devID, genID, incomingEventID string
	var seqNo int64
	var nonce, sealed []byte
	err := r.pool.QueryRow(ctx, `
		SELECT
			quarantine_id::text, conflict_id::text, device_id, stream_generation_id::text, seq_no,
			incoming_event_id::text, conflict_reason, payload_sha256, protection_mode,
			payload_nonce, protected_payload, quarantined_at
		FROM quarantined_conflict_events
		WHERE tenant_id = $1 AND conflict_id = $2::uuid
	`, tenantID, conflictID).Scan(
		&q.QuarantineID, &q.ConflictID, &devID, &genID, &seqNo,
		&incomingEventID, &q.ConflictReason, &q.PayloadSHA256, &q.ProtectionMode,
		&nonce, &sealed, &q.QuarantinedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, sql.ErrNoRows) {
			return nil, ErrQuarantinedEventNotFound
		}
		return nil, fmt.Errorf("query quarantined conflict event: %w", err)
	}

	ev, err := r.unsealQuarantinedEvent(
		tenantID, devID, genID, seqNo, incomingEventID, q.ConflictReason,
		q.PayloadSHA256, q.ProtectionMode, nonce, sealed,
	)
	if err != nil {
		return nil, err
	}
	q.Event = ev
	return &q, nil
}
