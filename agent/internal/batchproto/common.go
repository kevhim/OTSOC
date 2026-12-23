package batchproto

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

// StrategyKind selects the isolated SQLite persistence strategy for benchmarks and crash tests.
type StrategyKind string

const (
	StrategyBaseline StrategyKind = "baseline"
	StrategyA        StrategyKind = "strategy_a"
	StrategyB        StrategyKind = "strategy_b"
	StrategyC        StrategyKind = "strategy_c"

	maxEvidenceLossRefRows = 256
	maxLossRangeRows       = 256
	maxRecentRejectedDedup = 256
	maxRelatedFindingIDs   = 16
	maxLossTenantIDRunes   = 128
	maxLossSourceRunes     = 255
	maxLossReasonRunes     = 512
	maxLossEventIDRunes    = 128
)

var (
	ErrSimulatedDiskFull = errors.New("sqlite3: database or disk is full (SQLITE_FULL)")
	ErrSimulatedIOError  = errors.New("sqlite3: disk I/O error (SQLITE_IOERR)")
	ErrStoreClosing      = errors.New("batchproto store closing")
	ErrStorageEmergency  = errors.New("STORAGE_EMERGENCY")
)

// Config parameterizes an isolated batching prototype store without altering production storage defaults.
type Config struct {
	Strategy           StrategyKind
	QuotaBytes         int64
	MaxBatchSize       int
	MaxBatchWait       time.Duration
	WriterQueueCap     int
	WriterLinger       time.Duration
	AckBatchSize       int
	QuotaCheckEveryOps int
	ShutdownTimeout    time.Duration
	HealthNotifier     health.Notifier
}

// DefaultConfig returns bounded defaults appropriate for the requested strategy.
func DefaultConfig(strategy StrategyKind) Config {
	cfg := Config{
		Strategy:           strategy,
		QuotaBytes:         50 * 1024 * 1024, // 50 MiB production cap unchanged
		MaxBatchSize:       32,
		MaxBatchWait:       25 * time.Millisecond,
		WriterQueueCap:     256,
		WriterLinger:       15 * time.Millisecond,
		AckBatchSize:       50,
		QuotaCheckEveryOps: 32,
		ShutdownTimeout:    10 * time.Second,
	}
	switch strategy {
	case StrategyB:
		cfg.MaxBatchWait = 50 * time.Millisecond
	case StrategyC:
		cfg.MaxBatchSize = 64
		cfg.MaxBatchWait = 50 * time.Millisecond
		cfg.WriterLinger = 15 * time.Millisecond
	}
	return cfg
}

// FaultHooks injects deterministic errors for durability and crash-matrix verification.
type FaultHooks struct {
	BeforeTxCommit              func(commitIdx uint64) error
	AfterStoreBeforeScanStatus  func() error
	AfterCommitBeforeAck        func(commitIdx uint64) error
	MidBatchConstraintAtEventID string
	SimulateDiskFull            atomic.Bool
	SimulateIOError             atomic.Bool
	SimulateTxCommitError       func() error
}

// BatchItem bundles a canonical event with its detection findings and scan status record.
type BatchItem struct {
	Event      *events.CanonicalEvent
	Findings   []*events.CanonicalEvent
	ScanStatus *interfaces.ScanStatusRecord
}

// StatsSnapshot summarizes commit amplification, latency percentiles, queue depth, quota telemetry, and footprint.
type StatsSnapshot struct {
	Strategy              StrategyKind `json:"strategy"`
	CommitCount           uint64       `json:"commit_count"`
	EventsCommitted       uint64       `json:"events_committed"`
	FindingsCommitted     uint64       `json:"findings_committed"`
	ScanStatusesCommitted uint64       `json:"scan_statuses_committed"`
	EventsRemoved         uint64       `json:"events_removed"`
	ScanStatusesAcked     uint64       `json:"scan_statuses_acked"`
	QuotaChecksExecuted   uint64       `json:"quota_checks_executed"`
	QuotaEmergencyRejects uint64       `json:"quota_emergency_rejects"`
	QuotaCriticalBypasses uint64       `json:"quota_critical_bypasses"`
	QuotaPrunedRows       uint64       `json:"quota_pruned_rows"`
	CompactedEvidenceRefs uint64       `json:"compacted_evidence_refs"`
	HealthSignalsEmitted  uint64       `json:"health_signals_emitted"`
	SavepointFallbacks    uint64       `json:"savepoint_fallbacks"`
	GroupCoalescedBatches uint64       `json:"group_coalesced_batches"`
	TxPerEvent            float64      `json:"tx_per_event"`
	MaxWriterQueueDepth   int64        `json:"max_writer_queue_depth"`
	AvgQueueWaitMs        float64      `json:"avg_queue_wait_ms"`
	MaxQueueWaitMs        float64      `json:"max_queue_wait_ms"`
	CommitLatencyP50Ms    float64      `json:"commit_latency_p50_ms"`
	CommitLatencyP95Ms    float64      `json:"commit_latency_p95_ms"`
	CommitLatencyP99Ms    float64      `json:"commit_latency_p99_ms"`
	DBBytes               int64        `json:"db_bytes"`
	WALBytes              int64        `json:"wal_bytes"`
	SHMBytes              int64        `json:"shm_bytes"`
	TotalPersistenceBytes int64        `json:"total_persistence_bytes"`
}

type metricsRecorder struct {
	mu                  sync.Mutex
	latenciesNs         []int64
	commitCount         uint64
	eventsCommitted     uint64
	findingsCommitted   uint64
	statusesCommitted   uint64
	eventsRemoved       uint64
	statusesAcked       uint64
	quotaChecks         uint64
	quotaRejects        uint64
	quotaCriticalBypass uint64
	quotaPrunedRows     uint64
	compactedEvRefs     uint64
	healthSignals       uint64
	savepointFallbacks  uint64
	coalescedBatches    uint64
	maxWriterQueueDepth int64
	queueWaitSumNs      int64
	queueWaitMaxNs      int64
	queueWaitCount      uint64
}

func (m *metricsRecorder) recordCommit(dur time.Duration, eventsN, findingsN, statusesN, removedN, ackedN uint64, coalesced bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commitCount++
	m.eventsCommitted += eventsN
	m.findingsCommitted += findingsN
	m.statusesCommitted += statusesN
	m.eventsRemoved += removedN
	m.statusesAcked += ackedN
	if coalesced {
		m.coalescedBatches++
	}
	if len(m.latenciesNs) < 250000 {
		m.latenciesNs = append(m.latenciesNs, dur.Nanoseconds())
	}
}

func (m *metricsRecorder) recordQueueWait(depth int64, wait time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if depth > m.maxWriterQueueDepth {
		m.maxWriterQueueDepth = depth
	}
	ns := wait.Nanoseconds()
	m.queueWaitSumNs += ns
	if ns > m.queueWaitMaxNs {
		m.queueWaitMaxNs = ns
	}
	m.queueWaitCount++
}

func (m *metricsRecorder) incQuotaCheck() {
	m.mu.Lock()
	m.quotaChecks++
	m.mu.Unlock()
}

func (m *metricsRecorder) addQuotaReject(n uint64) {
	m.mu.Lock()
	m.quotaRejects += n
	m.mu.Unlock()
}

func (m *metricsRecorder) addQuotaCriticalBypass(n uint64) {
	m.mu.Lock()
	m.quotaCriticalBypass += n
	m.mu.Unlock()
}

func (m *metricsRecorder) addQuotaPruned(n uint64) {
	m.mu.Lock()
	m.quotaPrunedRows += n
	m.mu.Unlock()
}

func (m *metricsRecorder) incCompactedEvidenceRefs() {
	m.mu.Lock()
	m.compactedEvRefs++
	m.mu.Unlock()
}

func (m *metricsRecorder) addHealthSignals(n uint64) {
	m.mu.Lock()
	m.healthSignals += n
	m.mu.Unlock()
}

func (m *metricsRecorder) incSavepointFallback() {
	m.mu.Lock()
	m.savepointFallbacks++
	m.mu.Unlock()
}

func (m *metricsRecorder) snapshot(strategy StrategyKind, dbPath string) StatsSnapshot {
	m.mu.Lock()
	lats := append([]int64(nil), m.latenciesNs...)
	snap := StatsSnapshot{
		Strategy:              strategy,
		CommitCount:           m.commitCount,
		EventsCommitted:       m.eventsCommitted,
		FindingsCommitted:     m.findingsCommitted,
		ScanStatusesCommitted: m.statusesCommitted,
		EventsRemoved:         m.eventsRemoved,
		ScanStatusesAcked:     m.statusesAcked,
		QuotaChecksExecuted:   m.quotaChecks,
		QuotaEmergencyRejects: m.quotaRejects,
		QuotaCriticalBypasses: m.quotaCriticalBypass,
		QuotaPrunedRows:       m.quotaPrunedRows,
		CompactedEvidenceRefs: m.compactedEvRefs,
		HealthSignalsEmitted:  m.healthSignals,
		SavepointFallbacks:    m.savepointFallbacks,
		GroupCoalescedBatches: m.coalescedBatches,
		MaxWriterQueueDepth:   m.maxWriterQueueDepth,
	}
	if m.eventsCommitted > 0 {
		snap.TxPerEvent = float64(m.commitCount) / float64(m.eventsCommitted)
	}
	if m.queueWaitCount > 0 {
		snap.AvgQueueWaitMs = float64(m.queueWaitSumNs) / float64(m.queueWaitCount) / 1e6
		snap.MaxQueueWaitMs = float64(m.queueWaitMaxNs) / 1e6
	}
	m.mu.Unlock()

	if len(lats) > 0 {
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		snap.CommitLatencyP50Ms = float64(lats[percentileIdx(len(lats), 0.50)]) / 1e6
		snap.CommitLatencyP95Ms = float64(lats[percentileIdx(len(lats), 0.95)]) / 1e6
		snap.CommitLatencyP99Ms = float64(lats[percentileIdx(len(lats), 0.99)]) / 1e6
	}
	snap.DBBytes, snap.WALBytes, snap.SHMBytes = statSQLiteTriad(dbPath)
	snap.TotalPersistenceBytes = snap.DBBytes + snap.WALBytes + snap.SHMBytes
	return snap
}

func percentileIdx(n int, q float64) int {
	if n <= 1 {
		return 0
	}
	idx := int(float64(n-1) * q)
	if idx < 0 {
		return 0
	}
	if idx >= n {
		return n - 1
	}
	return idx
}

func statSQLiteTriad(dbPath string) (dbBytes, walBytes, shmBytes int64) {
	if st, err := os.Stat(dbPath); err == nil {
		dbBytes = st.Size()
	}
	if st, err := os.Stat(dbPath + "-wal"); err == nil {
		walBytes = st.Size()
	}
	if st, err := os.Stat(dbPath + "-shm"); err == nil {
		shmBytes = st.Size()
	}
	return dbBytes, walBytes, shmBytes
}

func normalizeEventSeverity(sev string) string {
	switch strings.ToUpper(strings.TrimSpace(sev)) {
	case "CRITICAL":
		return "CRITICAL"
	case "FATAL":
		return "FATAL"
	case "WARNING", "WARN":
		return "WARNING"
	case "DEBUG":
		return "DEBUG"
	default:
		return "INFO"
	}
}

func isCriticalSeverity(sev string) bool {
	u := strings.ToUpper(strings.TrimSpace(sev))
	return u == "CRITICAL" || u == "FATAL"
}

func scanStatusQuotaSeverity(status string) string {
	switch status {
	case events.ScanStatusFailed, events.ScanStatusCompleteWithFindings:
		return "CRITICAL"
	case events.ScanStatusPartialBudgetExceeded, events.ScanStatusPartialRuleTimeout:
		return "WARNING"
	default:
		return "INFO"
	}
}

func isValidScanStatusValue(s string) bool {
	return events.IsValidScanStatus(s)
}

// deterministicStatusID delegates directly to canonical RFC 4122 UUIDv5 events.DeterministicScanStatusID
// so central PostgreSQL receipt verification and local SQLite status IDs match production 100%.
func deterministicStatusID(tenantID, sourceEventID string) string {
	return events.DeterministicScanStatusID(tenantID, sourceEventID)
}

func nonNilSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func clampRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

func prepareEventPayload(ev *events.CanonicalEvent, deviceID, streamGenID string, seqNo int64) (string, string, bool, error) {
	if ev == nil || strings.TrimSpace(ev.EventID) == "" {
		return "", "", false, fmt.Errorf("%w: event and event_id are required", storage.ErrStoreFailedBeforeCommit)
	}
	copyEv := *ev
	if copyEv.DeviceID == "" {
		copyEv.DeviceID = deviceID
	}
	if copyEv.StreamGenerationID == "" {
		copyEv.StreamGenerationID = streamGenID
	}
	copyEv.SeqNo = seqNo
	b, err := copyEv.Serialize()
	if err != nil {
		return "", "", false, fmt.Errorf("%w: marshal event %s: %w", storage.ErrStoreFailedBeforeCommit, ev.EventID, err)
	}
	return string(b), normalizeEventSeverity(copyEv.Severity), events.IsLocallyScannableCategory(copyEv.Category), nil
}

func verifyIdempotentEventMatch(event *events.CanonicalEvent, existingDev, existingGen string, existingSeq int64, existingPayload, locationLabel string) error {
	if event.DeviceID != "" && existingDev != "" && event.DeviceID != existingDev {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different device_id (%s != %s)",
			storage.ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingDev, event.DeviceID)
	}
	if event.StreamGenerationID != "" && existingGen != "" && event.StreamGenerationID != existingGen {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different stream_generation_id (%s != %s)",
			storage.ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingGen, event.StreamGenerationID)
	}
	if event.SeqNo != 0 && event.SeqNo != existingSeq {
		return fmt.Errorf("%w: integrity error: event_id %s already %s with different seq_no (%d != %d)",
			storage.ErrStoreFailedBeforeCommit, event.EventID, locationLabel, existingSeq, event.SeqNo)
	}
	if existingEv, decErr := events.Deserialize([]byte(existingPayload)); decErr == nil {
		if existingEv.TenantID != event.TenantID || existingEv.Severity != event.Severity || existingEv.Category != event.Category || existingEv.Source != event.Source {
			return fmt.Errorf("%w: integrity error: event_id %s already %s with different payload",
				storage.ErrStoreFailedBeforeCommit, event.EventID, locationLabel)
		}
	}
	return nil
}

func extractEvidenceIDs(ev *events.CanonicalEvent) []string {
	if ev == nil || ev.Metadata == nil {
		return nil
	}
	raw, ok := ev.Metadata["evidence_event_ids"]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return append([]string(nil), v...)
	case []interface{}:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func encodeJSONStringSlice(items []string) string {
	if len(items) == 0 {
		return "[]"
	}
	b, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func parsePayloadMeta(raw string) (tenantID, source, category string, evidenceIDs []string) {
	var parsed events.CanonicalEvent
	if json.Unmarshal([]byte(raw), &parsed) != nil {
		return "", "", "", nil
	}
	return parsed.TenantID, parsed.Source, parsed.Category, extractEvidenceIDs(&parsed)
}

func checkScanStatusBoundsProto(rec *interfaces.ScanStatusRecord, statusID, resolvedDev, resolvedGen string, resolvedSeq int64) error {
	if rec == nil || strings.TrimSpace(rec.SourceEventID) == "" {
		return fmt.Errorf("%w: scan status record and source_event_id are required", storage.ErrStoreFailedBeforeCommit)
	}
	if !isValidScanStatusValue(rec.Status) {
		return fmt.Errorf("%w: invalid scan_status %q", storage.ErrStoreFailedBeforeCommit, rec.Status)
	}
	cand := &events.DurableScanStatus{
		StatusID:           statusID,
		TenantID:           rec.TenantID,
		DeviceID:           resolvedDev,
		StreamGenerationID: resolvedGen,
		SourceEventID:      rec.SourceEventID,
		SourceSeqNo:        resolvedSeq,
		ScanStatus:         rec.Status,
		TotalRules:         rec.TotalRules,
		RulesEvaluated:     rec.RulesEvaluated,
		RulesSkipped:       rec.RulesSkipped,
		RulesTimedOut:      rec.RulesTimedOut,
		FindingsCount:      rec.FindingsCount,
		PartialReasons:     nonNilSlice(rec.PartialReasons),
		Errors:             nonNilSlice(rec.Errors),
		DurationMS:         rec.DurationMS,
	}
	if err := cand.CheckBounds(); err != nil {
		return fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, err)
	}
	return nil
}

type protoScanStatusTransportState struct {
	payloadSHA     string
	acked          bool
	conflicted     bool
	attemptCount   int
	transportState string
}

// loadScanStatusTransportStateProtoTx matches production storage/scan_status_retention.go:833
// by recomputing canonical PayloadSHA256 from stored columns inside the transaction.
func loadScanStatusTransportStateProtoTx(ctx context.Context, tx *sql.Tx, statusID, tenantID, deviceID string) (*protoScanStatusTransportState, bool, error) {
	query := `
		SELECT status_id, tenant_id, device_id, stream_generation_id, source_event_id, source_seq_no,
		       scan_status, total_rules, rules_evaluated, rules_skipped, rules_timed_out,
		       findings_count, partial_reasons, errors, duration_ms,
		       COALESCE(status_acked, 0), COALESCE(transport_conflict, 0), COALESCE(transport_attempt_count, 0),
		       COALESCE(transport_state, 'PENDING')
		FROM detection_scan_status
		WHERE status_id = ? AND tenant_id = ?`
	args := []interface{}{statusID, tenantID}
	if deviceID != "" {
		query += ` AND device_id = ?`
		args = append(args, deviceID)
	}

	var cur events.DurableScanStatus
	var partialJSON, errsJSON string
	var ackedInt, conflictInt, attemptCount int
	var transportState string
	err := tx.QueryRowContext(ctx, query, args...).Scan(
		&cur.StatusID, &cur.TenantID, &cur.DeviceID, &cur.StreamGenerationID, &cur.SourceEventID, &cur.SourceSeqNo,
		&cur.ScanStatus, &cur.TotalRules, &cur.RulesEvaluated, &cur.RulesSkipped, &cur.RulesTimedOut,
		&cur.FindingsCount, &partialJSON, &errsJSON, &cur.DurationMS,
		&ackedInt, &conflictInt, &attemptCount, &transportState,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect scan status %s: %w", statusID, err)
	}
	if partialJSON != "" {
		if jErr := json.Unmarshal([]byte(partialJSON), &cur.PartialReasons); jErr != nil {
			return nil, false, fmt.Errorf("decode scan status partial_reasons (%s): %w", statusID, jErr)
		}
	}
	if errsJSON != "" {
		if jErr := json.Unmarshal([]byte(errsJSON), &cur.Errors); jErr != nil {
			return nil, false, fmt.Errorf("decode scan status errors (%s): %w", statusID, jErr)
		}
	}
	curSHA, shaErr := cur.PayloadSHA256()
	if shaErr != nil {
		return nil, false, shaErr
	}
	return &protoScanStatusTransportState{
		payloadSHA:     curSHA,
		acked:          ackedInt == 1,
		conflicted:     conflictInt != 0,
		attemptCount:   attemptCount,
		transportState: transportState,
	}, true, nil
}

func validatePartialScanStatusIdentityProto(rec *interfaces.ScanStatusRecord) error {
	if rec == nil || rec.SourceEventID == "" {
		return fmt.Errorf("%w: scan status record and source_event_id are required", storage.ErrStoreFailedBeforeCommit)
	}
	if !isValidScanStatusValue(rec.Status) {
		return fmt.Errorf("%w: invalid scan_status %q", storage.ErrStoreFailedBeforeCommit, rec.Status)
	}
	hasDev := rec.DeviceID != ""
	hasGen := rec.StreamGenerationID != ""
	hasSeq := rec.SeqNo != 0
	if hasDev != hasGen {
		return fmt.Errorf("%w: device_id and stream_generation_id must both be provided or both omitted", storage.ErrStoreFailedBeforeCommit)
	}
	if rec.SeqNo < 0 {
		return fmt.Errorf("%w: seq_no cannot be negative", storage.ErrStoreFailedBeforeCommit)
	}
	if hasDev && rec.SeqNo < 1 {
		return fmt.Errorf("%w: seq_no must be >= 1 when stream identity is specified", storage.ErrStoreFailedBeforeCommit)
	}
	if hasSeq && !hasDev {
		return fmt.Errorf("%w: seq_no requires device_id and stream_generation_id", storage.ErrStoreFailedBeforeCommit)
	}
	if hasDev {
		if strings.TrimSpace(rec.DeviceID) == "" {
			return fmt.Errorf("%w: device_id must not be blank", storage.ErrStoreFailedBeforeCommit)
		}
		parsedGen, err := uuid.Parse(rec.StreamGenerationID)
		if err != nil || parsedGen == uuid.Nil {
			return fmt.Errorf("%w: invalid stream_generation_id %q", storage.ErrStoreFailedBeforeCommit, rec.StreamGenerationID)
		}
	}
	return nil
}

// compactEvidenceRefsBatchTx matches production compactEvidenceRefsTx (maxEvidenceLossRefRows = 256).
func compactEvidenceRefsBatchTx(ctx context.Context, tx *sql.Tx) (bool, error) {
	var totalTerminal int
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM finding_evidence_refs
		WHERE evidence_state IN ('ACKED_AFTER_EVIDENCE_LOSS', 'FINDING_IN_DLQ', 'SOURCE_IN_DLQ', 'FINDING_PRUNED', 'PRUNED_UNEXPORTED')
	`).Scan(&totalTerminal)
	if err != nil {
		return false, err
	}
	if totalTerminal <= maxEvidenceLossRefRows {
		return false, nil
	}

	excess := totalTerminal - maxEvidenceLossRefRows
	res, delErr := tx.ExecContext(ctx, `
		DELETE FROM finding_evidence_refs
		WHERE rowid IN (
			SELECT rowid FROM finding_evidence_refs
			WHERE evidence_state IN ('ACKED_AFTER_EVIDENCE_LOSS', 'FINDING_IN_DLQ', 'SOURCE_IN_DLQ', 'FINDING_PRUNED', 'PRUNED_UNEXPORTED')
			ORDER BY
				CASE evidence_state
					WHEN 'ACKED_AFTER_EVIDENCE_LOSS' THEN 1
					WHEN 'SOURCE_IN_DLQ' THEN 2
					WHEN 'FINDING_IN_DLQ' THEN 3
					WHEN 'FINDING_PRUNED' THEN 4
					WHEN 'PRUNED_UNEXPORTED' THEN 5
					ELSE 6
				END ASC,
				updated_at ASC,
				finding_event_id ASC,
				source_event_id ASC
			LIMIT ?
		)
	`, excess)
	if delErr != nil {
		return false, delErr
	}
	deleted, _ := res.RowsAffected()
	if deleted > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE agent_state
			SET compacted_evidence_refs_total = compacted_evidence_refs_total + ?,
			    evidence_refs_saturated = 1
			WHERE id = 1
		`, deleted); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func indexFindingEvidenceBatchTx(ctx context.Context, tx *sql.Tx, finding *events.CanonicalEvent) (bool, error) {
	if finding == nil || finding.Category != "detection/finding" {
		return false, nil
	}
	evIDs := extractEvidenceIDs(finding)
	if len(evIDs) == 0 {
		return false, nil
	}
	for _, srcID := range evIDs {
		if srcID == "" {
			continue
		}
		state := storage.EvidenceStateActive
		lossReason := ""
		var payload string
		err := tx.QueryRowContext(ctx, `SELECT payload FROM events WHERE event_id = ?`, srcID).Scan(&payload)
		if err == nil {
			srcTenant, _, _, _ := parsePayloadMeta(payload)
			if finding.TenantID != "" && srcTenant != "" && srcTenant != finding.TenantID {
				state = storage.EvidenceStateTenantMismatch
				lossReason = "cross_tenant_reference_rejected"
			}
		} else if errors.Is(err, sql.ErrNoRows) {
			var dlqPayload string
			if dErr := tx.QueryRowContext(ctx, `SELECT payload FROM dead_letter_queue WHERE event_id = ?`, srcID).Scan(&dlqPayload); dErr == nil {
				dlqTenant, _, _, _ := parsePayloadMeta(dlqPayload)
				if finding.TenantID != "" && dlqTenant != "" && dlqTenant != finding.TenantID {
					state = storage.EvidenceStateTenantMismatch
					lossReason = "cross_tenant_reference_rejected"
				} else {
					state = storage.EvidenceStateSourceInDLQ
					lossReason = "source_in_dlq"
				}
			} else {
				var lossCount int
				_ = tx.QueryRowContext(ctx, `
					SELECT COUNT(*) FROM telemetry_loss_ranges
					WHERE last_event_id = ? AND loss_kind LIKE 'QUOTA_PRUNED%' AND (tenant_id = ? OR ? = '')
				`, srcID, finding.TenantID, finding.TenantID).Scan(&lossCount)
				if lossCount > 0 {
					state = storage.EvidenceStatePrunedUnexported
					lossReason = "QUOTA_PRUNED_FINDING_EVIDENCE"
				} else {
					state = storage.EvidenceStateSourceMissing
				}
			}
		} else {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO finding_evidence_refs (
				finding_event_id, source_event_id, tenant_id, finding_severity, evidence_state, loss_reason, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, finding.EventID, srcID, finding.TenantID, normalizeEventSeverity(finding.Severity), state, lossReason); err != nil {
			return false, err
		}
	}
	return compactEvidenceRefsBatchTx(ctx, tx)
}

// sequenceStateEntry tracks one inserted sequence disposition inside a batch transaction.
type sequenceStateEntry struct {
	SeqNo       int64
	TenantID    string
	EventID     string
	Disposition string
	ScanStatus  string
}

func commitSequenceBatchTx(ctx context.Context, tx *sql.Tx, deviceID, streamGenID string, entries []sequenceStateEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO detection_status_watermarks (device_id, stream_generation_id)
		VALUES (?, ?)
	`, deviceID, streamGenID); err != nil {
		return fmt.Errorf("init watermark row: %w", err)
	}

	var oldW int64
	if err := tx.QueryRowContext(ctx, `
		SELECT contiguous_prefix_seq
		FROM detection_status_watermarks
		WHERE device_id = ? AND stream_generation_id = ?
	`, deviceID, streamGenID).Scan(&oldW); err != nil {
		return fmt.Errorf("load watermark: %w", err)
	}

	allTerminal := true
	firstSeq := entries[0].SeqNo
	var deltaScanned, deltaNonScan int64
	for i, e := range entries {
		if i > 0 && e.SeqNo != entries[i-1].SeqNo+1 {
			allTerminal = false
		}
		switch e.Disposition {
		case storage.SequenceDispositionScanned:
			deltaScanned++
		case storage.SequenceDispositionNonScannable:
			deltaNonScan++
		default:
			allTerminal = false
		}
	}

	if allTerminal && firstSeq == oldW+1 {
		var blockerCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT (
				SELECT COUNT(*) FROM detection_sequence_states
				WHERE device_id = ? AND stream_generation_id = ? AND seq_no > ?
			) + (
				SELECT COUNT(*) FROM detection_sequence_gaps
				WHERE device_id = ? AND stream_generation_id = ? AND seq_end > ?
			)
		`, deviceID, streamGenID, oldW, deviceID, streamGenID, oldW).Scan(&blockerCount); err != nil {
			return fmt.Errorf("check watermark blockers: %w", err)
		}
		if blockerCount == 0 {
			newW := entries[len(entries)-1].SeqNo
			res, err := tx.ExecContext(ctx, `
				UPDATE detection_status_watermarks
				SET contiguous_prefix_seq = ?,
				    scanned_total = scanned_total + ?,
				    non_scannable_total = non_scannable_total + ?,
				    updated_at = CURRENT_TIMESTAMP
				WHERE device_id = ? AND stream_generation_id = ? AND contiguous_prefix_seq = ?
			`, newW, deltaScanned, deltaNonScan, deviceID, streamGenID, oldW)
			if err != nil {
				return fmt.Errorf("fast-path advance watermark: %w", err)
			}
			if aff, _ := res.RowsAffected(); aff != 1 {
				return fmt.Errorf("fast-path watermark optimistic update expected 1 row, got %d", aff)
			}
			return nil
		}
	}

	for _, e := range entries {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO detection_sequence_states (
				device_id, stream_generation_id, seq_no, tenant_id, source_event_id, disposition, scan_status, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
			ON CONFLICT(device_id, stream_generation_id, seq_no) DO UPDATE SET
				disposition = excluded.disposition,
				scan_status = excluded.scan_status,
				updated_at = CURRENT_TIMESTAMP
		`, deviceID, streamGenID, e.SeqNo, e.TenantID, e.EventID, e.Disposition, e.ScanStatus); err != nil {
			return fmt.Errorf("insert sequence state seq=%d: %w", e.SeqNo, err)
		}
	}

	return advanceWatermarkContiguousTx(ctx, tx, deviceID, streamGenID)
}

func advanceWatermarkContiguousTx(ctx context.Context, tx *sql.Tx, deviceID, streamGenID string) error {
	var oldW int64
	if err := tx.QueryRowContext(ctx, `
		SELECT contiguous_prefix_seq
		FROM detection_status_watermarks
		WHERE device_id = ? AND stream_generation_id = ?
	`, deviceID, streamGenID).Scan(&oldW); err != nil {
		return fmt.Errorf("load watermark for advance: %w", err)
	}

	gaps := make([]struct{ start, end int64 }, 0)
	gapRows, err := tx.QueryContext(ctx, `
		SELECT seq_start, seq_end FROM detection_sequence_gaps
		WHERE device_id = ? AND stream_generation_id = ? AND seq_end > ?
		ORDER BY seq_start ASC
	`, deviceID, streamGenID, oldW)
	if err != nil {
		return err
	}
	for gapRows.Next() {
		var g struct{ start, end int64 }
		if sErr := gapRows.Scan(&g.start, &g.end); sErr != nil {
			gapRows.Close()
			return sErr
		}
		gaps = append(gaps, g)
	}
	gapRows.Close()

	type row struct {
		seq  int64
		disp string
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT seq_no, disposition FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no > ?
		ORDER BY seq_no ASC
	`, deviceID, streamGenID, oldW)
	if err != nil {
		return err
	}
	var seqRows []row
	for rows.Next() {
		var r row
		if sErr := rows.Scan(&r.seq, &r.disp); sErr != nil {
			rows.Close()
			return sErr
		}
		seqRows = append(seqRows, r)
	}
	rows.Close()

	curW := oldW
	var dScan, dPrune, dNonScan int64
	gapIdx := 0
	for _, r := range seqRows {
		target := curW + 1
		if r.seq != target {
			break
		}
		for gapIdx < len(gaps) && gaps[gapIdx].end < target {
			gapIdx++
		}
		if gapIdx < len(gaps) && gaps[gapIdx].start <= target && target <= gaps[gapIdx].end {
			break
		}
		switch r.disp {
		case storage.SequenceDispositionScanned:
			dScan++
		case storage.SequenceDispositionPrunedUnscanned:
			dPrune++
		case storage.SequenceDispositionNonScannable:
			dNonScan++
		default:
			goto done
		}
		curW = target
	}
done:
	if curW == oldW {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE detection_status_watermarks
		SET contiguous_prefix_seq = ?,
		    scanned_total = scanned_total + ?,
		    pruned_unscanned_total = pruned_unscanned_total + ?,
		    non_scannable_total = non_scannable_total + ?,
		    updated_at = CURRENT_TIMESTAMP
		WHERE device_id = ? AND stream_generation_id = ? AND contiguous_prefix_seq = ?
	`, curW, dScan, dPrune, dNonScan, deviceID, streamGenID, oldW); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM detection_sequence_states
		WHERE device_id = ? AND stream_generation_id = ? AND seq_no > ? AND seq_no <= ?
	`, deviceID, streamGenID, oldW, curW); err != nil {
		return err
	}
	return nil
}

type quotaPrunedCandidate struct {
	eventID     string
	deviceID    string
	streamGenID string
	seqNo       int64
	tenantID    string
	category    string
}

func applyQuotaPrunedDispositionsBatchTx(ctx context.Context, tx *sql.Tx, candidates []quotaPrunedCandidate) error {
	type streamKey struct {
		dev string
		gen string
	}
	touchedStreams := make(map[streamKey]bool)

	for _, c := range candidates {
		if c.deviceID == "" || c.streamGenID == "" || c.seqNo < 1 {
			continue
		}
		if !events.IsLocallyScannableCategory(c.category) {
			continue
		}
		var existingScanStatus string
		scanErr := tx.QueryRowContext(ctx, `
			SELECT scan_status FROM detection_scan_status
			WHERE source_event_id = ? AND (tenant_id = ? OR ? = '')
			LIMIT 1
		`, c.eventID, c.tenantID, c.tenantID).Scan(&existingScanStatus)
		if scanErr == nil && isValidScanStatusValue(existingScanStatus) {
			if _, uErr := tx.ExecContext(ctx, `
				UPDATE detection_sequence_states
				SET disposition = 'SCANNED', scan_status = ?, updated_at = CURRENT_TIMESTAMP
				WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
				  AND source_event_id = ? AND disposition = 'PENDING_SCAN'
			`, existingScanStatus, c.deviceID, c.streamGenID, c.seqNo, c.eventID); uErr != nil {
				return uErr
			}
			touchedStreams[streamKey{dev: c.deviceID, gen: c.streamGenID}] = true
			continue
		} else if scanErr != nil && !errors.Is(scanErr, sql.ErrNoRows) {
			return scanErr
		}
		res, uErr := tx.ExecContext(ctx, `
			UPDATE detection_sequence_states
			SET disposition = 'PRUNED_UNSCANNED', updated_at = CURRENT_TIMESTAMP
			WHERE device_id = ? AND stream_generation_id = ? AND seq_no = ?
			  AND source_event_id = ? AND disposition = 'PENDING_SCAN'
		`, c.deviceID, c.streamGenID, c.seqNo, c.eventID)
		if uErr != nil {
			return uErr
		}
		if aff, _ := res.RowsAffected(); aff > 0 {
			touchedStreams[streamKey{dev: c.deviceID, gen: c.streamGenID}] = true
		}
	}

	keys := make([]streamKey, 0, len(touchedStreams))
	for k := range touchedStreams {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].dev != keys[j].dev {
			return keys[i].dev < keys[j].dev
		}
		return keys[i].gen < keys[j].gen
	})
	for _, k := range keys {
		if err := advanceWatermarkContiguousTx(ctx, tx, k.dev, k.gen); err != nil {
			return err
		}
	}
	return nil
}

func sumSHA256Hex(raw []byte) string {
	s := sha256.Sum256(raw)
	return hex.EncodeToString(s[:])
}
