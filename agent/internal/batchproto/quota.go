package batchproto

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"redcyberfox/agent/internal/health"
	"redcyberfox/agent/internal/storage"
)

type quotaFootprint struct {
	dbBytes       int64
	walBytes      int64
	shmBytes      int64
	physicalTotal int64
	pageCount     int64
	pageSize      int64
	freelistCount int64
	freelistBytes int64
	logicalUsed   int64
	autoVacuum    int64
}

type quotaCandidate struct {
	ItemKey        string
	TenantID       string
	Source         string
	Severity       string
	EstimatedBytes int64
}

type quotaPruneCandidate struct {
	eventID     string
	deviceID    string
	streamGenID string
	seqNo       int64
	severity    string
	payload     string
}

func (p *ProtoStore) dispatchSignals(sigs []health.Signal) {
	if len(sigs) == 0 {
		return
	}
	p.metrics.addHealthSignals(uint64(len(sigs)))
	notifier := p.cfg.HealthNotifier
	if notifier == nil {
		return
	}
	for i := range sigs {
		sigCopy := sigs[i]
		_ = notifier.Notify(&sigCopy)
	}
}

func (p *ProtoStore) measureFootprint(ctx context.Context) (quotaFootprint, error) {
	dbB, walB, shmB := statSQLiteTriad(p.dbPath)
	physTotal := dbB + walB + shmB

	var pageCount, pageSize, freelistCount, autoVac int64
	if err := p.rawDB.QueryRowContext(ctx, `PRAGMA page_count;`).Scan(&pageCount); err != nil {
		return quotaFootprint{}, err
	}
	if err := p.rawDB.QueryRowContext(ctx, `PRAGMA page_size;`).Scan(&pageSize); err != nil {
		return quotaFootprint{}, err
	}
	if err := p.rawDB.QueryRowContext(ctx, `PRAGMA freelist_count;`).Scan(&freelistCount); err != nil {
		return quotaFootprint{}, err
	}
	if err := p.rawDB.QueryRowContext(ctx, `PRAGMA auto_vacuum;`).Scan(&autoVac); err != nil {
		return quotaFootprint{}, err
	}
	activePages := pageCount - freelistCount
	if activePages < 0 {
		activePages = 0
	}
	return quotaFootprint{
		dbBytes:       dbB,
		walBytes:      walB,
		shmBytes:      shmB,
		physicalTotal: physTotal,
		pageCount:     pageCount,
		pageSize:      pageSize,
		freelistCount: freelistCount,
		freelistBytes: freelistCount * pageSize,
		logicalUsed:   activePages*pageSize + walB + shmB,
		autoVacuum:    autoVac,
	}, nil
}

func (p *ProtoStore) compactDB(ctx context.Context) (quotaFootprint, int, error) {
	fp, err := p.measureFootprint(ctx)
	if err != nil {
		return fp, 0, err
	}
	if fp.autoVacuum == 2 && fp.freelistCount > 0 {
		_, _ = p.rawDB.ExecContext(ctx, `PRAGMA incremental_vacuum;`)
	}
	var ckptBusy, logFrames, ckptFrames int
	if err := p.rawDB.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&ckptBusy, &logFrames, &ckptFrames); err != nil {
		return fp, 0, fmt.Errorf("wal_checkpoint(TRUNCATE) failed: %w", err)
	}
	fp, err = p.measureFootprint(ctx)
	return fp, ckptBusy, err
}

func (p *ProtoStore) setEmergencyState(ctx context.Context) error {
	if _, err := p.rawDB.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'EMERGENCY', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`); err != nil {
		return fmt.Errorf("failed to update emergency state: %w", err)
	}
	return nil
}

func (p *ProtoStore) setOKState(ctx context.Context) error {
	if _, err := p.rawDB.ExecContext(ctx, `UPDATE agent_state SET storage_pressure_state = 'OK' WHERE id = 1 AND storage_pressure_state != 'OK'`); err != nil {
		return fmt.Errorf("failed to update OK state: %w", err)
	}
	return nil
}

// enforceQuotaAdmissions replicates production SQLiteStorage.enforceQuotaLocked preflight, non-destructive compaction,
// bounded priority pruning, STORAGE_EMERGENCY rejection + loss accounting, and CRITICAL/FATAL emergency bypass.
// Returns rejectedErrors keyed by candidate index plus any CRITICAL bypass count/signals to dispatch outside locks.
func (p *ProtoStore) enforceQuotaAdmissions(
	ctx context.Context,
	candidates []quotaCandidate,
	forceCheck bool,
) (rejectedByIdx map[int]error, criticalBypassCount uint64, signals []health.Signal, err error) {
	if len(candidates) == 0 || p.cfg.QuotaBytes <= 0 {
		return nil, 0, nil, nil
	}

	var totalEst int64
	opWeight := len(candidates)
	for _, c := range candidates {
		est := c.EstimatedBytes
		if est <= 0 {
			est = 1024
		}
		totalEst += est
	}

	p.quotaMu.Lock()
	defer p.quotaMu.Unlock()

	p.opsSinceQuotaCheck += opWeight
	triadDB, triadWAL, triadSHM := statSQLiteTriad(p.dbPath)
	physicalEst := triadDB + triadWAL + triadSHM

	shouldCheck := forceCheck ||
		p.opsSinceQuotaCheck >= p.cfg.QuotaCheckEveryOps ||
		p.cfg.QuotaBytes <= 10*1024*1024 ||
		physicalEst+totalEst >= (p.cfg.QuotaBytes*85)/100 ||
		p.lastPressureDegraded

	if !shouldCheck {
		return nil, 0, nil, nil
	}
	p.opsSinceQuotaCheck = 0
	p.metrics.incQuotaCheck()

	fp, fErr := p.measureFootprint(ctx)
	if fErr != nil {
		return nil, 0, signals, fmt.Errorf("%w: measure storage footprint: %w", storage.ErrStoreFailedBeforeCommit, fErr)
	}

	var prevPressure sql.NullString
	_ = p.rawDB.QueryRowContext(ctx, `SELECT storage_pressure_state FROM agent_state WHERE id = 1`).Scan(&prevPressure)
	wasDegraded := prevPressure.String == "PRUNING" || prevPressure.String == "EMERGENCY"
	p.lastPressureDegraded = wasDegraded

	targetBytes := int64(float64(p.cfg.QuotaBytes) * 0.9)

	// Fast path: physical + batch estimate strictly under quota.
	if fp.physicalTotal+totalEst < p.cfg.QuotaBytes {
		if wasDegraded && fp.physicalTotal+totalEst < targetBytes {
			if uErr := p.setOKState(ctx); uErr != nil {
				return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, uErr)
			}
			p.lastPressureDegraded = false
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage footprint within quota (%d < %d bytes)", fp.physicalTotal, p.cfg.QuotaBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    p.cfg.QuotaBytes,
				},
			})
		}
		return nil, 0, signals, nil
	}

	// Reusable internal freelist fast path.
	walMargin := int64(8) * fp.pageSize
	if fp.physicalTotal+walMargin < p.cfg.QuotaBytes &&
		fp.logicalUsed+totalEst < p.cfg.QuotaBytes &&
		fp.freelistBytes >= totalEst+4*fp.pageSize {
		if wasDegraded && fp.physicalTotal+totalEst < targetBytes {
			if uErr := p.setOKState(ctx); uErr != nil {
				return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, uErr)
			}
			p.lastPressureDegraded = false
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage recovered via reusable freelist (%d < %d bytes)", fp.physicalTotal, targetBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    p.cfg.QuotaBytes,
				},
			})
		}
		return nil, 0, signals, nil
	}

	// Phase 1: Non-destructive compaction before any deletion.
	fp, ckptBusy, cErr := p.compactDB(ctx)
	if cErr != nil {
		return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, cErr)
	}
	if fp.physicalTotal+totalEst < p.cfg.QuotaBytes {
		if wasDegraded && fp.physicalTotal+totalEst < targetBytes {
			if uErr := p.setOKState(ctx); uErr != nil {
				return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, uErr)
			}
			p.lastPressureDegraded = false
			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStorageRecovered,
				State:      health.StorageStateRecovered,
				Message:    fmt.Sprintf("storage recovered via non-destructive compaction (physical=%d, quota=%d)", fp.physicalTotal, p.cfg.QuotaBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"physical_bytes": fp.physicalTotal,
					"quota_bytes":    p.cfg.QuotaBytes,
				},
			})
		} else if !wasDegraded {
			_ = p.setOKState(ctx)
		}
		return nil, 0, signals, nil
	}

	if ckptBusy != 0 {
		if sErr := p.setEmergencyState(ctx); sErr != nil {
			return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, sErr)
		}
		p.lastPressureDegraded = true
		return p.resolveEmergencyCandidates(ctx, candidates, fp, ckptBusy, 0, signals)
	}

	// Phase 2: Bounded priority pruning DEBUG -> INFO -> WARNING.
	const (
		pruneBatchSize    = 50
		maxStalledBatches = 3
		maxBatchesPerCall = 250
	)
	bestPhysical := fp.physicalTotal
	stalledBatches := 0
	totalBatches := 0
	var totalPruned int64

	for _, sev := range []string{"DEBUG", "INFO", "WARNING"} {
		for {
			if totalBatches >= maxBatchesPerCall {
				break
			}
			pruned, evLossDelta, evLossTot, relFindings, evSat, pErr := p.pruneQuotaBatchTx(ctx, sev, pruneBatchSize)
			if pErr != nil {
				return nil, 0, signals, fmt.Errorf("%w: quota prune %s: %w", storage.ErrStoreFailedBeforeCommit, sev, pErr)
			}
			if pruned == 0 {
				break
			}
			totalBatches++
			totalPruned += pruned
			p.metrics.addQuotaPruned(uint64(pruned))
			p.lastPressureDegraded = true

			signals = append(signals, health.Signal{
				Type:       health.SignalTypeStoragePruning,
				State:      health.StorageStatePruning,
				Message:    fmt.Sprintf("pruned %d %s events under quota pressure (physical=%d, target=%d)", pruned, sev, fp.physicalTotal, targetBytes),
				OccurredAt: time.Now().UTC(),
				Metadata: map[string]interface{}{
					"pruned_rows":    pruned,
					"severity":       sev,
					"physical_bytes": fp.physicalTotal,
					"target_bytes":   targetBytes,
					"quota_bytes":    p.cfg.QuotaBytes,
				},
			})
			if evLossDelta > 0 {
				signals = append(signals, health.Signal{
					Type:       health.SignalTypeStorageEvidenceLoss,
					State:      health.StorageStateEvidenceLoss,
					Message:    fmt.Sprintf("evidence loss detected during quota pruning (delta=%d, total=%d, affected_findings=%d)", evLossDelta, evLossTot, len(relFindings)),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"evidence_loss_delta": evLossDelta,
						"evidence_loss_total": evLossTot,
						"affected_findings":   relFindings,
					},
				})
			}
			if evSat {
				p.metrics.incCompactedEvidenceRefs()
				signals = append(signals, health.Signal{
					Type:       health.SignalTypeStorageEvidenceRefsSat,
					State:      health.StorageStateEvidenceRefsSat,
					Message:    "finding evidence reference ledger saturated: oldest terminal refs compacted into durable counters",
					OccurredAt: time.Now().UTC(),
					Metadata:   map[string]interface{}{"evidence_refs_saturated": true, "trigger": "quota_pruning"},
				})
			}

			fp, ckptBusy, cErr = p.compactDB(ctx)
			if cErr != nil {
				return nil, 0, signals, fmt.Errorf("%w: compact after prune: %w", storage.ErrStoreFailedBeforeCommit, cErr)
			}
			if ckptBusy != 0 {
				break
			}
			if fp.physicalTotal+totalEst < targetBytes {
				_ = p.setOKState(ctx)
				p.lastPressureDegraded = false
				signals = append(signals, health.Signal{
					Type:       health.SignalTypeStorageRecovered,
					State:      health.StorageStateRecovered,
					Message:    fmt.Sprintf("storage pressure recovered after pruning %d events and compacting to %d bytes", totalPruned, fp.physicalTotal),
					OccurredAt: time.Now().UTC(),
					Metadata: map[string]interface{}{
						"pruned_total":   totalPruned,
						"physical_bytes": fp.physicalTotal,
						"quota_bytes":    p.cfg.QuotaBytes,
					},
				})
				return nil, 0, signals, nil
			}
			if fp.physicalTotal < bestPhysical {
				bestPhysical = fp.physicalTotal
				stalledBatches = 0
			} else {
				stalledBatches++
				if stalledBatches >= maxStalledBatches {
					break
				}
			}
		}
		if ckptBusy != 0 || stalledBatches >= maxStalledBatches || totalBatches >= maxBatchesPerCall {
			break
		}
	}

	fp, fErr = p.measureFootprint(ctx)
	if fErr != nil {
		return nil, 0, signals, fmt.Errorf("%w: re-measure footprint: %w", storage.ErrStoreFailedBeforeCommit, fErr)
	}
	if fp.physicalTotal+totalEst >= p.cfg.QuotaBytes {
		if sErr := p.setEmergencyState(ctx); sErr != nil {
			return nil, 0, signals, fmt.Errorf("%w: %w", storage.ErrStoreFailedBeforeCommit, sErr)
		}
		p.lastPressureDegraded = true
		return p.resolveEmergencyCandidates(ctx, candidates, fp, ckptBusy, totalPruned, signals)
	}
	if totalPruned == 0 {
		_ = p.setOKState(ctx)
		p.lastPressureDegraded = false
	}
	return nil, 0, signals, nil
}

func (p *ProtoStore) resolveEmergencyCandidates(
	ctx context.Context,
	candidates []quotaCandidate,
	fp quotaFootprint,
	ckptBusy int,
	totalPruned int64,
	signals []health.Signal,
) (map[int]error, uint64, []health.Signal, error) {
	rejected := make(map[int]error)
	var critCount uint64
	hasNonCrit := false

	for i, c := range candidates {
		if isCriticalSeverity(c.Severity) {
			critCount++
			continue
		}
		hasNonCrit = true
		rejTotal, recErr := p.recordRejectedBeforeCommit(ctx, c.TenantID, c.Source, c.Severity, c.ItemKey, "storage_emergency")
		p.metrics.addQuotaReject(1)
		rejected[i] = fmt.Errorf("%w: %w: unable to reclaim space below quota %d (physical=%d, ckpt_busy=%d, pruned=%d)",
			storage.ErrStoreFailedBeforeCommit, ErrStorageEmergency, p.cfg.QuotaBytes, fp.physicalTotal, ckptBusy, totalPruned)
		signals = append(signals, health.Signal{
			Type:       health.SignalTypeStorageRejected,
			State:      health.StorageStateRejected,
			Message:    fmt.Sprintf("non-critical item %s (%s/%s) rejected before commit: STORAGE_EMERGENCY", c.ItemKey, c.TenantID, c.Source),
			OccurredAt: time.Now().UTC(),
			Metadata: map[string]interface{}{
				"rejected_before_commit_total": rejTotal,
				"accounting_recorded":          recErr == nil,
				"tenant_id":                    c.TenantID,
				"source":                       c.Source,
				"severity":                     normalizeEventSeverity(c.Severity),
				"event_id":                     c.ItemKey,
			},
		})
	}

	var emergTotal int64
	if critCount > 0 {
		if _, bErr := p.rawDB.ExecContext(ctx, `UPDATE agent_state SET critical_emergency_writes_total = critical_emergency_writes_total + ? WHERE id = 1`, critCount); bErr == nil {
			_ = p.rawDB.QueryRowContext(ctx, `SELECT critical_emergency_writes_total FROM agent_state WHERE id = 1`).Scan(&emergTotal)
		}
		p.metrics.addQuotaCriticalBypass(critCount)
	}

	signals = append(signals, health.Signal{
		Type:       health.SignalTypeStorageEmergency,
		State:      health.StorageStateEmergency,
		Message:    fmt.Sprintf("unable to reclaim space below quota %d (physical=%d, ckpt_busy=%d, pruned=%d)", p.cfg.QuotaBytes, fp.physicalTotal, ckptBusy, totalPruned),
		OccurredAt: time.Now().UTC(),
		Metadata: map[string]interface{}{
			"physical_bytes":                fp.physicalTotal,
			"logical_used":                  fp.logicalUsed,
			"freelist_bytes":                fp.freelistBytes,
			"auto_vacuum":                   fp.autoVacuum,
			"ckpt_busy":                     ckptBusy,
			"pruned_total":                  totalPruned,
			"quota_bytes":                   p.cfg.QuotaBytes,
			"critical_bypass":               critCount > 0,
			"emergency_bypass_writes_total": emergTotal,
		},
	})

	_ = hasNonCrit
	return rejected, critCount, signals, nil
}

func (p *ProtoStore) recordRejectedBeforeCommit(ctx context.Context, tenantID, source, severity, eventID, reason string) (int64, error) {
	canonSev := normalizeEventSeverity(severity)
	cleanEventID := clampRunes(eventID, maxLossEventIDRunes)
	cleanReason := clampRunes(reason, maxLossReasonRunes)
	cleanTenant := clampRunes(tenantID, maxLossTenantIDRunes)
	if cleanTenant == "" {
		cleanTenant = "unknown"
	}
	cleanSource := clampRunes(source, maxLossSourceRunes)
	if cleanSource == "" {
		cleanSource = "unknown"
	}

	tx, err := p.rawDB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	if cleanEventID != "" {
		var already int
		checkErr := tx.QueryRowContext(ctx, `SELECT 1 FROM telemetry_rejected_events WHERE event_id = ?`, cleanEventID).Scan(&already)
		if checkErr == nil {
			var curTotal int64
			_ = tx.QueryRowContext(ctx, `SELECT rejected_before_commit_total FROM agent_state WHERE id = 1`).Scan(&curTotal)
			return curTotal, nil
		}
		if !errors.Is(checkErr, sql.ErrNoRows) {
			return 0, checkErr
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO telemetry_rejected_events (event_id, device_id, tenant_id, source, severity, loss_reason, recorded_at)
			VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		`, cleanEventID, p.deviceID, cleanTenant, cleanSource, canonSev, cleanReason); err != nil {
			return 0, err
		}

		var dedupCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_rejected_events`).Scan(&dedupCount); err == nil && dedupCount > maxRecentRejectedDedup {
			evictN := dedupCount - maxRecentRejectedDedup
			if res, dErr := tx.ExecContext(ctx, `
				DELETE FROM telemetry_rejected_events
				WHERE dedup_seq IN (SELECT dedup_seq FROM telemetry_rejected_events ORDER BY dedup_seq ASC LIMIT ?)
			`, evictN); dErr == nil {
				if actual, _ := res.RowsAffected(); actual > 0 {
					_, _ = tx.ExecContext(ctx, `UPDATE agent_state SET rejected_dedup_evicted_total = rejected_dedup_evicted_total + ? WHERE id = 1`, actual)
				}
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE agent_state SET rejected_before_commit_total = rejected_before_commit_total + 1 WHERE id = 1`); err != nil {
		return 0, err
	}

	if err := recordSingleLossRangeTx(ctx, tx, p.deviceID, cleanTenant, cleanSource, storage.LossKindRejectedBeforeCommit, canonSev, 0, 0, 1, cleanEventID, cleanReason, nil); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	var rejTotal int64
	_ = p.rawDB.QueryRowContext(ctx, `SELECT rejected_before_commit_total FROM agent_state WHERE id = 1`).Scan(&rejTotal)
	return rejTotal, nil
}

func (p *ProtoStore) pruneQuotaBatchTx(ctx context.Context, sev string, batchSize int) (rows int64, evidenceLossDelta int64, evidenceLossTotal int64, affectedFindingIDs []string, evRefsSat bool, err error) {
	tx, err := p.rawDB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return 0, 0, 0, nil, false, err
	}
	defer tx.Rollback()

	candRows, err := tx.QueryContext(ctx, `
		SELECT event_id, device_id, COALESCE(stream_generation_id, ''), seq_no, severity, payload
		FROM events
		WHERE severity = ? AND state = 'PENDING'
		ORDER BY seq_no ASC
		LIMIT ?
	`, sev, batchSize)
	if err != nil {
		return 0, 0, 0, nil, false, err
	}
	var candidates []quotaPruneCandidate
	for candRows.Next() {
		var c quotaPruneCandidate
		if sErr := candRows.Scan(&c.eventID, &c.deviceID, &c.streamGenID, &c.seqNo, &c.severity, &c.payload); sErr != nil {
			candRows.Close()
			return 0, 0, 0, nil, false, sErr
		}
		candidates = append(candidates, c)
	}
	candRows.Close()
	if len(candidates) == 0 {
		return 0, 0, 0, nil, false, nil
	}

	rows = int64(len(candidates))
	placeholders := strings.Repeat("?,", len(candidates))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]interface{}, 0, len(candidates))
	for _, c := range candidates {
		args = append(args, c.eventID)
	}

	activeRefsBySource := make(map[string][]struct{ tenantID, findingID string })
	refRows, refErr := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT source_event_id, tenant_id, finding_event_id
		FROM finding_evidence_refs
		WHERE evidence_state = 'ACTIVE' AND source_event_id IN (%s)
		ORDER BY finding_event_id ASC
	`, placeholders), args...)
	if refErr != nil {
		return 0, 0, 0, nil, false, refErr
	}
	for refRows.Next() {
		var srcID, tID, fID string
		if sErr := refRows.Scan(&srcID, &tID, &fID); sErr != nil {
			refRows.Close()
			return 0, 0, 0, nil, false, sErr
		}
		activeRefsBySource[srcID] = append(activeRefsBySource[srcID], struct{ tenantID, findingID string }{tID, fID})
	}
	refRows.Close()

	prunedSeq := make([]quotaPrunedCandidate, 0, len(candidates))
	for _, c := range candidates {
		parsedTenant, parsedSource, parsedCat, _ := parsePayloadMeta(c.payload)
		prunedSeq = append(prunedSeq, quotaPrunedCandidate{
			eventID:     c.eventID,
			deviceID:    c.deviceID,
			streamGenID: c.streamGenID,
			seqNo:       c.seqNo,
			tenantID:    parsedTenant,
			category:    parsedCat,
		})
		var refFindings []string
		for _, ar := range activeRefsBySource[c.eventID] {
			if parsedTenant == "" || ar.tenantID == "" || ar.tenantID == parsedTenant {
				refFindings = append(refFindings, ar.findingID)
			}
		}
		lossKind := storage.LossKindQuotaPruned
		lossReason := "quota_pruning_fifo"
		var related []string
		if len(refFindings) > 0 {
			lossKind = storage.LossKindQuotaPrunedEvidence
			lossReason = "QUOTA_PRUNED_FINDING_EVIDENCE"
			for _, f := range refFindings {
				if len(related) < maxRelatedFindingIDs {
					related = append(related, f)
				}
				if len(affectedFindingIDs) < maxRelatedFindingIDs {
					affectedFindingIDs = append(affectedFindingIDs, f)
				}
			}
			evidenceLossDelta++
			if _, uErr := tx.ExecContext(ctx, `
				UPDATE finding_evidence_refs
				SET evidence_state = 'PRUNED_UNEXPORTED', loss_reason = 'QUOTA_PRUNED_FINDING_EVIDENCE', updated_at = CURRENT_TIMESTAMP
				WHERE source_event_id = ? AND evidence_state = 'ACTIVE' AND (tenant_id = ? OR ? = '')
			`, c.eventID, parsedTenant, parsedTenant); uErr != nil {
				return 0, 0, 0, nil, false, uErr
			}
		}
		if parsedCat == "detection/finding" {
			lossKind = storage.LossKindQuotaPrunedFinding
			lossReason = "QUOTA_PRUNED_FINDING"
			if len(related) < maxRelatedFindingIDs {
				related = append(related, c.eventID)
			}
			if len(affectedFindingIDs) < maxRelatedFindingIDs {
				affectedFindingIDs = append(affectedFindingIDs, c.eventID)
			}
			if len(refFindings) == 0 {
				evidenceLossDelta++
			}
			if _, uErr := tx.ExecContext(ctx, `
				UPDATE finding_evidence_refs
				SET evidence_state = 'FINDING_PRUNED', loss_reason = 'QUOTA_PRUNED_FINDING', updated_at = CURRENT_TIMESTAMP
				WHERE finding_event_id = ? AND (tenant_id = ? OR ? = '')
			`, c.eventID, parsedTenant, parsedTenant); uErr != nil {
				return 0, 0, 0, nil, false, uErr
			}
		}
		if rErr := recordSingleLossRangeTx(ctx, tx, c.deviceID, parsedTenant, parsedSource, lossKind, c.severity, c.seqNo, c.seqNo, 1, c.eventID, lossReason, related); rErr != nil {
			return 0, 0, 0, nil, false, rErr
		}
	}

	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM events WHERE event_id IN (%s)`, placeholders), args...); err != nil {
		return 0, 0, 0, nil, false, err
	}
	if err := applyQuotaPrunedDispositionsBatchTx(ctx, tx, prunedSeq); err != nil {
		return 0, 0, 0, nil, false, err
	}
	evRefsSat, err = compactEvidenceRefsBatchTx(ctx, tx)
	if err != nil {
		return 0, 0, 0, nil, false, err
	}

	var colQuery string
	switch sev {
	case "WARNING":
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_warning = dropped_warning + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_warning = dropped_warning + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	case "INFO":
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_info = dropped_info + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_info = dropped_info + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	default:
		if evidenceLossDelta > 0 {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_debug = dropped_debug + ?, evidence_loss_total = evidence_loss_total + ?, last_evidence_loss_at = CURRENT_TIMESTAMP, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		} else {
			colQuery = `UPDATE agent_state SET dropped_total = dropped_total + ?, dropped_debug = dropped_debug + ?, storage_pressure_state = 'PRUNING', last_pressure_at = CURRENT_TIMESTAMP WHERE id = 1`
		}
	}
	if evidenceLossDelta > 0 {
		_, err = tx.ExecContext(ctx, colQuery, rows, rows, evidenceLossDelta)
	} else {
		_, err = tx.ExecContext(ctx, colQuery, rows, rows)
	}
	if err != nil {
		return 0, 0, 0, nil, false, err
	}
	_ = tx.QueryRowContext(ctx, `SELECT evidence_loss_total FROM agent_state WHERE id = 1`).Scan(&evidenceLossTotal)

	if err := tx.Commit(); err != nil {
		return 0, 0, 0, nil, false, err
	}
	log.Printf("Batchproto disk pressure: pruned %d %s events (physical=%d)", rows, sev, 0)
	return rows, evidenceLossDelta, evidenceLossTotal, affectedFindingIDs, evRefsSat, nil
}

func recordSingleLossRangeTx(
	ctx context.Context,
	tx *sql.Tx,
	deviceID, tenantID, source, lossKind, severity string,
	seqStart, seqEnd, eventCount int64,
	lastEventID, lossReason string,
	relatedFindingIDs []string,
) error {
	if deviceID == "" {
		return errors.New("device_id required for loss range")
	}
	cleanTenant := clampRunes(tenantID, maxLossTenantIDRunes)
	cleanSource := clampRunes(source, maxLossSourceRunes)
	cleanReason := clampRunes(lossReason, maxLossReasonRunes)
	cleanEvID := clampRunes(lastEventID, maxLossEventIDRunes)
	canonSev := normalizeEventSeverity(severity)
	if seqStart < 0 {
		seqStart = 0
	}
	if seqEnd < seqStart {
		seqEnd = seqStart
	}

	var rangeID, prevStart, prevEnd int64
	var prevFindJSON string
	qErr := tx.QueryRowContext(ctx, `
		SELECT range_id, seq_start, seq_end, related_finding_ids
		FROM telemetry_loss_ranges
		WHERE device_id = ? AND tenant_id = ? AND source = ? AND loss_kind = ? AND severity = ? AND loss_reason = ?
		ORDER BY range_id DESC
		LIMIT 1
	`, deviceID, cleanTenant, cleanSource, lossKind, canonSev, cleanReason).Scan(&rangeID, &prevStart, &prevEnd, &prevFindJSON)

	coalesce := qErr == nil && ((seqStart == 0 && prevStart == 0 && prevEnd == 0) || (seqStart > 0 && prevEnd > 0 && seqStart == prevEnd+1))
	if coalesce {
		newEnd := prevEnd
		if seqEnd > newEnd {
			newEnd = seqEnd
		}
		var prevFindings []string
		_ = json.Unmarshal([]byte(prevFindJSON), &prevFindings)
		for _, fid := range relatedFindingIDs {
			if len(prevFindings) < maxRelatedFindingIDs {
				prevFindings = append(prevFindings, fid)
			}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE telemetry_loss_ranges
			SET seq_end = ?, event_count = event_count + ?, last_event_id = ?, related_finding_ids = ?, last_occurred_at = CURRENT_TIMESTAMP
			WHERE range_id = ?
		`, newEnd, eventCount, cleanEvID, encodeJSONStringSlice(prevFindings), rangeID); err != nil {
			return err
		}
	} else if qErr == nil || errors.Is(qErr, sql.ErrNoRows) {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO telemetry_loss_ranges (
				device_id, tenant_id, source, loss_kind, severity,
				seq_start, seq_end, event_count, last_event_id, loss_reason,
				related_finding_ids, finding_ids_truncated, saturated_overflow, first_occurred_at, last_occurred_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
		`, deviceID, cleanTenant, cleanSource, lossKind, canonSev, seqStart, seqEnd, eventCount, cleanEvID, cleanReason, encodeJSONStringSlice(relatedFindingIDs)); err != nil {
			return err
		}
	} else {
		return qErr
	}

	var totalRows int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM telemetry_loss_ranges`).Scan(&totalRows); err == nil && totalRows > maxLossRangeRows {
		excess := totalRows - maxLossRangeRows
		_, _ = tx.ExecContext(ctx, `
			DELETE FROM telemetry_loss_ranges
			WHERE range_id IN (SELECT range_id FROM telemetry_loss_ranges ORDER BY range_id ASC LIMIT ?)
		`, excess)
		_, _ = tx.ExecContext(ctx, `UPDATE agent_state SET loss_ledger_saturated = 1 WHERE id = 1`)
	}
	return nil
}
