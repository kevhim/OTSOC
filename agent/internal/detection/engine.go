package detection

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/pkg/events"
)

// DefaultMaxCumulativeScanDuration configures the admission cutoff applied before evaluating
// subsequent rules for an event, measuring accumulated rule execution time only (excluding
// finding creation, validation, and SQLite persistence). It is an admission gate for the next
// rule rather than a hard end-to-end preemption deadline: an already-admitted rule runs to
// completion or scanner abort and may cause total scan time to exceed this threshold.
const DefaultMaxCumulativeScanDuration = 2500 * time.Millisecond

// Rule represents a deterministic local detection rule.
type Rule interface {
	ID() string
	Version() string
	Severity() string
	Confidence() float64
	Reason() string
	AttckEnterprise() []string
	AttckICS() []string
	Evaluate(ev *events.CanonicalEvent) (bool, error)
}

// eventLockKey identifies a specific event belonging to a tenant for evaluation serialization.
type eventLockKey struct {
	tenantID string
	eventID  string
}

// eventLockEntry represents a reference-counted lock entry for an event evaluation.
type eventLockEntry struct {
	mu       sync.Mutex
	refCount int
}

// eventLockRegistry coordinates reference-counted same-event evaluation locks.
type eventLockRegistry struct {
	mu       sync.Mutex
	locks    map[eventLockKey]*eventLockEntry
	notifyCh chan struct{}
}

func newEventLockRegistry() *eventLockRegistry {
	return &eventLockRegistry{
		locks:    make(map[eventLockKey]*eventLockEntry),
		notifyCh: make(chan struct{}),
	}
}

func (r *eventLockRegistry) notifyLocked() {
	if r.notifyCh != nil {
		close(r.notifyCh)
	}
	r.notifyCh = make(chan struct{})
}

// acquire registers interest in the event lock, increments its reference count,
// acquires the entry's mutex, and returns an idempotent unlocker function.
// The entry lock is unlocked before decrementing its reference count, and the entry
// is removed from the registry only when no holders or waiters remain.
func (r *eventLockRegistry) acquire(key eventLockKey) func() {
	r.mu.Lock()
	entry, ok := r.locks[key]
	if !ok {
		entry = &eventLockEntry{}
		r.locks[key] = entry
	}
	entry.refCount++
	r.notifyLocked()
	r.mu.Unlock()

	entry.mu.Lock()

	var once sync.Once
	return func() {
		once.Do(func() {
			entry.mu.Unlock()

			r.mu.Lock()
			entry.refCount--
			if entry.refCount <= 0 {
				if cur, exists := r.locks[key]; exists && cur == entry {
					delete(r.locks, key)
				}
			}
			r.notifyLocked()
			r.mu.Unlock()
		})
	}
}

func (r *eventLockRegistry) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.locks)
}

func (r *eventLockRegistry) refCount(key eventLockKey) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.locks[key]; ok {
		return entry.refCount
	}
	return 0
}

func (r *eventLockRegistry) waitForRefCount(key eventLockKey, expected int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		r.mu.Lock()
		count := 0
		if entry, ok := r.locks[key]; ok {
			count = entry.refCount
		}
		if count == expected {
			r.mu.Unlock()
			return nil
		}

		ch := r.notifyCh
		r.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("timeout waiting for refCount %d for key %+v (current: %d)", expected, key, count)
		}

		select {
		case <-ch:
		case <-time.After(remaining):
			return fmt.Errorf("timeout waiting for refCount %d for key %+v (current: %d)", expected, key, count)
		}
	}
}

// Engine evaluates durable telemetry events against a set of rules.
type Engine struct {
	db                        interfaces.Storage
	rules                     []Rule
	maxCumulativeScanDuration time.Duration
	lockRegistry              *eventLockRegistry
	registryOnce              sync.Once
	experimentalV2Ranges      atomic.Bool
	v2SingleClean             atomic.Uint64
	v2BatchClean              atomic.Uint64
	v2SingleFinding           atomic.Uint64
	v2BatchFinding            atomic.Uint64
	v2SingleError             atomic.Uint64
	v2BatchError              atomic.Uint64
	v2RangeFallback           atomic.Uint64
}

// V2Diagnostics holds diagnostic counts for V2 persistence routing.
type V2Diagnostics struct {
	SingleClean   uint64 `json:"v2_single_clean"`
	BatchClean    uint64 `json:"v2_batch_clean"`
	SingleFinding uint64 `json:"v2_single_finding"`
	BatchFinding  uint64 `json:"v2_batch_finding"`
	SingleError   uint64 `json:"v2_single_error"`
	BatchError    uint64 `json:"v2_batch_error"`
	RangeFallback uint64 `json:"v2_range_fallback"`
}

// V2DiagnosticsSnapshot returns the current V2 persistence routing counters.
func (e *Engine) V2DiagnosticsSnapshot() V2Diagnostics {
	return V2Diagnostics{
		SingleClean:   e.v2SingleClean.Load(),
		BatchClean:    e.v2BatchClean.Load(),
		SingleFinding: e.v2SingleFinding.Load(),
		BatchFinding:  e.v2BatchFinding.Load(),
		SingleError:   e.v2SingleError.Load(),
		BatchError:    e.v2BatchError.Load(),
		RangeFallback: e.v2RangeFallback.Load(),
	}
}

// SetExperimentalV2Ranges enables or disables opt-in Candidate B clean-range persistence.
func (e *Engine) SetExperimentalV2Ranges(enabled bool) {
	e.experimentalV2Ranges.Store(enabled)
}

// NewEngine creates a new deterministic synchronous detection engine.
func NewEngine(db interfaces.Storage, rules []Rule) *Engine {
	return &Engine{
		db:                        db,
		rules:                     rules,
		maxCumulativeScanDuration: DefaultMaxCumulativeScanDuration,
		lockRegistry:              newEventLockRegistry(),
	}
}

func (e *Engine) getRegistry() *eventLockRegistry {
	e.registryOnce.Do(func() {
		if e.lockRegistry == nil {
			e.lockRegistry = newEventLockRegistry()
		}
	})
	return e.lockRegistry
}

// activeLockCount returns the current number of active lock entries in the registry.
func (e *Engine) activeLockCount() int {
	return e.getRegistry().len()
}

// waitForEventRefCount blocks until the registry reference count for the specified tenant
// and event matches expected, or timeout expires. Returns an error on timeout.
func (e *Engine) waitForEventRefCount(tenantID, eventID string, expected int, timeout time.Duration) error {
	key := eventLockKey{tenantID: tenantID, eventID: eventID}
	return e.getRegistry().waitForRefCount(key, expected, timeout)
}

// SetMaxCumulativeScanDuration configures the maximum total scanning time permitted per event.
func (e *Engine) SetMaxCumulativeScanDuration(d time.Duration) {
	e.maxCumulativeScanDuration = d
}

// Evaluate runs all loaded rules against the event, persists any findings, records
// a durable terminal ScanResult, and returns the complete typed accounting.
// Same-event concurrency contract: Direct calls for the same (tenantID, eventID) are
// serialized via an internal per-event mutex gate to prevent concurrent map mutation on
// ev.Metadata, synchronize artifact cache lifecycle, and ensure atomic SQLite upsert ordering.
func (e *Engine) Evaluate(ctx context.Context, ev *events.CanonicalEvent) (finalRes *ScanResult) {
	if ev == nil {
		return &ScanResult{
			Status: StatusFailed,
			Errors: []string{"evaluation requested on nil event"},
		}
	}

	// Do not evaluate findings or scan status events against rules to prevent loops.
	if !events.IsLocallyScannableCategory(ev.Category) {
		return nil
	}

	// Serialize concurrent evaluations for the exact same event instance
	lockKey := eventLockKey{tenantID: ev.TenantID, eventID: ev.EventID}
	unlock := e.getRegistry().acquire(lockKey)
	defer unlock()

	// Ensure event-scoped artifact cache is immediately evicted when evaluation completes
	defer ClearArtifactCache(ev.TenantID, ev.EventID)

	startTime := time.Now()
	res := &ScanResult{
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         len(e.rules),
		PartialReasons:     make([]string, 0),
		Errors:             make([]string, 0),
	}

	var cumulativeDuration time.Duration
	var budgetExceeded bool
	var rulesEvaluated int
	var rulesSkipped int
	var rulesTimedOut int
	var findingsGenerated int

	// Panic isolation guarantee with deterministic FAILED outcome
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Detection Engine] Recovered from panic during Evaluate loop (event: %s): %v", ev.EventID, r)
			if res == nil {
				res = &ScanResult{
					SourceEventID:      ev.EventID,
					TenantID:           ev.TenantID,
					DeviceID:           ev.DeviceID,
					StreamGenerationID: ev.StreamGenerationID,
					SeqNo:              ev.SeqNo,
					TotalRules:         len(e.rules),
					PartialReasons:     make([]string, 0),
					Errors:             make([]string, 0),
				}
			}
			res.Status = StatusFailed
			res.Errors = append(res.Errors, fmt.Sprintf("panic in evaluate loop: %v", r))
			res.RulesEvaluated = rulesEvaluated
			res.RulesSkipped = len(e.rules) - rulesEvaluated
			res.RulesTimedOut = rulesTimedOut
			res.FindingsCount = findingsGenerated
			res.ScanDuration = time.Since(startTime)

			if rulesTimedOut > 0 && !containsString(res.PartialReasons, PartialReasonRuleTimeout) {
				res.PartialReasons = append(res.PartialReasons, PartialReasonRuleTimeout)
			}
			if budgetExceeded && !containsString(res.PartialReasons, PartialReasonBudgetExceeded) {
				res.PartialReasons = append(res.PartialReasons, PartialReasonBudgetExceeded)
			}

			if ev.Metadata != nil {
				ev.Metadata["detection_status"] = string(StatusFailed)
			}

			if err := e.persistScanStatus(ctx, res); err != nil {
				log.Printf("[Detection Engine] Explicit scan status persistence error on panic recovery (event: %s): %v", ev.EventID, err)
				res.Errors = append(res.Errors, fmt.Sprintf("failed to persist failure scan status on panic recovery: %v", err))
			}

			finalRes = res
		}
	}()

	for idx, rule := range e.rules {
		if e.maxCumulativeScanDuration > 0 && cumulativeDuration >= e.maxCumulativeScanDuration {
			budgetExceeded = true
			rulesSkipped = len(e.rules) - idx
			log.Printf("[Detection Engine] Cumulative rule admission budget reached (%v >= %v) for event %s; skipping remaining %d rules",
				cumulativeDuration, e.maxCumulativeScanDuration, ev.EventID, rulesSkipped)
			break
		}

		// A rule is counted as attempted once admitted past the budget gate and invoked.
		// Incrementing here ensures RulesEvaluated + RulesSkipped == TotalRules even if
		// an unexpected panic unwinds evaluateRuleSafeWithStatus into outer recovery.
		rulesEvaluated++
		matched, evalDuration, timedOut, evalErr, storeErr := e.evaluateRuleSafeWithStatus(ctx, ev, rule)
		cumulativeDuration += evalDuration

		if timedOut {
			rulesTimedOut++
		}
		if evalErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("rule %s evaluation error: %v", safeRuleID(rule), evalErr))
		}
		if storeErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: %v", safeRuleID(rule), storeErr))
		}
		if matched && storeErr == nil {
			findingsGenerated++
		}
	}

	// Record partial reasons preserving multiple causes (both timeout and budget)
	if rulesTimedOut > 0 {
		res.PartialReasons = append(res.PartialReasons, PartialReasonRuleTimeout)
	}
	if budgetExceeded {
		res.PartialReasons = append(res.PartialReasons, PartialReasonBudgetExceeded)
	}

	// Determine terminal status
	if len(res.Errors) > 0 {
		res.Status = StatusFailed
	} else if budgetExceeded {
		res.Status = StatusPartialBudgetExceeded
	} else if rulesTimedOut > 0 {
		res.Status = StatusPartialRuleTimeout
	} else if findingsGenerated > 0 {
		res.Status = StatusCompleteWithFindings
	} else {
		res.Status = StatusCompleteNoFindings
	}

	res.RulesEvaluated = rulesEvaluated
	res.RulesSkipped = rulesSkipped
	res.RulesTimedOut = rulesTimedOut
	res.FindingsCount = findingsGenerated
	res.ScanDuration = time.Since(startTime)

	if ev.Metadata != nil {
		ev.Metadata["detection_status"] = string(res.Status)
	}

	if err := e.persistScanStatus(ctx, res); err != nil {
		log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ev.EventID, err)
		res.Errors = append(res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
		res.Status = StatusFailed
		if ev.Metadata != nil {
			ev.Metadata["detection_status"] = string(StatusFailed)
		}
	}

	finalRes = res
	return res
}

type writerEnabledChecker interface {
	WriterEnabled() bool
}

type batchEventStore interface {
	StoreBatch(ctx context.Context, eventsList []*events.CanonicalEvent) ([]error, error)
}

type batchScanStatusStore interface {
	StoreScanStatusBatch(ctx context.Context, records []*interfaces.ScanStatusRecord) ([]error, error)
}

type coordinatedDetectionBatchStore interface {
	StoreDetectionBatch(ctx context.Context, findings []*events.CanonicalEvent, findingToStatusIdx []int, records []*interfaces.ScanStatusRecord) ([]error, []error, error)
}

var errSkippedStatusFromStorage = errors.New("scan status skipped due to sibling finding persistence failure")

// EvaluateBatch evaluates a micro-batch of committed events and, when backed by an enabled
// SQLiteGroupWriter, persists derived findings and terminal scan statuses via StoreBatch and
// StoreScanStatusBatch so detection persistence coalesces instead of serializing 15ms lingers.
func (e *Engine) EvaluateBatch(ctx context.Context, evs []*events.CanonicalEvent) []*ScanResult {
	if len(evs) == 0 {
		return nil
	}
	ctrl, hasCtrl := e.db.(writerEnabledChecker)
	bStore, hasBatchEv := e.db.(batchEventStore)
	sStore, hasBatchSt := e.db.(batchScanStatusStore)
	if len(evs) == 1 || !hasCtrl || !ctrl.WriterEnabled() || !hasBatchEv || !hasBatchSt {
		out := make([]*ScanResult, len(evs))
		for i, ev := range evs {
			out[i] = e.Evaluate(ctx, ev)
		}
		return out
	}

	type pendingFinding struct {
		resultIdx int
		ruleID    string
		finding   *events.CanonicalEvent
	}
	type evaluatedEntry struct {
		idx int
		ev  *events.CanonicalEvent
		res *ScanResult
	}

	out := make([]*ScanResult, len(evs))
	var entries []evaluatedEntry
	var findings []pendingFinding

	for idx, ev := range evs {
		if ev == nil {
			out[idx] = &ScanResult{
				Status: StatusFailed,
				Errors: []string{"evaluation requested on nil event"},
			}
			continue
		}
		if !events.IsLocallyScannableCategory(ev.Category) {
			continue
		}

		res, evFindings := e.evaluateRulesOnly(ev)
		out[idx] = res
		entries = append(entries, evaluatedEntry{idx: idx, ev: ev, res: res})
		for _, pf := range evFindings {
			findings = append(findings, pendingFinding{
				resultIdx: idx,
				ruleID:    pf.ruleID,
				finding:   pf.finding,
			})
		}
	}

	if len(entries) == 0 && len(findings) == 0 {
		return out
	}

	coordStore, hasCoordStore := e.db.(coordinatedDetectionBatchStore)
	if hasCoordStore && len(findings) > 0 && len(entries) > 0 {
		entryIdxByResultIdx := make(map[int]int, len(entries))
		for k, ent := range entries {
			entryIdxByResultIdx[ent.idx] = k
		}

		evBatch := make([]*events.CanonicalEvent, len(findings))
		findingToStatusIdx := make([]int, len(findings))
		for i, pf := range findings {
			evBatch[i] = pf.finding
			if sIdx, ok := entryIdxByResultIdx[pf.resultIdx]; ok {
				findingToStatusIdx[i] = sIdx
			} else {
				findingToStatusIdx[i] = -1
			}
		}

		statusRecs := make([]*interfaces.ScanStatusRecord, len(entries))
		for i, ent := range entries {
			if ent.ev.Metadata != nil {
				ent.ev.Metadata["detection_status"] = string(ent.res.Status)
			}
			statusRecs[i] = scanStatusRecordFromResult(ent.res)
		}

		var fErrs, stErrs []error
		var batchErr error
		if e.experimentalV2Ranges.Load() {
			var cleanIdx []int
			var filteredRecs []*interfaces.ScanStatusRecord
			origToFiltered := make(map[int]int, len(statusRecs))
			for idx, rec := range statusRecs {
				if rec != nil && rec.FindingsCount == 0 && len(rec.Errors) == 0 {
					cleanIdx = append(cleanIdx, idx)
					e.v2BatchClean.Add(1)
				} else {
					if rec != nil && len(rec.Errors) > 0 {
						e.v2BatchError.Add(1)
					} else if rec != nil && rec.FindingsCount > 0 {
						e.v2BatchFinding.Add(1)
					}
					origToFiltered[idx] = len(filteredRecs)
					filteredRecs = append(filteredRecs, rec)
				}
			}
			remappedIdx := make([]int, len(findingToStatusIdx))
			for k, origIdx := range findingToStatusIdx {
				if ni, ok := origToFiltered[origIdx]; ok {
					remappedIdx[k] = ni
				} else {
					remappedIdx[k] = -1
				}
			}
			fErrs, stErrs, batchErr = coordStore.StoreDetectionBatch(ctx, evBatch, remappedIdx, filteredRecs)
			if batchErr == nil {
				if rs, ok := e.db.(interface {
					StoreScanRange(context.Context, string, string, string, uint64, uint64) error
				}); ok {
					cleanEvs := make([]*events.CanonicalEvent, len(cleanIdx))
					for i, idx := range cleanIdx {
						cleanEvs[i] = entries[idx].ev
					}
					for _, r := range coalesceCleanRanges(cleanEvs) {
						if err := rs.StoreScanRange(ctx, r.tenantID, r.deviceID, r.genID, r.startSeq, r.endSeq); err != nil {
							e.v2RangeFallback.Add(1)
						}
					}
				}
			}
		} else {
			fErrs, stErrs, batchErr = coordStore.StoreDetectionBatch(ctx, evBatch, findingToStatusIdx, statusRecs)
		}
		if batchErr != nil {
			for _, pf := range findings {
				log.Printf("[Detection Engine] Explicit persistence error (rule: %s, event: %s): failed to store finding: %v",
					pf.ruleID, pf.finding.EventID, batchErr)
				res := out[pf.resultIdx]
				res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: failed to store finding: %v", pf.ruleID, batchErr))
				if res.FindingsCount > 0 {
					res.FindingsCount--
				}
				res.Status = StatusFailed
			}
			for i, ent := range entries {
				if ent.ev.Metadata != nil {
					ent.ev.Metadata["detection_status"] = string(ent.res.Status)
				}
				statusRecs[i] = scanStatusRecordFromResult(ent.res)
			}
			fbErrs, fbBatchErr := sStore.StoreScanStatusBatch(ctx, statusRecs)
			for i, ent := range entries {
				var err error
				if fbBatchErr != nil {
					err = fbBatchErr
				} else if i < len(fbErrs) {
					err = fbErrs[i]
				}
				if err != nil {
					log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ent.ev.EventID, err)
					ent.res.Errors = append(ent.res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
					ent.res.Status = StatusFailed
					if ent.ev.Metadata != nil {
						ent.ev.Metadata["detection_status"] = string(StatusFailed)
					}
				}
			}
			return out
		}

		affectedEntries := make(map[int]bool)
		for i, pf := range findings {
			var err error
			if i < len(fErrs) {
				err = fErrs[i]
			}
			if err != nil {
				log.Printf("[Detection Engine] Explicit persistence error (rule: %s, event: %s): failed to store finding: %v",
					pf.ruleID, pf.finding.EventID, err)
				res := out[pf.resultIdx]
				res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: failed to store finding: %v", pf.ruleID, err))
				if res.FindingsCount > 0 {
					res.FindingsCount--
				}
				res.Status = StatusFailed
				if sIdx, ok := entryIdxByResultIdx[pf.resultIdx]; ok {
					affectedEntries[sIdx] = true
				}
			}
		}

		var retryIdx []int
		var retryRecs []*interfaces.ScanStatusRecord
		for i, ent := range entries {
			if affectedEntries[i] {
				if ent.ev.Metadata != nil {
					ent.ev.Metadata["detection_status"] = string(ent.res.Status)
				}
				retryIdx = append(retryIdx, i)
				retryRecs = append(retryRecs, scanStatusRecordFromResult(ent.res))
				continue
			}
			if i < len(stErrs) && stErrs[i] != nil {
				err := stErrs[i]
				if strings.Contains(err.Error(), errSkippedStatusFromStorage.Error()) || strings.Contains(err.Error(), "unknown sequence") {
					if ent.ev.Metadata != nil {
						ent.ev.Metadata["detection_status"] = string(ent.res.Status)
					}
					retryIdx = append(retryIdx, i)
					retryRecs = append(retryRecs, scanStatusRecordFromResult(ent.res))
					continue
				}
				log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ent.ev.EventID, err)
				ent.res.Errors = append(ent.res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
				ent.res.Status = StatusFailed
				if ent.ev.Metadata != nil {
					ent.ev.Metadata["detection_status"] = string(StatusFailed)
				}
			}
		}
		if len(retryRecs) > 0 {
			rErrs, rBatchErr := sStore.StoreScanStatusBatch(ctx, retryRecs)
			for pos, idx := range retryIdx {
				ent := entries[idx]
				var err error
				if rBatchErr != nil {
					err = rBatchErr
				} else if pos < len(rErrs) {
					err = rErrs[pos]
				}
				if err != nil {
					log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ent.ev.EventID, err)
					ent.res.Errors = append(ent.res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
					ent.res.Status = StatusFailed
					if ent.ev.Metadata != nil {
						ent.ev.Metadata["detection_status"] = string(StatusFailed)
					}
				}
			}
		}
		return out
	}

	if len(findings) > 0 {
		evBatch := make([]*events.CanonicalEvent, len(findings))
		for i, pf := range findings {
			evBatch[i] = pf.finding
		}
		fErrs, fBatchErr := bStore.StoreBatch(ctx, evBatch)
		for i, pf := range findings {
			var err error
			if fBatchErr != nil {
				err = fBatchErr
			} else if i < len(fErrs) {
				err = fErrs[i]
			}
			if err != nil {
				log.Printf("[Detection Engine] Explicit persistence error (rule: %s, event: %s): failed to store finding: %v",
					pf.ruleID, pf.finding.EventID, err)
				res := out[pf.resultIdx]
				res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: failed to store finding: %v", pf.ruleID, err))
				if res.FindingsCount > 0 {
					res.FindingsCount--
				}
				res.Status = StatusFailed
			}
		}
	}

	if len(entries) == 0 {
		return out
	}

	statusRecs := make([]*interfaces.ScanStatusRecord, len(entries))
	for i, ent := range entries {
		if ent.ev.Metadata != nil {
			ent.ev.Metadata["detection_status"] = string(ent.res.Status)
		}
		statusRecs[i] = scanStatusRecordFromResult(ent.res)
	}

	if e.experimentalV2Ranges.Load() {
		var cleanIdx []int
		var filteredRecs []*interfaces.ScanStatusRecord
		var filteredIdx []int
		for i := range entries {
			rec := statusRecs[i]
			if rec != nil && rec.FindingsCount == 0 && len(rec.Errors) == 0 {
				cleanIdx = append(cleanIdx, i)
				e.v2BatchClean.Add(1)
			} else {
				if rec != nil && len(rec.Errors) > 0 {
					e.v2BatchError.Add(1)
				} else if rec != nil && rec.FindingsCount > 0 {
					e.v2BatchFinding.Add(1)
				}
				filteredRecs = append(filteredRecs, rec)
				filteredIdx = append(filteredIdx, i)
			}
		}
		if len(filteredRecs) > 0 {
			stErrs, stBatchErr := sStore.StoreScanStatusBatch(ctx, filteredRecs)
			for k, origI := range filteredIdx {
				ent := entries[origI]
				var err error
				if stBatchErr != nil {
					err = stBatchErr
				} else if k < len(stErrs) {
					err = stErrs[k]
				}
				if err != nil {
					log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ent.ev.EventID, err)
					ent.res.Errors = append(ent.res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
					ent.res.Status = StatusFailed
					if ent.ev.Metadata != nil {
						ent.ev.Metadata["detection_status"] = string(StatusFailed)
					}
				}
			}
		}
		if len(cleanIdx) > 0 {
			if rs, ok := e.db.(interface {
				StoreScanRange(context.Context, string, string, string, uint64, uint64) error
			}); ok {
				cleanEvs := make([]*events.CanonicalEvent, len(cleanIdx))
				for i, idx := range cleanIdx {
					cleanEvs[i] = entries[idx].ev
				}
				for _, r := range coalesceCleanRanges(cleanEvs) {
					if err := rs.StoreScanRange(ctx, r.tenantID, r.deviceID, r.genID, r.startSeq, r.endSeq); err != nil {
						e.v2RangeFallback.Add(1)
					}
				}
			}
		}
		return out
	}

	stErrs, stBatchErr := sStore.StoreScanStatusBatch(ctx, statusRecs)
	for i, ent := range entries {
		var err error
		if stBatchErr != nil {
			err = stBatchErr
		} else if i < len(stErrs) {
			err = stErrs[i]
		}
		if err != nil {
			log.Printf("[Detection Engine] Explicit scan status persistence error (event: %s): %v", ent.ev.EventID, err)
			ent.res.Errors = append(ent.res.Errors, fmt.Sprintf("failed to persist scan status: %v", err))
			ent.res.Status = StatusFailed
			if ent.ev.Metadata != nil {
				ent.ev.Metadata["detection_status"] = string(StatusFailed)
			}
		}
	}

	return out
}

type pendingEvaluatedFinding struct {
	ruleID  string
	finding *events.CanonicalEvent
}

func (e *Engine) evaluateRulesOnly(ev *events.CanonicalEvent) (finalRes *ScanResult, outFindings []pendingEvaluatedFinding) {
	lockKey := eventLockKey{tenantID: ev.TenantID, eventID: ev.EventID}
	unlock := e.getRegistry().acquire(lockKey)
	defer unlock()
	defer ClearArtifactCache(ev.TenantID, ev.EventID)

	startTime := time.Now()
	res := &ScanResult{
		SourceEventID:      ev.EventID,
		TenantID:           ev.TenantID,
		DeviceID:           ev.DeviceID,
		StreamGenerationID: ev.StreamGenerationID,
		SeqNo:              ev.SeqNo,
		TotalRules:         len(e.rules),
		PartialReasons:     make([]string, 0),
		Errors:             make([]string, 0),
	}

	var cumulativeDuration time.Duration
	var budgetExceeded bool
	var rulesEvaluated int
	var rulesSkipped int
	var rulesTimedOut int
	var findingsGenerated int

	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Detection Engine] Recovered from panic during EvaluateBatch loop (event: %s): %v", ev.EventID, r)
			res.Status = StatusFailed
			res.Errors = append(res.Errors, fmt.Sprintf("panic in evaluate loop: %v", r))
			res.RulesEvaluated = rulesEvaluated
			res.RulesSkipped = len(e.rules) - rulesEvaluated
			res.RulesTimedOut = rulesTimedOut
			res.FindingsCount = findingsGenerated
			res.ScanDuration = time.Since(startTime)
			if rulesTimedOut > 0 && !containsString(res.PartialReasons, PartialReasonRuleTimeout) {
				res.PartialReasons = append(res.PartialReasons, PartialReasonRuleTimeout)
			}
			if budgetExceeded && !containsString(res.PartialReasons, PartialReasonBudgetExceeded) {
				res.PartialReasons = append(res.PartialReasons, PartialReasonBudgetExceeded)
			}
			finalRes = res
			outFindings = nil
		}
	}()

	for idx, rule := range e.rules {
		if e.maxCumulativeScanDuration > 0 && cumulativeDuration >= e.maxCumulativeScanDuration {
			budgetExceeded = true
			rulesSkipped = len(e.rules) - idx
			break
		}
		rulesEvaluated++
		m, evalDur, panicked, err := callRuleSafe(ev, rule)
		cumulativeDuration += evalDur
		if panicked {
			res.Errors = append(res.Errors, fmt.Sprintf("rule %s evaluation error: %v", safeRuleID(rule), err))
			continue
		}
		if err != nil {
			if isTimeoutError(err) {
				rulesTimedOut++
			} else {
				res.Errors = append(res.Errors, fmt.Sprintf("rule %s evaluation error: %v", safeRuleID(rule), err))
			}
			continue
		}
		if !m {
			continue
		}
		finding, cErr := e.createFinding(ev, rule)
		if cErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: failed to create finding: %v", safeRuleID(rule), cErr))
			continue
		}
		if vErr := finding.Validate(); vErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("rule %s finding persistence error: finding validation error: %v", safeRuleID(rule), vErr))
			continue
		}
		findingsGenerated++
		outFindings = append(outFindings, pendingEvaluatedFinding{
			ruleID:  safeRuleID(rule),
			finding: finding,
		})
	}

	if rulesTimedOut > 0 {
		res.PartialReasons = append(res.PartialReasons, PartialReasonRuleTimeout)
	}
	if budgetExceeded {
		res.PartialReasons = append(res.PartialReasons, PartialReasonBudgetExceeded)
	}
	if len(res.Errors) > 0 {
		res.Status = StatusFailed
	} else if budgetExceeded {
		res.Status = StatusPartialBudgetExceeded
	} else if rulesTimedOut > 0 {
		res.Status = StatusPartialRuleTimeout
	} else if findingsGenerated > 0 {
		res.Status = StatusCompleteWithFindings
	} else {
		res.Status = StatusCompleteNoFindings
	}
	res.RulesEvaluated = rulesEvaluated
	res.RulesSkipped = rulesSkipped
	res.RulesTimedOut = rulesTimedOut
	res.FindingsCount = findingsGenerated
	res.ScanDuration = time.Since(startTime)
	finalRes = res
	return finalRes, outFindings
}

func (e *Engine) persistScanStatus(ctx context.Context, res *ScanResult) error {
	if e.db == nil {
		return fmt.Errorf("storage is nil")
	}
	if e.experimentalV2Ranges.Load() && res != nil {
		if res.FindingsCount == 0 && len(res.Errors) == 0 {
			if rs, ok := e.db.(interface {
				StoreScanRange(context.Context, string, string, string, uint64, uint64) error
			}); ok {
				e.v2SingleClean.Add(1)
				rec := scanStatusRecordFromResult(res)
				err := rs.StoreScanRange(ctx, rec.TenantID, rec.DeviceID, rec.StreamGenerationID, 1, 1)
				if err == nil {
					return nil
				}
				e.v2RangeFallback.Add(1)
			}
		} else if len(res.Errors) > 0 {
			e.v2SingleError.Add(1)
		} else if res.FindingsCount > 0 {
			e.v2SingleFinding.Add(1)
		}
	}
	return RecordDurableScanStatus(ctx, e.db, res)
}

type coalescedRange struct {
	tenantID string
	deviceID string
	genID    string
	startSeq uint64
	endSeq   uint64
}

func coalesceCleanRanges(cleanEvs []*events.CanonicalEvent) []coalescedRange {
	if len(cleanEvs) == 0 {
		return nil
	}
	type item struct {
		tenantID string
		deviceID string
		genID    string
		seq      uint64
	}
	items := make([]item, 0, len(cleanEvs))
	for _, ev := range cleanEvs {
		seq := uint64(1)
		if ev.SeqNo > 0 {
			seq = uint64(ev.SeqNo)
		}
		items = append(items, item{
			tenantID: ev.TenantID,
			deviceID: ev.DeviceID,
			genID:    ev.StreamGenerationID,
			seq:      seq,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].tenantID != items[j].tenantID {
			return items[i].tenantID < items[j].tenantID
		}
		if items[i].deviceID != items[j].deviceID {
			return items[i].deviceID < items[j].deviceID
		}
		if items[i].genID != items[j].genID {
			return items[i].genID < items[j].genID
		}
		return items[i].seq < items[j].seq
	})
	out := make([]coalescedRange, 0, 4)
	cur := coalescedRange{
		tenantID: items[0].tenantID,
		deviceID: items[0].deviceID,
		genID:    items[0].genID,
		startSeq: items[0].seq,
		endSeq:   items[0].seq,
	}
	for _, it := range items[1:] {
		if it.tenantID == cur.tenantID && it.deviceID == cur.deviceID && it.genID == cur.genID {
			if it.seq == cur.endSeq {
				continue // deduplicate
			}
			if it.seq == cur.endSeq+1 {
				cur.endSeq = it.seq
				continue
			}
		}
		out = append(out, cur)
		cur = coalescedRange{
			tenantID: it.tenantID,
			deviceID: it.deviceID,
			genID:    it.genID,
			startSeq: it.seq,
			endSeq:   it.seq,
		}
	}
	out = append(out, cur)
	return out
}

func safeRuleID(rule Rule) (id string) {
	if rule == nil {
		return "<nil>"
	}
	defer func() {
		if r := recover(); r != nil {
			id = fmt.Sprintf("<panic in rule.ID(): %v>", r)
		}
	}()
	return rule.ID()
}

// callRuleSafe executes rule.Evaluate under panic recovery and measures strictly
// the rule execution duration, excluding finding construction and persistence.
func callRuleSafe(ev *events.CanonicalEvent, rule Rule) (matched bool, evalDuration time.Duration, panicked bool, err error) {
	start := time.Now()
	defer func() {
		evalDuration = time.Since(start)
		if r := recover(); r != nil {
			matched = false
			panicked = true
			err = fmt.Errorf("recovered from rule panic: %v", r)
			log.Printf("[Detection Engine] Recovered from rule-specific panic (rule: %s, event: %s): %v", safeRuleID(rule), ev.EventID, r)
		}
	}()

	matched, err = rule.Evaluate(ev)
	return
}

func (e *Engine) evaluateRuleSafeWithStatus(ctx context.Context, ev *events.CanonicalEvent, rule Rule) (matched bool, evalDuration time.Duration, timedOut bool, evalErr error, storeErr error) {
	m, evalDuration, panicked, err := callRuleSafe(ev, rule)
	if panicked {
		return false, evalDuration, false, err, nil
	}
	if err != nil {
		if isTimeoutError(err) {
			log.Printf("[Detection Engine] Explicit rule timeout (rule: %s, event: %s): %v", safeRuleID(rule), ev.EventID, err)
			return false, evalDuration, true, nil, nil
		}
		log.Printf("[Detection Engine] Explicit rule evaluation error (rule: %s, event: %s): %v", safeRuleID(rule), ev.EventID, err)
		return false, evalDuration, false, err, nil
	}

	if !m {
		return false, evalDuration, false, nil, nil
	}

	finding, err := e.createFinding(ev, rule)
	if err != nil {
		return true, evalDuration, false, nil, fmt.Errorf("failed to create finding: %w", err)
	}

	if err := finding.Validate(); err != nil {
		log.Printf("[Detection Engine] Explicit finding validation error (rule: %s, event: %s): %v", safeRuleID(rule), ev.EventID, err)
		return true, evalDuration, false, nil, fmt.Errorf("finding validation error: %w", err)
	}

	err = e.db.Store(ctx, finding)
	if err != nil {
		log.Printf("[Detection Engine] Explicit persistence error (rule: %s, event: %s): failed to store finding: %v", safeRuleID(rule), ev.EventID, err)
		return true, evalDuration, false, nil, fmt.Errorf("failed to store finding: %w", err)
	}

	return true, evalDuration, false, nil, nil
}

func isTimeoutError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrRuleScanTimeout)
}

func containsString(slice []string, s string) bool {
	for _, item := range slice {
		if item == s {
			return true
		}
	}
	return false
}

// createFinding generates a derived CanonicalEvent representing the detection finding.
func (e *Engine) createFinding(ev *events.CanonicalEvent, rule Rule) (*events.CanonicalEvent, error) {
	// RFC 4122 ISO OID namespace (6ba7b812-9dad-11d1-80b4-00c04fd430c8)
	namespace := uuid.MustParse("6ba7b812-9dad-11d1-80b4-00c04fd430c8")
	dedupString := fmt.Sprintf("%s:%s:%s:%s", ev.TenantID, rule.ID(), rule.Version(), ev.EventID)
	findingID := uuid.NewSHA1(namespace, []byte(dedupString)).String()

	finding := &events.CanonicalEvent{
		EventID:         findingID,
		TenantID:        ev.TenantID,
		SiteID:          ev.SiteID,
		AssetID:         ev.AssetID,
		SensorID:        ev.SensorID,
		OccurredAt:      ev.OccurredAt,
		Source:          "local_detection",
		Category:        events.CategoryDetectionFinding,
		Severity:        rule.Severity(),
		Confidence:      func() *float64 { v := rule.Confidence(); return &v }(),
		RuleID:          rule.ID(),
		RuleVersion:     rule.Version(),
		AttckEnterprise: rule.AttckEnterprise(),
		AttckICS:        rule.AttckICS(),
		Metadata: map[string]interface{}{
			"reason":             rule.Reason(),
			"evidence_event_ids": []string{ev.EventID},
		},
		SchemaVersion: events.CurrentSchemaVersion,
	}

	return finding, nil
}
