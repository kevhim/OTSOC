package detection

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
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

func (e *Engine) persistScanStatus(ctx context.Context, res *ScanResult) error {
	if e.db == nil {
		return fmt.Errorf("storage is nil")
	}
	return RecordDurableScanStatus(ctx, e.db, res)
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
