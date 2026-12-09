package governor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultSupervisorNormalCooldown suppresses redundant normal edge triggers
	// within 10s of the previous Coordinator.Step execution.
	DefaultSupervisorNormalCooldown = 10 * time.Second

	// DefaultSupervisorEmergencyBypassCooldown allows high-severity / urgent
	// triggers to bypass the 10s normal cooldown after at least 2s since the last step.
	DefaultSupervisorEmergencyBypassCooldown = 2 * time.Second

	// DefaultSupervisorCeilingInterval bounds worst-case CPU or RSS detection latency
	// when queues are idle and collectors emit no events.
	DefaultSupervisorCeilingInterval = 30 * time.Second

	// DefaultSupervisorRecoveryDuration matches the governor recovery dwell floor
	// for one-shot downward recovery re-evaluation when Elevated != NORMAL.
	DefaultSupervisorRecoveryDuration = 30 * time.Second

	// DefaultIngestionBatchTriggerInterval triggers a coalesced supervisor hint
	// every N committed ingestion events without blocking ingestion.
	DefaultIngestionBatchTriggerInterval = 200
)

var (
	ErrSupervisorAlreadyStarted = errors.New("governor supervisor already started")
	ErrSupervisorAlreadyStopped = errors.New("governor supervisor already stopped")
	ErrSupervisorNilCoordinator = errors.New("governor coordinator is required")
)

// SupervisorConfig configures the endpoint-owned Design 3 coalesced supervisor.
type SupervisorConfig struct {
	NormalCooldown          time.Duration
	EmergencyBypassCooldown time.Duration
	SupervisoryCeiling      time.Duration
	RecoveryDuration        time.Duration
	NowFunc                 func() time.Time
	RuntimeSignalsFunc      func() RuntimeSignals
	OnStep                  func(StepResult, error)
}

func normalizeSupervisorConfig(cfg SupervisorConfig, coord *Coordinator) SupervisorConfig {
	if cfg.NormalCooldown <= 0 {
		cfg.NormalCooldown = DefaultSupervisorNormalCooldown
	}
	if cfg.EmergencyBypassCooldown <= 0 {
		cfg.EmergencyBypassCooldown = DefaultSupervisorEmergencyBypassCooldown
	}
	if cfg.EmergencyBypassCooldown > cfg.NormalCooldown {
		cfg.EmergencyBypassCooldown = cfg.NormalCooldown
	}
	if cfg.SupervisoryCeiling <= 0 {
		cfg.SupervisoryCeiling = DefaultSupervisorCeilingInterval
	}
	if cfg.RecoveryDuration <= 0 {
		if coord != nil && coord.governor != nil && coord.governor.config.RecoveryDuration > 0 {
			cfg.RecoveryDuration = coord.governor.config.RecoveryDuration
		} else {
			cfg.RecoveryDuration = DefaultSupervisorRecoveryDuration
		}
	}
	if cfg.NowFunc == nil {
		cfg.NowFunc = time.Now
	}
	if cfg.RuntimeSignalsFunc == nil {
		cfg.RuntimeSignalsFunc = func() RuntimeSignals {
			return RuntimeSignals{NetworkState: NetworkUnknown}
		}
	}
	return cfg
}

// SupervisorStats captures bounded atomic operational counters for inspection and tests.
type SupervisorStats struct {
	TriggerAttempts     uint64
	Coalesced           uint64
	CooldownSuppressed  uint64
	UrgentBypasses      uint64
	UrgentDeferred      uint64
	StepsExecuted       uint64
	SupervisoryBeats    uint64
	RecoveryTimersFired uint64
	LastStepAt          time.Time
	LastTriggerReason   string
	Running             bool
}

// Supervisor owns the single background goroutine driving Coordinator.Step in
// normal production mode using Design 3: capacity-1 coalesced notifications,
// normal cooldown, emergency bypass with bounded deferred retry, a 30s
// supervisory ceiling timer, and a one-shot recovery timer.
type Supervisor struct {
	coordinator *Coordinator
	cfg         SupervisorConfig

	notifyCh chan struct{}
	stopCh   chan struct{}

	mu         sync.Mutex
	started    bool
	cancelLoop context.CancelFunc
	stopOnce   sync.Once
	wg         sync.WaitGroup

	stopped       atomic.Bool
	running       atomic.Bool
	urgentPending atomic.Bool
	lastReasonVal atomic.Value // string

	attempts            atomic.Uint64
	coalesced           atomic.Uint64
	cooldownSuppressed  atomic.Uint64
	urgentBypasses      atomic.Uint64
	urgentDeferred      atomic.Uint64
	stepsExecuted       atomic.Uint64
	supervisoryBeats    atomic.Uint64
	recoveryTimersFired atomic.Uint64
	lastStepUnixNano    atomic.Int64
}

// NewSupervisor constructs a production governor supervisor wrapping coord.
func NewSupervisor(coord *Coordinator, cfg SupervisorConfig) (*Supervisor, error) {
	if coord == nil {
		return nil, ErrSupervisorNilCoordinator
	}
	norm := normalizeSupervisorConfig(cfg, coord)
	s := &Supervisor{
		coordinator: coord,
		cfg:         norm,
		notifyCh:    make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}
	s.lastReasonVal.Store("")
	return s, nil
}

// TryTrigger records an O(1), non-blocking, lock-free wakeup hint to evaluate
// the resource governor. Callers must NOT hold hot path mutexes across this call
// as a matter of cleanliness, though TryTrigger never acquires blocking locks.
func (s *Supervisor) TryTrigger(reason string, urgent bool) {
	s.attempts.Add(1)
	if s.stopped.Load() {
		return
	}
	if reason != "" {
		s.lastReasonVal.Store(reason)
	}
	if urgent {
		s.urgentPending.Store(true)
	}
	select {
	case s.notifyCh <- struct{}{}:
	default:
		s.coalesced.Add(1)
	}
}

// Start begins the single supervisory goroutine bound to ctx lifecycle.
func (s *Supervisor) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped.Load() {
		return ErrSupervisorAlreadyStopped
	}
	if s.started {
		return ErrSupervisorAlreadyStarted
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	loopCtx, cancel := context.WithCancel(ctx)
	s.cancelLoop = cancel
	s.started = true
	s.running.Store(true)
	s.wg.Add(1)
	go s.runLoop(loopCtx)
	return nil
}

// Stop deterministically cancels the supervisor, joins its goroutine after any
// active Coordinator.Step finishes, and guarantees zero post-return Step calls.
func (s *Supervisor) Stop() error {
	s.mu.Lock()
	s.stopped.Store(true)
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	if s.cancelLoop != nil {
		s.cancelLoop()
	}
	s.mu.Unlock()

	s.wg.Wait()
	s.running.Store(false)
	return nil
}

// Stats returns a consistent point-in-time snapshot of supervisor counters.
func (s *Supervisor) Stats() SupervisorStats {
	ns := s.lastStepUnixNano.Load()
	var lastStep time.Time
	if ns > 0 {
		lastStep = time.Unix(0, ns).UTC()
	}
	reason, _ := s.lastReasonVal.Load().(string)
	return SupervisorStats{
		TriggerAttempts:     s.attempts.Load(),
		Coalesced:           s.coalesced.Load(),
		CooldownSuppressed:  s.cooldownSuppressed.Load(),
		UrgentBypasses:      s.urgentBypasses.Load(),
		UrgentDeferred:      s.urgentDeferred.Load(),
		StepsExecuted:       s.stepsExecuted.Load(),
		SupervisoryBeats:    s.supervisoryBeats.Load(),
		RecoveryTimersFired: s.recoveryTimersFired.Load(),
		LastStepAt:          lastStep,
		LastTriggerReason:   reason,
		Running:             s.running.Load(),
	}
}

type managedTimer struct {
	timer  *time.Timer
	active bool
}

func newInactiveTimer() *managedTimer {
	t := time.NewTimer(time.Hour)
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	return &managedTimer{timer: t}
}

func (m *managedTimer) reset(d time.Duration) {
	if d <= 0 {
		d = time.Nanosecond
	}
	if !m.timer.Stop() {
		select {
		case <-m.timer.C:
		default:
		}
	}
	m.timer.Reset(d)
	m.active = true
}

func (m *managedTimer) stop() {
	if !m.timer.Stop() {
		select {
		case <-m.timer.C:
		default:
		}
	}
	m.active = false
}

func (m *managedTimer) channel() <-chan time.Time {
	if !m.active {
		return nil
	}
	return m.timer.C
}

func (s *Supervisor) runLoop(ctx context.Context) {
	defer func() {
		s.running.Store(false)
		s.wg.Done()
	}()

	ceilingTimer := newInactiveTimer()
	defer ceilingTimer.stop()
	urgentRetryTimer := newInactiveTimer()
	defer urgentRetryTimer.stop()
	recoveryTimer := newInactiveTimer()
	defer recoveryTimer.stop()

	var lastStepAt time.Time
	if s.coordinator != nil && s.coordinator.governor != nil && s.coordinator.governor.CurrentState() != StateNormal {
		recoveryTimer.reset(s.cfg.RecoveryDuration)
	}
	ceilingTimer.reset(s.cfg.SupervisoryCeiling)

	executeStep := func(reason string, isBypass bool, isCeiling bool, isRecovery bool) {
		if ctx.Err() != nil || s.stopped.Load() {
			return
		}
		if isCeiling {
			s.supervisoryBeats.Add(1)
		}
		if isRecovery {
			s.recoveryTimersFired.Add(1)
		}
		if isBypass {
			s.urgentBypasses.Add(1)
		}

		// Urgent retries are superseded whenever a real step runs.
		urgentRetryTimer.stop()

		sigs := s.cfg.RuntimeSignalsFunc()
		res, err := s.coordinator.Step(ctx, sigs)
		if ctx.Err() != nil || s.stopped.Load() {
			return
		}

		now := s.cfg.NowFunc()
		lastStepAt = now
		s.lastStepUnixNano.Store(now.UTC().UnixNano())
		s.stepsExecuted.Add(1)
		if reason != "" {
			s.lastReasonVal.Store(reason)
		}

		if s.cfg.OnStep != nil {
			s.cfg.OnStep(res, err)
		}

		ceilingTimer.reset(s.cfg.SupervisoryCeiling)

		if res.GovernorState != StateNormal {
			if !recoveryTimer.active {
				recoveryTimer.reset(s.cfg.RecoveryDuration)
			}
		} else {
			recoveryTimer.stop()
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return

		case <-s.notifyCh:
			if ctx.Err() != nil || s.stopped.Load() {
				return
			}
			urgent := s.urgentPending.Swap(false)
			now := s.cfg.NowFunc()
			sinceLast := time.Duration(0)
			if !lastStepAt.IsZero() {
				sinceLast = now.Sub(lastStepAt)
			}

			switch {
			case lastStepAt.IsZero() || sinceLast >= s.cfg.NormalCooldown:
				executeStep("edge_trigger", false, false, false)

			case urgent && sinceLast >= s.cfg.EmergencyBypassCooldown:
				executeStep("urgent_bypass", true, false, false)

			case urgent:
				s.cooldownSuppressed.Add(1)
				s.urgentDeferred.Add(1)
				if !urgentRetryTimer.active {
					remaining := s.cfg.EmergencyBypassCooldown - sinceLast
					urgentRetryTimer.reset(remaining)
				}

			default:
				s.cooldownSuppressed.Add(1)
			}

		case <-urgentRetryTimer.channel():
			urgentRetryTimer.active = false
			executeStep("urgent_deferred", true, false, false)

		case <-recoveryTimer.channel():
			recoveryTimer.active = false
			executeStep("recovery_timer", false, false, true)

		case <-ceilingTimer.channel():
			ceilingTimer.active = false
			executeStep("supervisory_ceiling", false, true, false)
		}
	}
}
