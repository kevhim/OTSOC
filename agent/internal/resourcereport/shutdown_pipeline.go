package resourcereport

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"reflect"
	"sync"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/ingestion"
	"redcyberfox/agent/internal/interfaces"
	"redcyberfox/agent/internal/storage"
)

// DefaultRetentionReadinessTimeout bounds SQLite readiness inspection during shutdown
// consistently with PreStorageCloseFlush so shutdown cannot block indefinitely.
const DefaultRetentionReadinessTimeout = 2 * time.Second

// RetentionReadinessInspector abstracts read-only Stage 1 SQLite retention-readiness inspection.
type RetentionReadinessInspector interface {
	InspectRetentionReadiness(ctx context.Context) (*storage.RetentionReadinessReport, error)
}

var _ RetentionReadinessInspector = (*storage.SQLiteStorage)(nil)

// ShutdownParams configures the unified production shutdown sequence.
type ShutdownParams struct {
	Context                     context.Context
	ShutdownCoord               *ShutdownCoordinator
	Collectors                  []interfaces.Stopper
	EventQueue                  *eventqueue.EventQueue
	IngestWait                  *sync.WaitGroup
	Forwarder                   interfaces.Stopper
	MeasureJoin                 func() error
	SupervisorStop              func() error
	PreStorageCloseFlush        func(context.Context) error
	Storage                     interfaces.Storage
	RawDB                       *sql.DB
	RetentionReadinessInspector RetentionReadinessInspector
	RetentionReadinessContext   context.Context
	RetentionReadinessTimeout   time.Duration
	InitialPendingEvents        *uint64
	IngestionAccounting         func() ingestion.IngestionOutcomeAccounting
	ForwarderAccounting         func() forwarder.ForwarderAccounting
	Reporter                    *Reporter
}

// ExecuteShutdown runs the single authoritative production shutdown sequence.
//
// Shared Production Shutdown Contract:
// 1. Stop collectors: stops incoming event generation. Captures any stop errors.
// 2. Close event queue: stops accepting new items, signals waiters, drains buffer.
// 3. Wait for ingestion loop: finishes draining in-flight events and exits.
// 4. Stop forwarder: stops background forwarding loop. Captures any stop errors.
// 5. Join measurement runner: ensures measurement goroutine has fully exited. Captures runner errors.
// 6. Check drain timer: captures error if the global shutdown drain deadline expired.
// 7. Inspect durable storage & capture point-in-time accounting BEFORE closing storage
// 8. Perform read-only retention-readiness inspection BEFORE closing storage
// 9. Close storage: closes SQLite database. Captures any close errors.
// 10. Finalize report: incorporates all errors (including DB close) into the final outcome and writes report file.
func ExecuteShutdown(params ShutdownParams) error {
	var shutdownErrors []error

	// 1. Stop collectors
	for _, col := range params.Collectors {
		if col != nil {
			if err := col.Stop(); err != nil {
				log.Printf("ERROR: [Shutdown] Collector stop failed: %v", err)
				shutdownErrors = append(shutdownErrors, fmt.Errorf("collector stop: %w", err))
			}
		}
	}

	// 2. Close event queue to drain the ingestion loop
	if params.EventQueue != nil {
		params.EventQueue.Close()
	}

	// 3. Wait for ingestion loop to finish draining and exit
	if params.IngestWait != nil {
		params.IngestWait.Wait()
	}
	if params.EventQueue != nil {
		params.EventQueue.WaitDrain()
	}

	// 4. Stop Forwarder (waits for forwarding loop to exit)
	if params.Forwarder != nil {
		if err := params.Forwarder.Stop(); err != nil {
			log.Printf("ERROR: [Shutdown] Forwarder stop failed: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("forwarder stop: %w", err))
		}
	}

	// 5. Join measurement runner (ensures measurement goroutine has fully exited)
	if params.MeasureJoin != nil {
		if err := params.MeasureJoin(); err != nil {
			log.Printf("ERROR: [Shutdown] Measurement runner error: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("measurement runner: %w", err))
		}
	}

	// 5a. Stop runtime governor supervisor before external loss flush and SQLite close
	if params.SupervisorStop != nil {
		if err := params.SupervisorStop(); err != nil {
			log.Printf("ERROR: [Shutdown] Governor supervisor stop error: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("governor supervisor: %w", err))
		}
	}

	// 5b. Flush bounded decoupled queue-overflow loss bridge before inspecting/closing storage.
	if params.PreStorageCloseFlush != nil {
		if err := params.PreStorageCloseFlush(context.Background()); err != nil {
			log.Printf("ERROR: [Shutdown] Pre-storage external loss flush failed: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("external loss flush: %w", err))
		}
	}
	if !isNilValue(params.Storage) {
		if gwCtrl, ok := params.Storage.(storage.GroupWriterController); ok && gwCtrl.WriterEnabled() {
			flushCtx, cancelFlush := context.WithTimeout(context.Background(), DefaultRetentionReadinessTimeout)
			if err := gwCtrl.FlushGroupWriter(flushCtx); err != nil {
				log.Printf("ERROR: [Shutdown] Pre-storage group writer flush failed: %v", err)
				shutdownErrors = append(shutdownErrors, fmt.Errorf("group writer flush: %w", err))
			}
			cancelFlush()
		}
	}

	// 6. Check drain deadline timer
	if params.ShutdownCoord != nil && params.ShutdownCoord.TimerFired() {
		err := errors.New("shutdown drain deadline expired")
		log.Printf("ERROR: [Shutdown] %v", err)
		shutdownErrors = append(shutdownErrors, err)
	}

	// 7. Inspect durable storage & capture point-in-time accounting BEFORE closing storage
	var finalAccounting *EventAccountingSummary
	if params.Reporter != nil {
		rawDB := params.RawDB
		if rawDB == nil && !isNilValue(params.Storage) {
			if dbGetter, ok := params.Storage.(interface{ GetDB() *sql.DB }); ok {
				rawDB = dbGetter.GetDB()
			}
		}
		storageSnap := InspectDurableStorage(rawDB, params.InitialPendingEvents)

		// 8. Read-only SQLite retention-readiness inspection BEFORE closing storage.
		readinessInspector, inspectorUnavailable := resolveRetentionReadinessInspector(
			params.RetentionReadinessInspector,
			params.Storage,
		)
		if inspectorUnavailable {
			params.Reporter.IncrementReportingError("SQLite retention readiness inspection unavailable")
		} else if readinessInspector != nil {
			summary, unavailable := inspectShutdownRetentionReadiness(
				params.RetentionReadinessContext,
				readinessInspector,
				params.RetentionReadinessTimeout,
			)
			if unavailable {
				params.Reporter.IncrementReportingError("SQLite retention readiness inspection unavailable")
			} else {
				storageSnap.RetentionReadiness = summary
			}
		}

		var ingestAcc IngestionOutcomeSummary
		if params.IngestionAccounting != nil {
			acc := params.IngestionAccounting()
			ingestAcc = IngestionOutcomeSummary{
				IngestedTotal:           acc.IngestedTotal,
				CommittedTotal:          acc.CommittedTotal,
				FailedBeforeCommitTotal: acc.FailedBeforeCommitTotal,
				RecoveredDLQTotal:       acc.RecoveredDLQTotal,
				SpilledDiskTotal:        acc.SpilledDiskTotal,
				DroppedTotal:            acc.DroppedTotal,
				ReconciliationValid:     acc.IngestionOutcomeReconciled(),
			}
		}

		var fwdAcc ForwarderAccountingSummary
		if params.ForwarderAccounting != nil {
			acc := params.ForwarderAccounting()
			fwdAcc = ForwarderAccountingSummary{
				AttemptsTotal:           acc.AttemptsTotal,
				HTTPAcceptedTotal:       acc.HTTPAcceptedTotal,
				DLQTotal:                acc.DLQTotal,
				RetryTotal:              acc.RetryTotal,
				LocalRemovedTotal:       acc.LocalRemovedTotal,
				LocalRemovalErrorsTotal: acc.LocalRemovalErrorsTotal,
			}
		}

		var qAcc QueueAccountingSummary
		if params.EventQueue != nil {
			qWait := params.EventQueue.QueueWaitMetrics()
			qAcc = QueueAccountingSummary{
				AdapterBlockedEnqueueAttemptsTotal: params.EventQueue.AdapterBlockedEnqueueAttemptsTotal(),
				BlockedEnqueueAttemptsTotal:        params.EventQueue.BlockedEnqueueAttemptsTotal(),
				PressureEpisodesTotal:              params.EventQueue.PressureEpisodesTotal(),
				TimeSpentFullSeconds:               params.EventQueue.TimeSpentFullSeconds(),
				QueueWaitAvgMS:                     qWait.AvgWaitMS,
				QueueWaitMaxMS:                     qWait.MaxWaitMS,
			}
		}

		if gwCtrl, ok := params.Storage.(storage.GroupWriterController); ok && !isNilValue(params.Storage) {
			storageSnap.WriterMode = gwCtrl.WriterMode()
			diag := gwCtrl.WriterDiagnostics()
			if diag.Enabled || diag.ShutdownAttempted || diag.CommitCount > 0 {
				diagCopy := diag
				storageSnap.GroupWriter = &diagCopy
			}
		}

		finalAccounting = &EventAccountingSummary{
			IngestionOutcome: ingestAcc,
			Forwarder:        fwdAcc,
			Queue:            qAcc,
			Storage:          storageSnap,

			// Flat compatibility fields
			IngestedTotal:           ingestAcc.IngestedTotal,
			CommittedTotal:          ingestAcc.CommittedTotal,
			ForwardedTotal:          fwdAcc.HTTPAcceptedTotal,
			FailedBeforeCommitTotal: ingestAcc.FailedBeforeCommitTotal,
			RecoveredDLQTotal:       ingestAcc.RecoveredDLQTotal,
			SpilledDiskTotal:        ingestAcc.SpilledDiskTotal,
			DroppedTotal:            ingestAcc.DroppedTotal,
			BackpressureEventsTotal: qAcc.BlockedEnqueueAttemptsTotal,
			ReconciliationValid:     ingestAcc.ReconciliationValid,
		}
	}

	// 9. Close Storage (captures close error before report finalization)
	if !isNilValue(params.Storage) {
		if err := params.Storage.Close(); err != nil {
			log.Printf("ERROR: [Shutdown] Failed to close storage: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("storage close: %w", err))
		}
		if finalAccounting != nil {
			if gwCtrl, ok := params.Storage.(storage.GroupWriterController); ok {
				diag := gwCtrl.WriterDiagnostics()
				if diag.Enabled || diag.ShutdownAttempted || diag.CommitCount > 0 {
					diagCopy := diag
					finalAccounting.Storage.GroupWriter = &diagCopy
				}
			}
		}
	}

	// 10. Finalize measurement report WITH DB-close outcome and all errors included
	if params.Reporter != nil {
		params.Reporter.SetAccounting(finalAccounting)

		outcome := "UNKNOWN"
		if params.ShutdownCoord != nil {
			outcome = params.ShutdownCoord.Outcome()
		}
		if len(shutdownErrors) > 0 {
			outcome = fmt.Sprintf("%s_WITH_ERRORS: %v", outcome, errors.Join(shutdownErrors...))
		}

		if _, err := params.Reporter.Finalize(outcome); err != nil {
			log.Printf("ERROR: [Shutdown] Failed to finalize measurement report: %v", err)
			shutdownErrors = append(shutdownErrors, fmt.Errorf("finalize report: %w", err))
		}
	}

	if len(shutdownErrors) > 0 {
		return errors.Join(shutdownErrors...)
	}
	return nil
}

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func resolveRetentionReadinessInspector(
	explicit RetentionReadinessInspector,
	stor interfaces.Storage,
) (RetentionReadinessInspector, bool) {
	if explicit != nil {
		if isNilValue(explicit) {
			log.Printf("ERROR: [Shutdown] Retention readiness inspector contains typed nil")
			return nil, true
		}
		return explicit, false
	}
	if stor == nil {
		return nil, false
	}
	if isNilValue(stor) {
		log.Printf("ERROR: [Shutdown] Storage contains typed nil; retention readiness unavailable")
		return nil, true
	}
	insp, ok := stor.(RetentionReadinessInspector)
	if !ok || isNilValue(insp) {
		log.Printf("ERROR: [Shutdown] Storage does not provide RetentionReadinessInspector; retention readiness unavailable")
		return nil, true
	}
	return insp, false
}

func inspectShutdownRetentionReadiness(
	parentCtx context.Context,
	inspector RetentionReadinessInspector,
	timeout time.Duration,
) (*RetentionReadinessSummary, bool) {
	if isNilValue(inspector) {
		return nil, false
	}
	if timeout <= 0 {
		timeout = DefaultRetentionReadinessTimeout
	}

	var baseCtx context.Context
	var cancel context.CancelFunc
	if parentCtx != nil {
		if parentCtx.Err() != nil {
			log.Printf("ERROR: [Shutdown] Retention readiness context already canceled or expired: %v", parentCtx.Err())
			return nil, true
		}
		if dl, hasDL := parentCtx.Deadline(); hasDL && time.Until(dl) <= 0 {
			log.Printf("ERROR: [Shutdown] Retention readiness context deadline already expired")
			return nil, true
		}
		baseCtx, cancel = context.WithTimeout(parentCtx, timeout)
	} else {
		baseCtx, cancel = context.WithTimeout(context.Background(), timeout)
	}
	defer cancel()

	if baseCtx.Err() != nil {
		log.Printf("ERROR: [Shutdown] Bounded retention readiness context unusable: %v", baseCtx.Err())
		return nil, true
	}
	if dl, hasDL := baseCtx.Deadline(); !hasDL || time.Until(dl) <= 0 {
		log.Printf("ERROR: [Shutdown] Bounded retention readiness deadline invalid or expired")
		return nil, true
	}

	rep, err := inspector.InspectRetentionReadiness(baseCtx)
	if err != nil {
		log.Printf("ERROR: [Shutdown] Retention readiness inspection failed: %v", err)
		return nil, true
	}
	summary := SummarizeRetentionReadiness(rep)
	if summary == nil {
		log.Printf("ERROR: [Shutdown] Retention readiness inspection returned nil report")
		return nil, true
	}
	return summary, false
}
