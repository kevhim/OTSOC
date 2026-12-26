//go:build qualification

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"redcyberfox/agent/internal/qualification"
)

func main() {
	gwEnabled := flag.Bool("group-writer", true, "Enable production SQLiteGroupWriter (default true)")
	epsFlag := flag.Float64("eps", 100.0, "Target events/sec")
	durFlag := flag.Duration("duration", 12*time.Second, "Benchmark duration")
	findingEveryFlag := flag.Uint64("finding-every", 20, "Emit positive finding every N events")
	fwdStatusesFlag := flag.Bool("forward-statuses", true, "Forward /v1/scan-statuses to receiver")
	recvModeFlag := flag.String("receiver-mode", "", "Mock receiver mode (mode_a_http200, mode_b_http202, mode_c_http404, mode_d_offline_reconnect, mode_e_http5xx)")
	asyncDelayFlag := flag.Duration("async-commit-delay", 0, "Mode B delay before /v1/scan-statuses/receipts confirms DBCommitted=true (0 holds unACKed)")
	outageAfterFlag := flag.Duration("outage-after", 0, "Mode D/E delay before simulated outage or 5xx starts")
	outageDurFlag := flag.Duration("outage-duration", 0, "Mode D/E outage/5xx duration before recovering to 200 OK (0=permanent)")
	drainTimeoutFlag := flag.Duration("drain-timeout", 0, "Optional post-workload drain timeout override (default 30s or 10s for 404/unconfirmed)")
	skipDetFlag := flag.Bool("skip-detection", false, "Diagnostic only: skip detection scan-status generation")
	skipFwdFlag := flag.Bool("skip-forwarder", false, "Diagnostic only: suppress forwarding (StoreBatch only)")
	deferRemFlag := flag.Bool("defer-remove", false, "Diagnostic only: forward events but defer local RemoveEventsBatch until after measurement")
	prepopRemFlag := flag.Bool("prepopulate-remove", false, "Diagnostic only: prepopulate events then measure RemoveEventsBatch only")
	pageSizeFlag := flag.Int("page-size", 0, "Diagnostic only: override SQLite page_size (0=default 1024)")
	workDirFlag := flag.String("work-dir", "", "Optional working directory for temporary SQLite DB")
	snapDirFlag := flag.String("preclose-snapshot-dir", "", "Diagnostic only: copy .db/-wal/-shm before CloseWithContext")
	gwLingerFlag := flag.Duration("gw-linger", 0, "Experimental opt-in: override GroupWriter Linger (0=default 15ms)")
	gwMaxAccumFlag := flag.Duration("gw-max-accum", 0, "Experimental opt-in: override GroupWriter MaxAccumulationWait (0=default 50ms)")
	expV2Flag := flag.Bool("experimental-v2-ranges", false, "Experimental opt-in: enable Candidate B compact ranges + v2 range transport (default false)")
	expCompactSeqFlag := flag.Bool("experimental-compact-seq-ranges", false, "Experimental opt-in: enable compact sequence-range persistence (default false)")
	expGroupRangeFlag := flag.Bool("experimental-group-scan-range-writes", false, "Experimental opt-in: route scan-range writes through SQLiteGroupWriter (default false)")
	flag.Parse()

	rmode, rErr := qualification.ParseReceiverMode(*recvModeFlag)
	if rErr != nil {
		log.Fatalf("invalid receiver-mode: %v", rErr)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := qualification.RunProductionRateBenchmark(ctx, qualification.ProdRateBenchConfig{
		GroupWriterEnabled:               *gwEnabled,
		TargetEPS:                        *epsFlag,
		Duration:                         *durFlag,
		WorkDir:                          *workDirFlag,
		PositiveFindingEveryN:            *findingEveryFlag,
		ForwardScanStatuses:              *fwdStatusesFlag,
		ReceiverMode:                     rmode,
		AsyncCommitDelay:                 *asyncDelayFlag,
		OutageAfter:                      *outageAfterFlag,
		OutageDuration:                   *outageDurFlag,
		DrainTimeout:                     *drainTimeoutFlag,
		SkipDetection:                    *skipDetFlag,
		SkipForwarder:                    *skipFwdFlag,
		DeferRemoval:                     *deferRemFlag,
		PrepopulateRemoveOnly:            *prepopRemFlag,
		PageSize:                         *pageSizeFlag,
		PreCloseSnapshotDir:              *snapDirFlag,
		GroupWriterLinger:                *gwLingerFlag,
		GroupWriterMaxAccumWait:          *gwMaxAccumFlag,
		ExperimentalV2Ranges:             *expV2Flag,
		ExperimentalCompactSeqRanges:     *expCompactSeqFlag,
		ExperimentalGroupScanRangeWrites: *expGroupRangeFlag,
	})
	if err != nil {
		log.Fatalf("production rate benchmark failed: %v", err)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if !res.Conserved {
		os.Exit(3)
	}
}
