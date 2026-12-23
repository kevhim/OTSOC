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

	"redcyberfox/agent/internal/batchproto"
	"redcyberfox/agent/internal/qualification"
)

func main() {
	modeFlag := flag.String("mode", "benchmark", "Execution mode: benchmark or scenario")
	strategyFlag := flag.String("strategy", "strategy_c", "Strategy: baseline, strategy_a, strategy_b, strategy_c")
	epsFlag := flag.Float64("eps", 100.0, "Target events/sec in benchmark mode")
	durFlag := flag.Duration("duration", 12*time.Second, "Duration in benchmark mode")
	findingEveryFlag := flag.Uint64("finding-every", 20, "Emit positive finding every N events (0 = none)")
	fwdStatusesFlag := flag.Bool("forward-statuses", true, "Enable /v1/scan-statuses transport in benchmark mode")
	receiverModeFlag := flag.String("receiver-mode", "mode_a_ack", "Receiver mode: mode_a_ack, mode_b_404, mode_c_timeout, mode_d_disconnect, mode_e_duplicate_ack, mode_f_ambiguous_retry")
	scenarioFlag := flag.String("scenario", string(qualification.ScenarioExtremeBurst5m), "Scenario ID in scenario mode")
	evidenceDir := flag.String("evidence-dir", "", "External evidence output directory in scenario mode")
	repoRoot := flag.String("repo-root", "", "Repo root for external path guard")
	workDir := flag.String("work-dir", "", "Working directory for SQLite temp files")
	optIn := flag.Bool("opt-in", false, "Explicit opt-in acknowledgment")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	strategy := batchproto.StrategyKind(*strategyFlag)

	switch *modeFlag {
	case "benchmark":
		res, err := batchproto.RunRateBenchmark(ctx, batchproto.RateBenchConfig{
			Strategy:              strategy,
			TargetEPS:             *epsFlag,
			Duration:              *durFlag,
			WorkDir:               *workDir,
			PositiveFindingEveryN: *findingEveryFlag,
			ForwardScanStatuses:   *fwdStatusesFlag,
			ReceiverMode:          batchproto.ReceiverMode(*receiverModeFlag),
		})
		if err != nil {
			log.Fatalf("rate benchmark failed: %v", err)
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(b))
		if !res.Conserved {
			os.Exit(3)
		}
	case "scenario":
		res, err := batchproto.RunScenarioComparison(ctx, batchproto.ScenarioProtoConfig{
			Scenario:     qualification.ScenarioID(*scenarioFlag),
			Strategy:     strategy,
			ReceiverMode: batchproto.ReceiverMode(*receiverModeFlag),
			EvidenceDir:  *evidenceDir,
			RepoRoot:     *repoRoot,
			WorkDir:      *workDir,
			OptIn:        *optIn,
		})
		if err != nil {
			log.Fatalf("scenario prototype failed: %v", err)
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(b))
		if !res.ConservationValid {
			os.Exit(3)
		}
	default:
		log.Fatalf("unsupported mode %q", *modeFlag)
	}
}
