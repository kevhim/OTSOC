//go:build qualification

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"syscall"
	"time"

	"redcyberfox/agent/internal/qualification"
)

func selfBinarySHA256() (string, string) {
	exe, err := os.Executable()
	if err != nil {
		return "", ""
	}
	f, err := os.Open(exe)
	if err != nil {
		return exe, ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return exe, ""
	}
	return exe, hex.EncodeToString(h.Sum(nil))
}

func buildProvenance() (string, bool) {
	rev := "unknown"
	dirty := true
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.modified":
				dirty = (s.Value == "true")
			}
		}
	}
	return rev, dirty
}

func main() {
	scenarioFlag := flag.String("scenario", "", "Scenario ID (e.g., extreme_burst_5m, standard_burst_15m)")
	evidenceDir := flag.String("evidence-dir", "", "Mandatory external evidence root outside repo")
	repoRoot := flag.String("repo-root", "", "Repository root path to enforce external evidence isolation")
	workDir := flag.String("work-dir", "", "Optional isolated working directory for temporary SQLite DB")
	optIn := flag.Bool("opt-in", false, "Explicit opt-in acknowledgment")
	interval := flag.Duration("interval", 1*time.Second, "Telemetry sampling interval")
	flag.Parse()

	rev, dirty := buildProvenance()
	exePath, exeSHA := selfBinarySHA256()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := qualification.RunScenario(ctx, qualification.RunConfig{
		Scenario:         qualification.ScenarioID(*scenarioFlag),
		EvidenceDir:      *evidenceDir,
		RepoRoot:         *repoRoot,
		WorkDir:          *workDir,
		OptIn:            *optIn,
		SourceRevision:   rev,
		SourceDirty:      dirty,
		BinaryPath:       exePath,
		BinarySHA256:     exeSHA,
		GoVersion:        runtime.Version(),
		SamplingInterval: *interval,
	})
	if err != nil {
		log.Fatalf("qualification failed before or during execution: %v", err)
	}

	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if res.Outcome == "FAIL" || res.Outcome == "PARTIAL" || res.Outcome == "FAIL_THRESHOLD_EXCEEDED" {
		os.Exit(2)
	}
}
