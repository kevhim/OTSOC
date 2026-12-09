package qualification

import (
	"fmt"
	"time"
)

// ScenarioID identifies one of the six documented Phase 4 low-spec acceptance scenarios.
type ScenarioID string

const (
	ScenarioIdle1h             ScenarioID = "idle_1h"
	ScenarioSustained2h        ScenarioID = "sustained_2h"
	ScenarioStandardBurst15m   ScenarioID = "standard_burst_15m"
	ScenarioExtremeBurst5m     ScenarioID = "extreme_burst_5m"
	ScenarioOfflineReconnect4h ScenarioID = "offline_reconnect_4h"
	ScenarioPositiveYaraX30m   ScenarioID = "positive_yarax_30m"

	// EventSourceClassificationSynthetic labels synthetic CanonicalEvent generation transparently.
	EventSourceClassificationSynthetic = "synthetic_pipeline_traffic"
	// MaxHardDuration prevents any qualification run from exceeding the longest documented scenario plus shutdown headroom.
	MaxHardDuration = 4*time.Hour + 5*time.Minute
)

// RateWindow defines a deterministic traffic rate interval within a scenario.
type RateWindow struct {
	Name       string        `json:"name"`
	Start      time.Duration `json:"start_offset"`
	End        time.Duration `json:"end_offset"`
	TargetEPS  int           `json:"target_eps"`
	IsBurst    bool          `json:"is_burst"`
	BurstIndex int           `json:"burst_index,omitempty"`
	Offline    bool          `json:"offline"`
}

// ScenarioSpec defines a documented Phase 4 scenario without converting proposed targets into production approvals.
type ScenarioSpec struct {
	ID                         ScenarioID    `json:"id"`
	Title                      string        `json:"title"`
	RequiredDuration           time.Duration `json:"required_duration"`
	ExpectedGeneratedEvents    uint64        `json:"expected_generated_events"`
	RequiresNativeYaraX        bool          `json:"requires_native_yarax"`
	RequiresCentralDBVerify    bool          `json:"requires_central_db_verify"`
	ProposedPeakCPUPercent     float64       `json:"proposed_peak_cpu_percent"`
	ProposedRSSBudgetBytes     uint64        `json:"proposed_rss_budget_bytes"`
	ProposedThresholdsApproved bool          `json:"proposed_thresholds_approved"`
	Windows                    []RateWindow  `json:"windows"`
}

// LookupScenario returns the exact documented specification for scenarioID.
func LookupScenario(id ScenarioID) (ScenarioSpec, error) {
	switch id {
	case ScenarioIdle1h:
		return ScenarioSpec{
			ID:                         ScenarioIdle1h,
			Title:                      "Scenario 1 - Extended Idle",
			RequiredDuration:           1 * time.Hour,
			ExpectedGeneratedEvents:    0,
			ProposedPeakCPUPercent:     0.5,
			ProposedRSSBudgetBytes:     100 * 1000 * 1000,
			ProposedThresholdsApproved: false,
			Windows: []RateWindow{
				{Name: "idle_1h", Start: 0, End: 1 * time.Hour, TargetEPS: 0},
			},
		}, nil
	case ScenarioSustained2h:
		return ScenarioSpec{
			ID:                         ScenarioSustained2h,
			Title:                      "Scenario 2 - Sustained Load",
			RequiredDuration:           2 * time.Hour,
			ExpectedGeneratedEvents:    144000,
			ProposedPeakCPUPercent:     5.0,
			ProposedRSSBudgetBytes:     80 * 1000 * 1000, // Note: stricter sustained 80 MB target alongside general 100 MB budget
			ProposedThresholdsApproved: false,
			Windows: []RateWindow{
				{Name: "sustained_20eps", Start: 0, End: 2 * time.Hour, TargetEPS: 20},
			},
		}, nil
	case ScenarioStandardBurst15m:
		// 10 bursts of 100 eps x 30s with 60s recovery intervals fits in 15m (10*90s = 900s = 15m).
		windows := make([]RateWindow, 0, 20)
		var cursor time.Duration
		for i := 1; i <= 10; i++ {
			windows = append(windows, RateWindow{
				Name:       fmt.Sprintf("burst_%d", i),
				Start:      cursor,
				End:        cursor + 30*time.Second,
				TargetEPS:  100,
				IsBurst:    true,
				BurstIndex: i,
			})
			cursor += 30 * time.Second
			windows = append(windows, RateWindow{
				Name:       fmt.Sprintf("recovery_%d", i),
				Start:      cursor,
				End:        cursor + 60*time.Second,
				TargetEPS:  0,
				BurstIndex: i,
			})
			cursor += 60 * time.Second
		}
		return ScenarioSpec{
			ID:                         ScenarioStandardBurst15m,
			Title:                      "Scenario 3 - Standard Burst Stress",
			RequiredDuration:           15 * time.Minute,
			ExpectedGeneratedEvents:    30000,
			ProposedPeakCPUPercent:     20.0,
			ProposedRSSBudgetBytes:     100 * 1000 * 1000,
			ProposedThresholdsApproved: false,
			Windows:                    windows,
		}, nil
	case ScenarioExtremeBurst5m:
		// Full 5m (300s): 10s baseline -> 3 bursts (200 eps x 10s) with full 60s gaps -> 140s recovery tail.
		return ScenarioSpec{
			ID:                         ScenarioExtremeBurst5m,
			Title:                      "Scenario 4 - Extreme Stress Burst",
			RequiredDuration:           5 * time.Minute,
			ExpectedGeneratedEvents:    6000,
			ProposedPeakCPUPercent:     30.0,
			ProposedRSSBudgetBytes:     100 * 1000 * 1000,
			ProposedThresholdsApproved: false,
			Windows: []RateWindow{
				{Name: "baseline_pre", Start: 0, End: 10 * time.Second, TargetEPS: 0},
				{Name: "burst_1", Start: 10 * time.Second, End: 20 * time.Second, TargetEPS: 200, IsBurst: true, BurstIndex: 1},
				{Name: "gap_1", Start: 20 * time.Second, End: 80 * time.Second, TargetEPS: 0, BurstIndex: 1},
				{Name: "burst_2", Start: 80 * time.Second, End: 90 * time.Second, TargetEPS: 200, IsBurst: true, BurstIndex: 2},
				{Name: "gap_2", Start: 90 * time.Second, End: 150 * time.Second, TargetEPS: 0, BurstIndex: 2},
				{Name: "burst_3", Start: 150 * time.Second, End: 160 * time.Second, TargetEPS: 200, IsBurst: true, BurstIndex: 3},
				{Name: "recovery_tail", Start: 160 * time.Second, End: 300 * time.Second, TargetEPS: 0, BurstIndex: 3},
			},
		}, nil
	case ScenarioOfflineReconnect4h:
		return ScenarioSpec{
			ID:                         ScenarioOfflineReconnect4h,
			Title:                      "Scenario 5 - Extended Offline and Reconnect",
			RequiredDuration:           4 * time.Hour,
			ExpectedGeneratedEvents:    144000, // 2h offline @ 10 eps (72,000) + 2h online @ 10 eps while draining
			RequiresCentralDBVerify:    true,
			ProposedPeakCPUPercent:     20.0,
			ProposedRSSBudgetBytes:     100 * 1000 * 1000,
			ProposedThresholdsApproved: false,
			Windows: []RateWindow{
				{Name: "offline_2h", Start: 0, End: 2 * time.Hour, TargetEPS: 10, Offline: true},
				{Name: "reconnect_drain_2h", Start: 2 * time.Hour, End: 4 * time.Hour, TargetEPS: 10, Offline: false},
			},
		}, nil
	case ScenarioPositiveYaraX30m:
		return ScenarioSpec{
			ID:                         ScenarioPositiveYaraX30m,
			Title:                      "Scenario 6 - Positive YARA-X Detection Stress",
			RequiredDuration:           30 * time.Minute,
			ExpectedGeneratedEvents:    9000,
			RequiresNativeYaraX:        true,
			ProposedPeakCPUPercent:     20.0,
			ProposedRSSBudgetBytes:     100 * 1000 * 1000,
			ProposedThresholdsApproved: false,
			Windows: []RateWindow{
				{Name: "yarax_positive_5eps", Start: 0, End: 30 * time.Minute, TargetEPS: 5},
			},
		}, nil
	default:
		return ScenarioSpec{}, fmt.Errorf("unknown qualification scenario %q", id)
	}
}
