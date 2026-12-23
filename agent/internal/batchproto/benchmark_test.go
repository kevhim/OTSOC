package batchproto

import (
	"context"
	"testing"
	"time"
)

func TestBatchProto_RateSmokeAllStrategies(t *testing.T) {
	strategies := []StrategyKind{StrategyBaseline, StrategyA, StrategyB, StrategyC}
	for _, strat := range strategies {
		t.Run(string(strat)+"_20eps", func(t *testing.T) {
			res, err := RunRateBenchmark(context.Background(), RateBenchConfig{
				Strategy:              strat,
				TargetEPS:             20,
				Duration:              2 * time.Second,
				PositiveFindingEveryN: 20,
				ForwardScanStatuses:   true,
			})
			if err != nil {
				t.Fatalf("RunRateBenchmark(%s) failed: %v", strat, err)
			}
			if !res.Conserved {
				t.Fatalf("RunRateBenchmark(%s) failed conservation: %+v", strat, res)
			}
			t.Logf("strategy=%s eps=%.1f commits=%d tx_per_ev=%.3f p50=%.3fms p95=%.3fms rec=%.3fms",
				res.Strategy, res.AchievedEPS, res.CommitCount, res.TxPerEvent,
				res.CommitLatencyP50Ms, res.CommitLatencyP95Ms, res.RecoveryTimeMs)
		})
	}
}

func TestBatchProto_StrategyCSaturatingBurstsAndQuotaPreserved(t *testing.T) {
	res, err := RunRateBenchmark(context.Background(), RateBenchConfig{
		Strategy:              StrategyC,
		TargetEPS:             200,
		Duration:              3 * time.Second,
		PositiveFindingEveryN: 10,
		ForwardScanStatuses:   true,
	})
	if err != nil {
		t.Fatalf("200 eps burst failed: %v", err)
	}
	if !res.Conserved || res.TxPerEvent >= 0.30 {
		t.Fatalf("expected conserved & strongly batched Strategy C at 200 eps, got conserved=%v tx_per_ev=%.3f (%+v)",
			res.Conserved, res.TxPerEvent, res)
	}
}
