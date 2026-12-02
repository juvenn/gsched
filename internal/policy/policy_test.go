package policy

import (
	"strings"
	"testing"
)

func TestMatch(t *testing.T) {
	baseNode := Node{
		Model:          "A100",
		VRAMGB:         80,
		Interconnect:   TopologyNVLink,
		PricingTier:    PricingTierOnDemand,
		CostPerGPUHour: 2.50,
	}

	tests := []struct {
		name      string
		req       Requirements
		node      Node
		wantAllow bool
		wantSub   string
	}{
		{
			name:      "matches when all constraints satisfied",
			req:       Requirements{RequestedGPUs: 2, MinVRAMGB: 80, MinTopology: TopologyNVLink, SpotPolicy: SpotPolicyForbidden},
			node:      baseNode,
			wantAllow: true,
		},
		{
			name:      "rejects insufficient VRAM",
			req:       Requirements{RequestedGPUs: 1, MinVRAMGB: 96, MinTopology: TopologyAny, SpotPolicy: SpotPolicyForbidden},
			node:      baseNode,
			wantAllow: false,
			wantSub:   "VRAM",
		},
		{
			name:      "rejects disallowed model",
			req:       Requirements{RequestedGPUs: 1, AllowedModels: map[string]struct{}{"h100": {}}, MinTopology: TopologyAny, SpotPolicy: SpotPolicyForbidden},
			node:      baseNode,
			wantAllow: false,
			wantSub:   "model",
		},
		{
			name:      "rejects insufficient interconnect",
			req:       Requirements{RequestedGPUs: 4, MinTopology: TopologyNVSwitch, SpotPolicy: SpotPolicyForbidden},
			node:      baseNode,
			wantAllow: false,
			wantSub:   "interconnect",
		},
		{
			name:      "rejects spot when forbidden",
			req:       Requirements{RequestedGPUs: 1, MinTopology: TopologyAny, SpotPolicy: SpotPolicyForbidden},
			node:      Node{Model: "L4", VRAMGB: 24, Interconnect: TopologyPCIe, PricingTier: PricingTierSpot},
			wantAllow: false,
			wantSub:   "forbidden",
		},
		{
			name:      "rejects non-spot when required",
			req:       Requirements{RequestedGPUs: 1, MinTopology: TopologyAny, SpotPolicy: SpotPolicyRequired},
			node:      baseNode,
			wantAllow: false,
			wantSub:   "required",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Match(tc.req, tc.node)
			if got.Allowed != tc.wantAllow {
				t.Fatalf("Match() Allowed=%v, want %v (reason=%q)", got.Allowed, tc.wantAllow, got.Reason)
			}
			if !tc.wantAllow && !strings.Contains(got.Reason, tc.wantSub) {
				t.Fatalf("Match() Reason=%q, want substring %q", got.Reason, tc.wantSub)
			}
		})
	}
}

func TestWorthMoving(t *testing.T) {
	thresholds := MoveThresholds{MinSavingsPercent: 20, DefragmentSingleGPU: true}

	t.Run("approves cost savings above threshold", func(t *testing.T) {
		req := Requirements{RequestedGPUs: 2}
		cur := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 1.00}
		alt := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 0.50}

		got := WorthMoving(req, cur, alt, thresholds)
		if !got.Allowed || got.Code != ReasonCostSavings || got.HourlySavingsUSD != 1.00 || got.SavingsPercent != 50 {
			t.Fatalf("unexpected decision: %+v", got)
		}
		if got.Reason == "" {
			t.Fatalf("expected non-empty Reason")
		}
	})

	t.Run("rejects savings below threshold without defrag", func(t *testing.T) {
		req := Requirements{RequestedGPUs: 1}
		cur := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 1.00}
		alt := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 0.90}

		got := WorthMoving(req, cur, alt, thresholds)
		if got.Allowed || got.Reason == "" {
			t.Fatalf("expected rejection with reason, got %+v", got)
		}
	})

	t.Run("approves single-GPU defragmentation at equal cost", func(t *testing.T) {
		req := Requirements{RequestedGPUs: 1}
		cur := Node{Interconnect: TopologyNVSwitch, CostPerGPUHour: 1.00}
		alt := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 1.00}

		got := WorthMoving(req, cur, alt, thresholds)
		if !got.Allowed || got.Code != ReasonDefragmentation {
			t.Fatalf("expected defragmentation approval, got %+v", got)
		}
	})

	t.Run("rejects defragmentation when alternative is more expensive", func(t *testing.T) {
		req := Requirements{RequestedGPUs: 1}
		cur := Node{Interconnect: TopologyNVLink, CostPerGPUHour: 1.00}
		alt := Node{Interconnect: TopologyPCIe, CostPerGPUHour: 1.10}

		got := WorthMoving(req, cur, alt, thresholds)
		if got.Allowed {
			t.Fatalf("expected rejection when defrag target costs more, got %+v", got)
		}
	})
}

func TestEvaluateAndScore(t *testing.T) {
	req := Requirements{
		RequestedGPUs: 1,
		SpotPolicy:    SpotPolicyPreferred,
		CostProfile:   CostProfileCheapest,
	}
	evals := map[string]Evaluation{
		"od":   Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierOnDemand, CostPerGPUHour: 0.70}, Usage{UsedGPUs: 0, TotalGPUs: 4}),
		"spot": Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.28}, Usage{UsedGPUs: 1, TotalGPUs: 4}),
	}
	scores := Score(req, evals)
	if scores["spot"] <= scores["od"] {
		t.Fatalf("expected spot (%d) > on-demand (%d)", scores["spot"], scores["od"])
	}
	if !strings.Contains(evals["spot"].Explain(), "cost=$0.28/gpu-hr") {
		t.Fatalf("unexpected Explain(): %q", evals["spot"].Explain())
	}
}
