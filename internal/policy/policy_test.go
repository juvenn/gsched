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

func TestExplicitPriorityScoring(t *testing.T) {
	t.Run("cheapest strictly prefers lower cost even against more packed or higher-tier node", func(t *testing.T) {
		req := Requirements{
			RequestedGPUs: 1,
			SpotPolicy:    SpotPolicyPreferred,
			CostProfile:   CostProfileCheapest,
		}
		// Empty on-demand node at $0.40/hr vs heavily packed spot node at $0.45/hr.
		cheaper := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierOnDemand, CostPerGPUHour: 0.40}, Usage{UsedGPUs: 0, TotalGPUs: 4})
		pricier := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.45}, Usage{UsedGPUs: 3, TotalGPUs: 4})

		cmp, reason := Compare(req, cheaper, pricier)
		if cmp <= 0 || !strings.Contains(reason, "lower cost") {
			t.Fatalf("expected cheaper node to win on cost, got cmp=%d reason=%q", cmp, reason)
		}
		scores := Score(req, map[string]Evaluation{"cheaper": cheaper, "pricier": pricier})
		if scores["cheaper"] != 100 || scores["pricier"] != 0 {
			t.Fatalf("expected cheapest scores 100 vs 0, got %+v", scores)
		}
	})

	t.Run("ranking stability (IIA): adding expensive outlier node never flips candidate order", func(t *testing.T) {
		req := Requirements{
			RequestedGPUs: 1,
			SpotPolicy:    SpotPolicyPreferred,
			CostProfile:   CostProfileCheapest,
		}
		a := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierOnDemand, CostPerGPUHour: 0.40}, Usage{UsedGPUs: 0, TotalGPUs: 4})
		b := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.45}, Usage{UsedGPUs: 3, TotalGPUs: 4})
		outlier := Evaluate(req, Node{Interconnect: TopologyNVSwitch, PricingTier: PricingTierOnDemand, CostPerGPUHour: 12.00}, Usage{UsedGPUs: 0, TotalGPUs: 8})

		withoutOutlier := Score(req, map[string]Evaluation{"a": a, "b": b})
		withOutlier := Score(req, map[string]Evaluation{"a": a, "b": b, "outlier": outlier})

		if !(withoutOutlier["a"] > withoutOutlier["b"]) {
			t.Fatalf("expected a > b without outlier, got %+v", withoutOutlier)
		}
		if !(withOutlier["a"] > withOutlier["b"] && withOutlier["b"] > withOutlier["outlier"]) {
			t.Fatalf("adding outlier flipped ordering: %+v", withOutlier)
		}
	})

	t.Run("balanced protects high-end hosts for 1-GPU pods and picks lower cost for multi-GPU pods", func(t *testing.T) {
		req1GPU := Requirements{RequestedGPUs: 1, SpotPolicy: SpotPolicyForbidden, CostProfile: CostProfileBalanced}
		pcie := Evaluate(req1GPU, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierOnDemand, CostPerGPUHour: 0.70}, Usage{UsedGPUs: 0, TotalGPUs: 4})
		nvswitch := Evaluate(req1GPU, Node{Interconnect: TopologyNVSwitch, PricingTier: PricingTierOnDemand, CostPerGPUHour: 0.60}, Usage{UsedGPUs: 0, TotalGPUs: 8})

		cmp, reason := Compare(req1GPU, pcie, nvswitch)
		if cmp <= 0 || !strings.Contains(reason, "fragmentation") {
			t.Fatalf("expected balanced 1-GPU to protect nvswitch host, got cmp=%d reason=%q", cmp, reason)
		}

		req4GPU := Requirements{RequestedGPUs: 4, MinTopology: TopologyNVLink, SpotPolicy: SpotPolicyForbidden, CostProfile: CostProfileBalanced}
		a100 := Evaluate(req4GPU, Node{Interconnect: TopologyNVLink, PricingTier: PricingTierOnDemand, CostPerGPUHour: 2.80}, Usage{UsedGPUs: 0, TotalGPUs: 8})
		h100 := Evaluate(req4GPU, Node{Interconnect: TopologyNVSwitch, PricingTier: PricingTierOnDemand, CostPerGPUHour: 3.90}, Usage{UsedGPUs: 0, TotalGPUs: 8})

		cmp, reason = Compare(req4GPU, a100, h100)
		if cmp <= 0 || !strings.Contains(reason, "lower cost") {
			t.Fatalf("expected balanced 4-GPU to pick cheaper A100 over H100, got cmp=%d reason=%q", cmp, reason)
		}
	})

	t.Run("performance prefers nvswitch over nvlink for multi-GPU pods regardless of cost", func(t *testing.T) {
		req4GPU := Requirements{RequestedGPUs: 4, MinTopology: TopologyNVLink, SpotPolicy: SpotPolicyForbidden, CostProfile: CostProfilePerformance}
		a100 := Evaluate(req4GPU, Node{Interconnect: TopologyNVLink, PricingTier: PricingTierOnDemand, CostPerGPUHour: 2.80}, Usage{UsedGPUs: 0, TotalGPUs: 8})
		h100 := Evaluate(req4GPU, Node{Interconnect: TopologyNVSwitch, PricingTier: PricingTierOnDemand, CostPerGPUHour: 3.90}, Usage{UsedGPUs: 0, TotalGPUs: 8})

		cmp, reason := Compare(req4GPU, h100, a100)
		if cmp <= 0 || !strings.Contains(reason, "interconnect") {
			t.Fatalf("expected performance 4-GPU to prefer H100 nvswitch, got cmp=%d reason=%q", cmp, reason)
		}
	})

	t.Run("ties receive identical scores and bin-packing breaks cost+topology ties", func(t *testing.T) {
		req := Requirements{RequestedGPUs: 1, SpotPolicy: SpotPolicyPreferred, CostProfile: CostProfileCheapest}
		empty1 := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.28}, Usage{UsedGPUs: 0, TotalGPUs: 4})
		empty2 := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.28}, Usage{UsedGPUs: 0, TotalGPUs: 4})
		packed := Evaluate(req, Node{Interconnect: TopologyPCIe, PricingTier: PricingTierSpot, CostPerGPUHour: 0.28}, Usage{UsedGPUs: 1, TotalGPUs: 4})

		tiedScores := Score(req, map[string]Evaluation{"e1": empty1, "e2": empty2})
		if tiedScores["e1"] != 100 || tiedScores["e2"] != 100 {
			t.Fatalf("expected tied nodes to both score 100, got %+v", tiedScores)
		}

		scores := Score(req, map[string]Evaluation{"e1": empty1, "e2": empty2, "packed": packed})
		if scores["packed"] != 100 || scores["e1"] != 0 || scores["e2"] != 0 {
			t.Fatalf("expected packed=100 and tied empties=0, got %+v", scores)
		}
		if !strings.Contains(packed.Explain(), "cost=$0.28/gpu-hr") {
			t.Fatalf("unexpected Explain(): %q", packed.Explain())
		}
	})
}
