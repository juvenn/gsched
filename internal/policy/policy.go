package policy

import (
	"fmt"
	"math"
	"sort"
)

const (
	ReasonCostSavings     = "cost-savings"
	ReasonDefragmentation = "defragmentation"

	floatEps = 1e-9
)

// Decision is the outcome of a binary policy check.
// Reason is always populated when Allowed is false; when Allowed is true it may be empty
// on hot paths.
type Decision struct {
	Allowed bool
	Reason  string
}

// Match checks whether node satisfies a workload's hard GPU requirements.
func Match(req Requirements, node Node) Decision {
	if node.VRAMGB < req.MinVRAMGB {
		return Decision{
			Allowed: false,
			Reason:  fmt.Sprintf("node GPU VRAM %dGB < required %dGB", node.VRAMGB, req.MinVRAMGB),
		}
	}
	if !req.AllowsModel(node.Model) {
		return Decision{
			Allowed: false,
			Reason:  fmt.Sprintf("node GPU model %q not in allowed models", node.Model),
		}
	}
	if node.Interconnect.Rank() < req.MinTopology.Rank() {
		return Decision{
			Allowed: false,
			Reason:  fmt.Sprintf("node interconnect %q does not meet required topology %q", node.Interconnect, req.MinTopology),
		}
	}

	switch req.SpotPolicy {
	case SpotPolicyForbidden:
		if node.PricingTier == PricingTierSpot {
			return Decision{Allowed: false, Reason: "spot nodes are forbidden by workload spot-policy"}
		}
	case SpotPolicyRequired:
		if node.PricingTier != PricingTierSpot {
			return Decision{
				Allowed: false,
				Reason:  fmt.Sprintf("node pricing tier %q does not satisfy required spot-policy", node.PricingTier),
			}
		}
	}

	return Decision{Allowed: true}
}

// Evaluation holds per-node GPU attributes and priority-ready metrics for ranking candidate nodes.
type Evaluation struct {
	CostPerGPUHour float64
	Interconnect   Topology
	PricingTier    PricingTier
	TotalGPUs      int64
	BinPackRatio   float64 // Post-placement GPU utilization in [0, 1].
	TopologyFit    int     // Higher is better for the workload's GPU count.
	TierFit        int     // Higher is better for the workload's spot policy.
}

// Explain formats a human-readable summary of an Evaluation for logs, dry-runs, and tests.
func (e Evaluation) Explain() string {
	return fmt.Sprintf("cost=$%.2f/gpu-hr interconnect=%s tier=%s binpack=%.0f%%",
		e.CostPerGPUHour, e.Interconnect, e.PricingTier, e.BinPackRatio*100)
}

// Evaluate computes the node-local GPU evaluation for placing req onto node given current GPU usage.
func Evaluate(req Requirements, node Node, usage Usage) Evaluation {
	return Evaluation{
		CostPerGPUHour: node.CostPerGPUHour,
		Interconnect:   node.Interconnect,
		PricingTier:    node.PricingTier,
		TotalGPUs:      usage.TotalGPUs,
		BinPackRatio:   binPackRatio(usage.UsedGPUs, req.RequestedGPUs, usage.TotalGPUs),
		TopologyFit:    topologyFitRank(req.RequestedGPUs, usage.TotalGPUs, node.Interconnect),
		TierFit:        pricingTierRank(req.SpotPolicy, node.PricingTier),
	}
}

// Compare compares two candidate evaluations under req's explicit priority order.
// It returns >0 if a is preferred over b, <0 if b is preferred over a, and 0 if they are equivalent,
// along with a concise explanation of the deciding priority.
//
// Priority orders (Option A):
//   - cheapest:    cost -> topologyFit -> binPack -> pricingTier
//   - balanced:    (1-GPU) topologyFit -> cost -> binPack -> pricingTier
//                  (>=2-GPU) cost -> topologyFit -> binPack -> pricingTier
//   - performance: topologyFit -> cost -> binPack -> pricingTier
func Compare(req Requirements, a, b Evaluation) (int, string) {
	topologyFirst := req.CostProfile == CostProfilePerformance ||
		(req.CostProfile != CostProfileCheapest && req.RequestedGPUs <= 1)

	if topologyFirst {
		if cmp, reason := compareTopology(req.RequestedGPUs, a, b); cmp != 0 {
			return cmp, reason
		}
		if cmp, reason := compareCost(a, b); cmp != 0 {
			return cmp, reason
		}
	} else {
		if cmp, reason := compareCost(a, b); cmp != 0 {
			return cmp, reason
		}
		if cmp, reason := compareTopology(req.RequestedGPUs, a, b); cmp != 0 {
			return cmp, reason
		}
	}

	if cmp, reason := compareBinPack(a, b); cmp != 0 {
		return cmp, reason
	}
	if cmp, reason := compareTier(a, b); cmp != 0 {
		return cmp, reason
	}
	return 0, "equal priority across all dimensions"
}

// Score encodes the explicit lexicographic priority order of evaluations into Kubernetes'
// [0, 100] integer score range. Equivalent candidates receive identical scores, and relative
// ordering between any two candidates is independent of irrelevant outlier candidates.
func Score(req Requirements, evaluations map[string]Evaluation) map[string]int64 {
	out := make(map[string]int64, len(evaluations))
	if len(evaluations) == 0 {
		return out
	}

	names := make([]string, 0, len(evaluations))
	for name := range evaluations {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		cmp, _ := Compare(req, evaluations[names[i]], evaluations[names[j]])
		if cmp != 0 {
			return cmp > 0 // best first
		}
		return names[i] < names[j]
	})

	// Group tied candidates into equivalence ranks 0 .. numRanks-1.
	ranks := make([]int, len(names))
	numRanks := 1
	for i := 1; i < len(names); i++ {
		cmp, _ := Compare(req, evaluations[names[i-1]], evaluations[names[i]])
		if cmp != 0 {
			numRanks++
		}
		ranks[i] = numRanks - 1
	}

	if numRanks == 1 {
		for _, name := range names {
			out[name] = 100
		}
		return out
	}

	denom := float64(numRanks - 1)
	for i, name := range names {
		score := math.Round(100.0 * float64(numRanks-1-ranks[i]) / denom)
		out[name] = int64(clamp(score, 0, 100))
	}
	return out
}

// MoveThresholds configures when moving a running workload to an alternative node is worthwhile.
type MoveThresholds struct {
	MinSavingsPercent   float64
	DefragmentSingleGPU bool
}

// MoveDecision explains whether moving a workload from current to alternative is worthwhile.
type MoveDecision struct {
	Allowed          bool
	Code             string
	Reason           string
	HourlySavingsUSD float64
	SavingsPercent   float64
}

// WorthMoving evaluates whether moving a workload from current to alternative satisfies
// cost-savings or single-GPU defragmentation thresholds.
func WorthMoving(req Requirements, current, alternative Node, thresholds MoveThresholds) MoveDecision {
	curCost := current.CostPerGPUHour
	altCost := alternative.CostPerGPUHour
	var savingsPct float64
	if curCost > 0 && altCost < curCost {
		savingsPct = (curCost - altCost) / curCost * 100.0
	}
	hourlySavings := (curCost - altCost) * float64(req.RequestedGPUs)
	if hourlySavings < 0 {
		hourlySavings = 0
	}

	if savingsPct >= thresholds.MinSavingsPercent && hourlySavings > 0 {
		return MoveDecision{
			Allowed:          true,
			Code:             ReasonCostSavings,
			Reason:           fmt.Sprintf("saves %.1f%% ($%.2f/hr) >= %.1f%% threshold", savingsPct, hourlySavings, thresholds.MinSavingsPercent),
			HourlySavingsUSD: hourlySavings,
			SavingsPercent:   savingsPct,
		}
	}

	isHighEndInterconnect := current.Interconnect == TopologyNVLink || current.Interconnect == TopologyNVSwitch
	if thresholds.DefragmentSingleGPU && req.RequestedGPUs == 1 && isHighEndInterconnect &&
		alternative.Interconnect == TopologyPCIe && altCost <= curCost {
		return MoveDecision{
			Allowed:          true,
			Code:             ReasonDefragmentation,
			Reason:           fmt.Sprintf("moves 1-GPU workload off %s onto pcie without increasing cost", current.Interconnect),
			HourlySavingsUSD: hourlySavings,
			SavingsPercent:   savingsPct,
		}
	}

	return MoveDecision{
		Allowed:          false,
		Reason:           fmt.Sprintf("savings %.1f%% below %.1f%% threshold and not a defragmentation move", savingsPct, thresholds.MinSavingsPercent),
		HourlySavingsUSD: hourlySavings,
		SavingsPercent:   savingsPct,
	}
}

func compareCost(a, b Evaluation) (int, string) {
	if math.Abs(a.CostPerGPUHour-b.CostPerGPUHour) <= floatEps {
		return 0, ""
	}
	if a.CostPerGPUHour < b.CostPerGPUHour {
		return 1, fmt.Sprintf("lower cost ($%.2f < $%.2f/gpu-hr)", a.CostPerGPUHour, b.CostPerGPUHour)
	}
	return -1, fmt.Sprintf("higher cost ($%.2f > $%.2f/gpu-hr)", a.CostPerGPUHour, b.CostPerGPUHour)
}

func compareTopology(requestedGPUs int64, a, b Evaluation) (int, string) {
	if a.TopologyFit == b.TopologyFit {
		return 0, ""
	}
	if requestedGPUs >= 2 {
		if a.TopologyFit > b.TopologyFit {
			return 1, fmt.Sprintf("better multi-GPU interconnect (%s > %s)", a.Interconnect, b.Interconnect)
		}
		return -1, fmt.Sprintf("worse multi-GPU interconnect (%s < %s)", a.Interconnect, b.Interconnect)
	}
	if a.TopologyFit > b.TopologyFit {
		return 1, fmt.Sprintf("protects %s host from 1-GPU fragmentation (%s preferred)", b.Interconnect, a.Interconnect)
	}
	return -1, fmt.Sprintf("avoids fragmenting %s host (%s preferred)", a.Interconnect, b.Interconnect)
}

func compareBinPack(a, b Evaluation) (int, string) {
	if math.Abs(a.BinPackRatio-b.BinPackRatio) <= floatEps {
		return 0, ""
	}
	if a.BinPackRatio > b.BinPackRatio {
		return 1, fmt.Sprintf("higher GPU bin-packing (%.0f%% > %.0f%%)", a.BinPackRatio*100, b.BinPackRatio*100)
	}
	return -1, fmt.Sprintf("lower GPU bin-packing (%.0f%% < %.0f%%)", a.BinPackRatio*100, b.BinPackRatio*100)
}

func compareTier(a, b Evaluation) (int, string) {
	if a.TierFit == b.TierFit {
		return 0, ""
	}
	if a.TierFit > b.TierFit {
		return 1, fmt.Sprintf("preferred pricing tier (%s > %s)", a.PricingTier, b.PricingTier)
	}
	return -1, fmt.Sprintf("less preferred pricing tier (%s < %s)", a.PricingTier, b.PricingTier)
}

func topologyFitRank(requestedGPUs, totalGPUs int64, interconnect Topology) int {
	if requestedGPUs >= 2 {
		switch interconnect {
		case TopologyNVSwitch:
			return 3
		case TopologyNVLink:
			return 2
		case TopologyPCIe:
			return 1
		default:
			return 0
		}
	}

	// Single-GPU pod: prefer PCIe and protect large NVLink/NVSwitch hosts from fragmentation.
	switch interconnect {
	case TopologyPCIe:
		return 3
	case TopologyNVLink:
		if totalGPUs >= 8 {
			return 1
		}
		return 2
	case TopologyNVSwitch:
		return 0
	default:
		return 0
	}
}

func binPackRatio(usedGPUs, requestedGPUs, totalGPUs int64) float64 {
	if totalGPUs <= 0 {
		return 0
	}
	return clamp(float64(usedGPUs+requestedGPUs)/float64(totalGPUs), 0, 1)
}

func pricingTierRank(spotPolicy SpotPolicy, tier PricingTier) int {
	switch spotPolicy {
	case SpotPolicyPreferred:
		switch tier {
		case PricingTierSpot:
			return 3
		case PricingTierReserved:
			return 2
		case PricingTierOnDemand:
			return 1
		}
	case SpotPolicyForbidden:
		switch tier {
		case PricingTierReserved:
			return 2
		case PricingTierOnDemand:
			return 1
		}
	case SpotPolicyRequired:
		if tier == PricingTierSpot {
			return 1
		}
	}
	return 0
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
