package policy

import (
	"fmt"
	"math"
)

const (
	ReasonCostSavings     = "cost-savings"
	ReasonDefragmentation = "defragmentation"
)

// Decision is the outcome of a binary policy check.
// Reason is always populated when Allowed is false; when Allowed is true it may be empty
// on hot paths and formatted lazily via Explain.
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

// Evaluation holds per-node GPU scoring components prior to cross-node normalization.
type Evaluation struct {
	CostPerGPUHour   float64
	TopologyScore    float64
	BinPackScore     float64
	PricingTierScore float64
}

// Explain formats a human-readable summary of an Evaluation for logs, dry-runs, and tests.
func (e Evaluation) Explain() string {
	return fmt.Sprintf("cost=$%.2f/gpu-hr topo=%.0f binpack=%.0f tier=%.0f",
		e.CostPerGPUHour, e.TopologyScore, e.BinPackScore, e.PricingTierScore)
}

// Evaluate computes the node-local GPU evaluation for placing req onto node given current GPU usage.
func Evaluate(req Requirements, node Node, usage Usage) Evaluation {
	return Evaluation{
		CostPerGPUHour:   node.CostPerGPUHour,
		TopologyScore:    topologyScore(req.RequestedGPUs, usage.TotalGPUs, node.Interconnect),
		BinPackScore:     binPackScore(usage.UsedGPUs, req.RequestedGPUs, usage.TotalGPUs),
		PricingTierScore: pricingTierScore(req.SpotPolicy, node.PricingTier),
	}
}

// Score normalizes candidate evaluations into [0, 100] scores for the given workload requirements.
func Score(req Requirements, evaluations map[string]Evaluation) map[string]int64 {
	out := make(map[string]int64, len(evaluations))
	if len(evaluations) == 0 {
		return out
	}

	minCost := math.Inf(1)
	maxCost := math.Inf(-1)
	for _, ev := range evaluations {
		if ev.CostPerGPUHour < minCost {
			minCost = ev.CostPerGPUHour
		}
		if ev.CostPerGPUHour > maxCost {
			maxCost = ev.CostPerGPUHour
		}
	}

	weights := weightsForProfile(req.CostProfile)
	for name, ev := range evaluations {
		cScore := costScore(ev.CostPerGPUHour, minCost, maxCost)
		out[name] = combineScore(weights, cScore, ev.TopologyScore, ev.BinPackScore, ev.PricingTierScore)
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

type scoreWeights struct {
	cost        float64
	topology    float64
	binPack     float64
	pricingTier float64
}

func weightsForProfile(profile CostProfile) scoreWeights {
	switch profile {
	case CostProfileCheapest:
		return scoreWeights{cost: 0.50, topology: 0.10, binPack: 0.20, pricingTier: 0.20}
	case CostProfilePerformance:
		return scoreWeights{cost: 0.15, topology: 0.55, binPack: 0.15, pricingTier: 0.15}
	default: // balanced
		return scoreWeights{cost: 0.35, topology: 0.30, binPack: 0.20, pricingTier: 0.15}
	}
}

func costScore(cost, minCost, maxCost float64) float64 {
	if maxCost <= minCost {
		return 100
	}
	return clampScore(100.0 * (maxCost - cost) / (maxCost - minCost))
}

func topologyScore(requestedGPUs, totalGPUs int64, interconnect Topology) float64 {
	if requestedGPUs >= 2 {
		switch interconnect {
		case TopologyNVSwitch:
			return 100
		case TopologyNVLink:
			return 70
		case TopologyPCIe:
			return 20
		default:
			return 0
		}
	}

	switch interconnect {
	case TopologyPCIe:
		return 100
	case TopologyNVLink:
		if totalGPUs >= 8 {
			return 20
		}
		return 40
	case TopologyNVSwitch:
		return 10
	default:
		return 0
	}
}

func binPackScore(usedGPUs, requestedGPUs, totalGPUs int64) float64 {
	if totalGPUs <= 0 {
		return 0
	}
	return clampScore(100.0 * float64(usedGPUs+requestedGPUs) / float64(totalGPUs))
}

func pricingTierScore(spotPolicy SpotPolicy, tier PricingTier) float64 {
	switch spotPolicy {
	case SpotPolicyPreferred:
		switch tier {
		case PricingTierSpot:
			return 100
		case PricingTierReserved:
			return 70
		case PricingTierOnDemand:
			return 40
		}
	case SpotPolicyForbidden:
		switch tier {
		case PricingTierReserved:
			return 100
		case PricingTierOnDemand:
			return 60
		}
	case SpotPolicyRequired:
		if tier == PricingTierSpot {
			return 100
		}
	}
	return 0
}

func clampScore(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}

func combineScore(w scoreWeights, cost, topo, binPack, tier float64) int64 {
	total := w.cost*cost + w.topology*topo + w.binPack*binPack + w.pricingTier*tier
	return int64(math.Round(clampScore(total)))
}
