package plugin

import (
	"math"

	"gsched/pkg/api"
)

// scoreWeights holds the relative weights of the 4 scoring dimensions (summing to 1.0).
type scoreWeights struct {
	cost        float64
	topology    float64
	binPack     float64
	pricingTier float64
}

func weightsForProfile(profile api.CostProfile) scoreWeights {
	switch profile {
	case api.CostProfileCheapest:
		return scoreWeights{cost: 0.50, topology: 0.10, binPack: 0.20, pricingTier: 0.20}
	case api.CostProfilePerformance:
		return scoreWeights{cost: 0.15, topology: 0.55, binPack: 0.15, pricingTier: 0.15}
	default: // balanced
		return scoreWeights{cost: 0.35, topology: 0.30, binPack: 0.20, pricingTier: 0.15}
	}
}

// costScore computes a relative [0, 100] cost efficiency score across feasible nodes.
// The cheapest feasible node receives 100; the most expensive receives 0.
func costScore(cost, minCost, maxCost float64) float64 {
	if maxCost <= minCost {
		return 100
	}
	return clampScore(100.0 * (maxCost - cost) / (maxCost - minCost))
}

// topologyScore evaluates intra-node interconnect fit and anti-fragmentation.
func topologyScore(requestedGPUs, totalGPUs int64, interconnect api.Topology) float64 {
	if requestedGPUs >= 2 {
		switch interconnect {
		case api.TopologyNVSwitch:
			return 100
		case api.TopologyNVLink:
			return 70
		case api.TopologyPCIe:
			return 20
		default:
			return 0
		}
	}

	// Single-GPU pod: penalize high-end multi-GPU interconnects to avoid fragmentation.
	switch interconnect {
	case api.TopologyPCIe:
		return 100
	case api.TopologyNVLink:
		if totalGPUs >= 8 {
			return 20
		}
		return 40
	case api.TopologyNVSwitch:
		return 10
	default:
		return 0
	}
}

// binPackScore rewards higher post-placement GPU utilization on a node.
func binPackScore(usedGPUs, requestedGPUs, totalGPUs int64) float64 {
	if totalGPUs <= 0 {
		return 0
	}
	return clampScore(100.0 * float64(usedGPUs+requestedGPUs) / float64(totalGPUs))
}

// pricingTierScore rewards matching the pod's spot policy against the node's billing tier.
func pricingTierScore(policy api.SpotPolicy, tier api.PricingTier) float64 {
	switch policy {
	case api.SpotPolicyPreferred:
		switch tier {
		case api.PricingTierSpot:
			return 100
		case api.PricingTierReserved:
			return 70
		case api.PricingTierOnDemand:
			return 40
		}
	case api.SpotPolicyForbidden:
		switch tier {
		case api.PricingTierReserved:
			return 100
		case api.PricingTierOnDemand:
			return 60
		}
	case api.SpotPolicyRequired:
		if tier == api.PricingTierSpot {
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
