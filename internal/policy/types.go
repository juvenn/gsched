package policy

import "strings"

// Topology represents the intra-node GPU interconnect tier.
type Topology string

const (
	TopologyAny      Topology = "any"
	TopologyPCIe     Topology = "pcie"
	TopologyNVLink   Topology = "nvlink"
	TopologyNVSwitch Topology = "nvswitch"
)

// Rank returns the ordinal tier of the interconnect for minimum-topology comparisons.
func (t Topology) Rank() int {
	switch t {
	case TopologyAny:
		return 0
	case TopologyPCIe:
		return 1
	case TopologyNVLink:
		return 2
	case TopologyNVSwitch:
		return 3
	default:
		return -1
	}
}

// SpotPolicy controls whether a workload may or should run on spot/preemptible nodes.
type SpotPolicy string

const (
	SpotPolicyForbidden SpotPolicy = "forbidden"
	SpotPolicyPreferred SpotPolicy = "preferred"
	SpotPolicyRequired  SpotPolicy = "required"
)

// CostProfile selects the placement preference preset for a workload.
type CostProfile string

const (
	CostProfileCheapest    CostProfile = "cheapest"
	CostProfileBalanced    CostProfile = "balanced"
	CostProfilePerformance CostProfile = "performance"
)

// PricingTier describes the billing model of a GPU node.
type PricingTier string

const (
	PricingTierSpot     PricingTier = "spot"
	PricingTierOnDemand PricingTier = "on-demand"
	PricingTierReserved PricingTier = "reserved"
)

// Requirements holds the parsed GPU placement requirements for a workload.
type Requirements struct {
	RequestedGPUs int64
	MinVRAMGB     int
	AllowedModels map[string]struct{} // Lowercased model names; empty means any model is allowed.
	MinTopology   Topology
	SpotPolicy    SpotPolicy
	CostProfile   CostProfile
}

// AllowsModel reports whether the given GPU model satisfies the model allowlist.
func (r Requirements) AllowsModel(model string) bool {
	if len(r.AllowedModels) == 0 {
		return true
	}
	_, ok := r.AllowedModels[strings.ToLower(strings.TrimSpace(model))]
	return ok
}

// Node holds the GPU hardware, topology, and pricing attributes of a candidate node.
type Node struct {
	Model          string
	VRAMGB         int
	Interconnect   Topology
	PricingTier    PricingTier
	CostPerGPUHour float64
}

// Usage describes current GPU utilization on a node prior to placing the workload.
type Usage struct {
	UsedGPUs  int64
	TotalGPUs int64
}
