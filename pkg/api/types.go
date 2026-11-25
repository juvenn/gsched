package api

import (
	"strings"

	v1 "k8s.io/api/core/v1"
)

const (
	// ResourceNvidiaGPU is the standard NVIDIA device plugin extended resource name.
	ResourceNvidiaGPU v1.ResourceName = "nvidia.com/gpu"

	// Pod annotations expressing workload GPU scheduling intent.
	AnnotationMinVRAMGB   = "gsched.io/min-vram-gb"
	AnnotationGPUModels   = "gsched.io/gpu-models"
	AnnotationTopology    = "gsched.io/topology"
	AnnotationSpotPolicy  = "gsched.io/spot-policy"
	AnnotationCostProfile = "gsched.io/cost-profile"
	AnnotationRebalance   = "gsched.io/rebalance"

	// Node labels and annotations describing hardware, topology, and pricing.
	LabelGPUModel            = "gsched.io/gpu-model"
	LabelGPUVRAMGB           = "gsched.io/gpu-vram-gb"
	LabelInterconnect        = "gsched.io/interconnect"
	LabelPricingTier         = "gsched.io/pricing-tier"
	AnnotationCostPerGPUHour = "gsched.io/cost-per-gpu-hour"
)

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

// CostProfile selects the scoring weight preset for a workload.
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

// PodGPURequirements holds the parsed GPU scheduling requirements for a Pod.
type PodGPURequirements struct {
	RequestedGPUs int64
	MinVRAMGB     int
	AllowedModels map[string]struct{} // Lowercased model names; empty means any model is allowed.
	MinTopology   Topology
	SpotPolicy    SpotPolicy
	CostProfile   CostProfile
}

// AllowsModel reports whether the given GPU model satisfies the pod's model allowlist.
func (r *PodGPURequirements) AllowsModel(model string) bool {
	if len(r.AllowedModels) == 0 {
		return true
	}
	_, ok := r.AllowedModels[strings.ToLower(strings.TrimSpace(model))]
	return ok
}

// NodeGPUInfo holds the parsed GPU hardware, topology, and pricing metadata for a Node.
type NodeGPUInfo struct {
	Model          string
	VRAMGB         int
	Interconnect   Topology
	PricingTier    PricingTier
	CostPerGPUHour float64
}

// RebalanceAllowed reports whether a Pod permits automated cost/defrag rebalancing.
// Defaults to true unless the Pod explicitly sets gsched.io/rebalance: "false".
func RebalanceAllowed(pod *v1.Pod) bool {
	if pod == nil || len(pod.Annotations) == 0 {
		return true
	}
	raw, ok := pod.Annotations[AnnotationRebalance]
	if !ok {
		return true
	}
	return !strings.EqualFold(strings.TrimSpace(raw), "false")
}
