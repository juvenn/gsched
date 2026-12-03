package kube

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"

	"gsched/internal/policy"
)

const (
	// ResourceNvidiaGPU is the standard NVIDIA device plugin extended resource name.
	ResourceNvidiaGPU v1.ResourceName = "nvidia.com/gpu"

	// Pod annotations expressing workload GPU scheduling intent.
	AnnotationMinVRAMGB   = "gsched.io/min-vram-gb"
	AnnotationGPUModels   = "gsched.io/gpu-models"
	AnnotationTopology    = "gsched.io/topology"
	AnnotationSpotPolicy  = "gsched.io/spot-policy"
	AnnotationCostProfile     = "gsched.io/cost-profile"
	AnnotationRebalance       = "gsched.io/rebalance"
	AnnotationRecoveryTimeout = "gsched.io/recovery-timeout"

	// Node labels and annotations describing hardware, topology, and pricing.
	LabelGPUModel            = "gsched.io/gpu-model"
	LabelGPUVRAMGB           = "gsched.io/gpu-vram-gb"
	LabelInterconnect        = "gsched.io/interconnect"
	LabelPricingTier         = "gsched.io/pricing-tier"
	AnnotationCostPerGPUHour = "gsched.io/cost-per-gpu-hour"
)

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

// ParseRecoveryTimeout returns the Pod's gsched.io/recovery-timeout duration if validly set
// to a positive duration, otherwise fallback.
func ParseRecoveryTimeout(pod *v1.Pod, fallback time.Duration) time.Duration {
	if pod == nil || len(pod.Annotations) == 0 {
		return fallback
	}
	raw, ok := pod.Annotations[AnnotationRecoveryTimeout]
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// RequestedGPUs computes the effective nvidia.com/gpu count requested by a Pod,
// following Kubernetes Pod resource accounting: max(sum(containers), max(initContainers)).
// For each container, Limits is checked first with fallback to Requests.
func RequestedGPUs(pod *v1.Pod) int64 {
	if pod == nil {
		return 0
	}

	var regularSum int64
	for _, c := range pod.Spec.Containers {
		regularSum += containerGPURequest(c)
	}

	var initMax int64
	for _, c := range pod.Spec.InitContainers {
		if req := containerGPURequest(c); req > initMax {
			initMax = req
		}
	}

	if initMax > regularSum {
		return initMax
	}
	return regularSum
}

func containerGPURequest(c v1.Container) int64 {
	if q, ok := c.Resources.Limits[ResourceNvidiaGPU]; ok {
		return q.Value()
	}
	if q, ok := c.Resources.Requests[ResourceNvidiaGPU]; ok {
		return q.Value()
	}
	return 0
}

// ParsePodGPURequirements parses and validates gsched.io/* annotations on a Pod into policy.Requirements.
func ParsePodGPURequirements(pod *v1.Pod) (policy.Requirements, error) {
	if pod == nil {
		return policy.Requirements{}, fmt.Errorf("pod is nil")
	}

	req := policy.Requirements{
		RequestedGPUs: RequestedGPUs(pod),
		MinVRAMGB:     0,
		MinTopology:   policy.TopologyAny,
		SpotPolicy:    policy.SpotPolicyForbidden,
		CostProfile:   policy.CostProfileBalanced,
	}

	ann := pod.Annotations
	if len(ann) == 0 {
		return req, nil
	}

	if raw, ok := ann[AnnotationMinVRAMGB]; ok {
		v, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || v < 0 {
			return policy.Requirements{}, fmt.Errorf("invalid annotation %q=%q: must be a non-negative integer", AnnotationMinVRAMGB, raw)
		}
		req.MinVRAMGB = v
	}

	if raw, ok := ann[AnnotationGPUModels]; ok {
		models := make(map[string]struct{})
		for _, part := range strings.Split(raw, ",") {
			m := strings.ToLower(strings.TrimSpace(part))
			if m != "" {
				models[m] = struct{}{}
			}
		}
		if len(models) == 0 {
			return policy.Requirements{}, fmt.Errorf("invalid annotation %q=%q: must contain at least one GPU model", AnnotationGPUModels, raw)
		}
		req.AllowedModels = models
	}

	if raw, ok := ann[AnnotationTopology]; ok {
		t := policy.Topology(strings.ToLower(strings.TrimSpace(raw)))
		switch t {
		case policy.TopologyAny, policy.TopologyPCIe, policy.TopologyNVLink, policy.TopologyNVSwitch:
			req.MinTopology = t
		default:
			return policy.Requirements{}, fmt.Errorf("invalid annotation %q=%q: must be one of any, pcie, nvlink, nvswitch", AnnotationTopology, raw)
		}
	}

	if raw, ok := ann[AnnotationSpotPolicy]; ok {
		p := policy.SpotPolicy(strings.ToLower(strings.TrimSpace(raw)))
		switch p {
		case policy.SpotPolicyForbidden, policy.SpotPolicyPreferred, policy.SpotPolicyRequired:
			req.SpotPolicy = p
		default:
			return policy.Requirements{}, fmt.Errorf("invalid annotation %q=%q: must be one of forbidden, preferred, required", AnnotationSpotPolicy, raw)
		}
	}

	if raw, ok := ann[AnnotationCostProfile]; ok {
		cp := policy.CostProfile(strings.ToLower(strings.TrimSpace(raw)))
		switch cp {
		case policy.CostProfileCheapest, policy.CostProfileBalanced, policy.CostProfilePerformance:
			req.CostProfile = cp
		default:
			return policy.Requirements{}, fmt.Errorf("invalid annotation %q=%q: must be one of cheapest, balanced, performance", AnnotationCostProfile, raw)
		}
	}

	return req, nil
}

// ParseNodeGPUInfo parses and validates required gsched.io/* labels and annotations on a Node into policy.Node.
func ParseNodeGPUInfo(node *v1.Node) (policy.Node, error) {
	if node == nil {
		return policy.Node{}, fmt.Errorf("node is nil")
	}

	labels := node.Labels
	annotations := node.Annotations

	model := strings.TrimSpace(labels[LabelGPUModel])
	if model == "" {
		return policy.Node{}, fmt.Errorf("node missing required label %q", LabelGPUModel)
	}

	vramRaw, ok := labels[LabelGPUVRAMGB]
	if !ok || strings.TrimSpace(vramRaw) == "" {
		return policy.Node{}, fmt.Errorf("node missing required label %q", LabelGPUVRAMGB)
	}
	vram, err := strconv.Atoi(strings.TrimSpace(vramRaw))
	if err != nil || vram <= 0 {
		return policy.Node{}, fmt.Errorf("invalid node label %q=%q: must be a positive integer", LabelGPUVRAMGB, vramRaw)
	}

	interconnectRaw, ok := labels[LabelInterconnect]
	if !ok || strings.TrimSpace(interconnectRaw) == "" {
		return policy.Node{}, fmt.Errorf("node missing required label %q", LabelInterconnect)
	}
	interconnect := policy.Topology(strings.ToLower(strings.TrimSpace(interconnectRaw)))
	switch interconnect {
	case policy.TopologyPCIe, policy.TopologyNVLink, policy.TopologyNVSwitch:
		// valid
	default:
		return policy.Node{}, fmt.Errorf("invalid node label %q=%q: must be one of pcie, nvlink, nvswitch", LabelInterconnect, interconnectRaw)
	}

	tierRaw, ok := labels[LabelPricingTier]
	if !ok || strings.TrimSpace(tierRaw) == "" {
		return policy.Node{}, fmt.Errorf("node missing required label %q", LabelPricingTier)
	}
	tier := policy.PricingTier(strings.ToLower(strings.TrimSpace(tierRaw)))
	switch tier {
	case policy.PricingTierSpot, policy.PricingTierOnDemand, policy.PricingTierReserved:
		// valid
	default:
		return policy.Node{}, fmt.Errorf("invalid node label %q=%q: must be one of spot, on-demand, reserved", LabelPricingTier, tierRaw)
	}

	costRaw, ok := annotations[AnnotationCostPerGPUHour]
	if !ok || strings.TrimSpace(costRaw) == "" {
		return policy.Node{}, fmt.Errorf("node missing required annotation %q", AnnotationCostPerGPUHour)
	}
	cost, err := strconv.ParseFloat(strings.TrimSpace(costRaw), 64)
	if err != nil || math.IsNaN(cost) || math.IsInf(cost, 0) || cost < 0 {
		return policy.Node{}, fmt.Errorf("invalid node annotation %q=%q: must be a non-negative number", AnnotationCostPerGPUHour, costRaw)
	}

	return policy.Node{
		Model:          model,
		VRAMGB:         vram,
		Interconnect:   interconnect,
		PricingTier:    tier,
		CostPerGPUHour: cost,
	}, nil
}
