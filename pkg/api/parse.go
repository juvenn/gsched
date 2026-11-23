package api

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
)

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

// ParsePodGPURequirements parses and validates gsched.io/* annotations on a Pod.
func ParsePodGPURequirements(pod *v1.Pod) (*PodGPURequirements, error) {
	if pod == nil {
		return nil, fmt.Errorf("pod is nil")
	}

	req := &PodGPURequirements{
		RequestedGPUs: RequestedGPUs(pod),
		MinVRAMGB:     0,
		MinTopology:   TopologyAny,
		SpotPolicy:    SpotPolicyForbidden,
		CostProfile:   CostProfileBalanced,
	}

	ann := pod.Annotations
	if len(ann) == 0 {
		return req, nil
	}

	if raw, ok := ann[AnnotationMinVRAMGB]; ok {
		v, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || v < 0 {
			return nil, fmt.Errorf("invalid annotation %q=%q: must be a non-negative integer", AnnotationMinVRAMGB, raw)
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
			return nil, fmt.Errorf("invalid annotation %q=%q: must contain at least one GPU model", AnnotationGPUModels, raw)
		}
		req.AllowedModels = models
	}

	if raw, ok := ann[AnnotationTopology]; ok {
		t := Topology(strings.ToLower(strings.TrimSpace(raw)))
		switch t {
		case TopologyAny, TopologyPCIe, TopologyNVLink, TopologyNVSwitch:
			req.MinTopology = t
		default:
			return nil, fmt.Errorf("invalid annotation %q=%q: must be one of any, pcie, nvlink, nvswitch", AnnotationTopology, raw)
		}
	}

	if raw, ok := ann[AnnotationSpotPolicy]; ok {
		p := SpotPolicy(strings.ToLower(strings.TrimSpace(raw)))
		switch p {
		case SpotPolicyForbidden, SpotPolicyPreferred, SpotPolicyRequired:
			req.SpotPolicy = p
		default:
			return nil, fmt.Errorf("invalid annotation %q=%q: must be one of forbidden, preferred, required", AnnotationSpotPolicy, raw)
		}
	}

	if raw, ok := ann[AnnotationCostProfile]; ok {
		cp := CostProfile(strings.ToLower(strings.TrimSpace(raw)))
		switch cp {
		case CostProfileCheapest, CostProfileBalanced, CostProfilePerformance:
			req.CostProfile = cp
		default:
			return nil, fmt.Errorf("invalid annotation %q=%q: must be one of cheapest, balanced, performance", AnnotationCostProfile, raw)
		}
	}

	return req, nil
}

// ParseNodeGPUInfo parses and validates required gsched.io/* labels and annotations on a Node.
func ParseNodeGPUInfo(node *v1.Node) (*NodeGPUInfo, error) {
	if node == nil {
		return nil, fmt.Errorf("node is nil")
	}

	labels := node.Labels
	annotations := node.Annotations

	model := strings.TrimSpace(labels[LabelGPUModel])
	if model == "" {
		return nil, fmt.Errorf("node missing required label %q", LabelGPUModel)
	}

	vramRaw, ok := labels[LabelGPUVRAMGB]
	if !ok || strings.TrimSpace(vramRaw) == "" {
		return nil, fmt.Errorf("node missing required label %q", LabelGPUVRAMGB)
	}
	vram, err := strconv.Atoi(strings.TrimSpace(vramRaw))
	if err != nil || vram <= 0 {
		return nil, fmt.Errorf("invalid node label %q=%q: must be a positive integer", LabelGPUVRAMGB, vramRaw)
	}

	interconnectRaw, ok := labels[LabelInterconnect]
	if !ok || strings.TrimSpace(interconnectRaw) == "" {
		return nil, fmt.Errorf("node missing required label %q", LabelInterconnect)
	}
	interconnect := Topology(strings.ToLower(strings.TrimSpace(interconnectRaw)))
	switch interconnect {
	case TopologyPCIe, TopologyNVLink, TopologyNVSwitch:
		// valid
	default:
		return nil, fmt.Errorf("invalid node label %q=%q: must be one of pcie, nvlink, nvswitch", LabelInterconnect, interconnectRaw)
	}

	tierRaw, ok := labels[LabelPricingTier]
	if !ok || strings.TrimSpace(tierRaw) == "" {
		return nil, fmt.Errorf("node missing required label %q", LabelPricingTier)
	}
	tier := PricingTier(strings.ToLower(strings.TrimSpace(tierRaw)))
	switch tier {
	case PricingTierSpot, PricingTierOnDemand, PricingTierReserved:
		// valid
	default:
		return nil, fmt.Errorf("invalid node label %q=%q: must be one of spot, on-demand, reserved", LabelPricingTier, tierRaw)
	}

	costRaw, ok := annotations[AnnotationCostPerGPUHour]
	if !ok || strings.TrimSpace(costRaw) == "" {
		return nil, fmt.Errorf("node missing required annotation %q", AnnotationCostPerGPUHour)
	}
	cost, err := strconv.ParseFloat(strings.TrimSpace(costRaw), 64)
	if err != nil || math.IsNaN(cost) || math.IsInf(cost, 0) || cost < 0 {
		return nil, fmt.Errorf("invalid node annotation %q=%q: must be a non-negative number", AnnotationCostPerGPUHour, costRaw)
	}

	return &NodeGPUInfo{
		Model:          model,
		VRAMGB:         vram,
		Interconnect:   interconnect,
		PricingTier:    tier,
		CostPerGPUHour: cost,
	}, nil
}
