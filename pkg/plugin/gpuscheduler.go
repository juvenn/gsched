package plugin

import (
	"context"
	"fmt"
	"math"
	"sync"

	v1 "k8s.io/api/core/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/pkg/api"
)

const (
	// Name is the registered name of the scheduler plugin.
	Name = "GPUScheduler"

	cycleStateKey framework.StateKey = "gsched/" + Name
)

// nodeRawMetrics stores per-node scoring inputs collected during Score for NormalizeScore.
type nodeRawMetrics struct {
	costPerGPUHour   float64
	topologyScore    float64
	binPackScore     float64
	pricingTierScore float64
}

// cycleState holds parsed pod requirements and concurrent per-node score metrics for one scheduling cycle.
type cycleState struct {
	req *api.PodGPURequirements

	mu         sync.Mutex
	nodeScores map[string]nodeRawMetrics
}

// Clone implements framework.StateData.
func (s *cycleState) Clone() framework.StateData {
	s.mu.Lock()
	defer s.mu.Unlock()

	copied := make(map[string]nodeRawMetrics, len(s.nodeScores))
	for k, v := range s.nodeScores {
		copied[k] = v
	}
	return &cycleState{
		req:        s.req,
		nodeScores: copied,
	}
}

func (s *cycleState) setNodeMetrics(nodeName string, m nodeRawMetrics) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodeScores[nodeName] = m
}

func (s *cycleState) getNodeMetrics(nodeName string) (nodeRawMetrics, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.nodeScores[nodeName]
	return m, ok
}

// GPUScheduler implements PreFilter, Filter, Score, and NormalizeScore for GPU-aware inference scheduling.
type GPUScheduler struct {
	handle framework.Handle
}

var (
	_ framework.PreFilterPlugin = &GPUScheduler{}
	_ framework.FilterPlugin    = &GPUScheduler{}
	_ framework.PreScorePlugin  = &GPUScheduler{}
	_ framework.ScorePlugin     = &GPUScheduler{}
	_ framework.ScoreExtensions = &GPUScheduler{}
)

// New initializes the GPUScheduler plugin.
func New(_ context.Context, _ k8sruntime.Object, handle framework.Handle) (framework.Plugin, error) {
	return &GPUScheduler{handle: handle}, nil
}

// Name returns the plugin name.
func (pl *GPUScheduler) Name() string {
	return Name
}

// PreFilter parses and validates Pod GPU annotations once per scheduling cycle.
// Non-GPU pods are skipped so default scheduling handles them untouched.
func (pl *GPUScheduler) PreFilter(_ context.Context, state *framework.CycleState, pod *v1.Pod) (*framework.PreFilterResult, *framework.Status) {
	if api.RequestedGPUs(pod) == 0 {
		return nil, framework.NewStatus(framework.Skip)
	}

	req, err := api.ParsePodGPURequirements(pod)
	if err != nil {
		return nil, framework.NewStatus(framework.UnschedulableAndUnresolvable, err.Error())
	}

	state.Write(cycleStateKey, &cycleState{
		req:        req,
		nodeScores: make(map[string]nodeRawMetrics),
	})
	return nil, framework.NewStatus(framework.Success)
}

// PreFilterExtensions returns nil (no AddPod/RemovePod preemption simulation in Phase 1).
func (pl *GPUScheduler) PreFilterExtensions() framework.PreFilterExtensions {
	return nil
}

// Filter rejects nodes that fail hard GPU capability, topology, or spot policy constraints.
func (pl *GPUScheduler) Filter(_ context.Context, state *framework.CycleState, _ *v1.Pod, nodeInfo *framework.NodeInfo) *framework.Status {
	cs, err := readCycleState(state)
	if err != nil {
		return framework.AsStatus(err)
	}

	node := nodeInfo.Node()
	if node == nil {
		return framework.NewStatus(framework.Error, "nodeInfo has nil node")
	}

	nodeGPU, err := api.ParseNodeGPUInfo(node)
	if err != nil {
		return framework.NewStatus(framework.Unschedulable, err.Error())
	}

	if ok, reason := MatchNode(cs.req, nodeGPU); !ok {
		return framework.NewStatus(framework.Unschedulable, reason)
	}

	return framework.NewStatus(framework.Success)
}

// MatchNode checks whether a node's GPU metadata satisfies a pod's hard GPU requirements.
// Shared between GPUScheduler.Filter and the Phase 2 rebalancer to guarantee consistent decisions.
func MatchNode(req *api.PodGPURequirements, nodeGPU *api.NodeGPUInfo) (bool, string) {
	if nodeGPU.VRAMGB < req.MinVRAMGB {
		return false, fmt.Sprintf("node GPU VRAM %dGB < required %dGB", nodeGPU.VRAMGB, req.MinVRAMGB)
	}

	if !req.AllowsModel(nodeGPU.Model) {
		return false, fmt.Sprintf("node GPU model %q not in allowed models", nodeGPU.Model)
	}

	if nodeGPU.Interconnect.Rank() < req.MinTopology.Rank() {
		return false, fmt.Sprintf("node interconnect %q does not meet required topology %q", nodeGPU.Interconnect, req.MinTopology)
	}

	switch req.SpotPolicy {
	case api.SpotPolicyForbidden:
		if nodeGPU.PricingTier == api.PricingTierSpot {
			return false, "spot nodes are forbidden by pod spot-policy"
		}
	case api.SpotPolicyRequired:
		if nodeGPU.PricingTier != api.PricingTierSpot {
			return false, fmt.Sprintf("node pricing tier %q does not satisfy required spot-policy", nodeGPU.PricingTier)
		}
	}

	return true, ""
}

// PreScore skips Score and NormalizeScore for non-GPU pods.
func (pl *GPUScheduler) PreScore(_ context.Context, _ *framework.CycleState, pod *v1.Pod, _ []*framework.NodeInfo) *framework.Status {
	if api.RequestedGPUs(pod) == 0 {
		return framework.NewStatus(framework.Skip)
	}
	return framework.NewStatus(framework.Success)
}

// Score computes per-node sub-scores and records node cost into CycleState for NormalizeScore.
func (pl *GPUScheduler) Score(_ context.Context, state *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	if api.RequestedGPUs(pod) == 0 {
		return 0, framework.NewStatus(framework.Success)
	}
	cs, err := readCycleState(state)
	if err != nil {
		return 0, framework.AsStatus(err)
	}

	nodeInfo, err := pl.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil {
		return 0, framework.AsStatus(fmt.Errorf("getting node %q from snapshot: %w", nodeName, err))
	}

	nodeGPU, err := api.ParseNodeGPUInfo(nodeInfo.Node())
	if err != nil {
		return 0, framework.AsStatus(err)
	}

	totalGPUs := nodeInfo.Allocatable.ScalarResources[api.ResourceNvidiaGPU]
	usedGPUs := nodeInfo.Requested.ScalarResources[api.ResourceNvidiaGPU]

	cs.setNodeMetrics(nodeName, nodeRawMetrics{
		costPerGPUHour:   nodeGPU.CostPerGPUHour,
		topologyScore:    topologyScore(cs.req.RequestedGPUs, totalGPUs, nodeGPU.Interconnect),
		binPackScore:     binPackScore(usedGPUs, cs.req.RequestedGPUs, totalGPUs),
		pricingTierScore: pricingTierScore(cs.req.SpotPolicy, nodeGPU.PricingTier),
	})

	// Final weighted score is computed in NormalizeScore once min/max cost across feasible nodes is known.
	return 0, framework.NewStatus(framework.Success)
}

// ScoreExtensions returns the plugin itself to invoke NormalizeScore.
func (pl *GPUScheduler) ScoreExtensions() framework.ScoreExtensions {
	return pl
}

// NormalizeScore computes relative cost scores across all feasible nodes and applies the pod's cost-profile weights.
func (pl *GPUScheduler) NormalizeScore(_ context.Context, state *framework.CycleState, pod *v1.Pod, scores framework.NodeScoreList) *framework.Status {
	if len(scores) == 0 || api.RequestedGPUs(pod) == 0 {
		return framework.NewStatus(framework.Success)
	}

	cs, err := readCycleState(state)
	if err != nil {
		return framework.AsStatus(err)
	}

	minCost := math.Inf(1)
	maxCost := math.Inf(-1)
	for _, ns := range scores {
		m, ok := cs.getNodeMetrics(ns.Name)
		if !ok {
			continue
		}
		if m.costPerGPUHour < minCost {
			minCost = m.costPerGPUHour
		}
		if m.costPerGPUHour > maxCost {
			maxCost = m.costPerGPUHour
		}
	}

	weights := weightsForProfile(cs.req.CostProfile)
	for i := range scores {
		m, ok := cs.getNodeMetrics(scores[i].Name)
		if !ok {
			scores[i].Score = framework.MinNodeScore
			continue
		}
		cScore := costScore(m.costPerGPUHour, minCost, maxCost)
		scores[i].Score = combineScore(weights, cScore, m.topologyScore, m.binPackScore, m.pricingTierScore)
	}

	return framework.NewStatus(framework.Success)
}

func readCycleState(state *framework.CycleState) (*cycleState, error) {
	raw, err := state.Read(cycleStateKey)
	if err != nil {
		return nil, fmt.Errorf("reading %s cycle state: %w", Name, err)
	}
	cs, ok := raw.(*cycleState)
	if !ok {
		return nil, fmt.Errorf("unexpected cycle state type %T for %s", raw, Name)
	}
	return cs, nil
}
