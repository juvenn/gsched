package scheduler

import (
	"context"
	"fmt"
	"sync"

	v1 "k8s.io/api/core/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/internal/kube"
	"gsched/internal/policy"
)

const (
	// Name is the registered name of the scheduler plugin.
	Name = "GPUScheduler"

	cycleStateKey framework.StateKey = "gsched/" + Name
)

// cycleState holds parsed pod requirements and concurrent per-node evaluations for one scheduling cycle.
type cycleState struct {
	req policy.Requirements

	mu          sync.Mutex
	evaluations map[string]policy.Evaluation
}

// Clone implements framework.StateData.
func (s *cycleState) Clone() framework.StateData {
	s.mu.Lock()
	defer s.mu.Unlock()

	copied := make(map[string]policy.Evaluation, len(s.evaluations))
	for k, v := range s.evaluations {
		copied[k] = v
	}
	return &cycleState{
		req:         s.req,
		evaluations: copied,
	}
}

func (s *cycleState) setEvaluation(nodeName string, ev policy.Evaluation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evaluations[nodeName] = ev
}

func (s *cycleState) snapshotEvaluations(names []string) map[string]policy.Evaluation {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]policy.Evaluation, len(names))
	for _, name := range names {
		if ev, ok := s.evaluations[name]; ok {
			out[name] = ev
		}
	}
	return out
}

// GPUScheduler implements PreFilter, Filter, PreScore, Score, and NormalizeScore
// as a thin Kubernetes scheduler framework adapter over internal/policy.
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
	if kube.RequestedGPUs(pod) == 0 {
		return nil, framework.NewStatus(framework.Skip)
	}

	req, err := kube.ParsePodGPURequirements(pod)
	if err != nil {
		return nil, framework.NewStatus(framework.UnschedulableAndUnresolvable, err.Error())
	}

	state.Write(cycleStateKey, &cycleState{
		req:         req,
		evaluations: make(map[string]policy.Evaluation),
	})
	return nil, framework.NewStatus(framework.Success)
}

// PreFilterExtensions returns nil.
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

	nodeGPU, err := kube.ParseNodeGPUInfo(node)
	if err != nil {
		return framework.NewStatus(framework.Unschedulable, err.Error())
	}

	decision := policy.Match(cs.req, nodeGPU)
	if !decision.Allowed {
		return framework.NewStatus(framework.Unschedulable, decision.Reason)
	}

	return framework.NewStatus(framework.Success)
}

// PreScore skips Score and NormalizeScore for non-GPU pods.
func (pl *GPUScheduler) PreScore(_ context.Context, _ *framework.CycleState, pod *v1.Pod, _ []*framework.NodeInfo) *framework.Status {
	if kube.RequestedGPUs(pod) == 0 {
		return framework.NewStatus(framework.Skip)
	}
	return framework.NewStatus(framework.Success)
}

// Score computes per-node GPU evaluations and records them into CycleState for NormalizeScore.
func (pl *GPUScheduler) Score(_ context.Context, state *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	if kube.RequestedGPUs(pod) == 0 {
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

	nodeGPU, err := kube.ParseNodeGPUInfo(nodeInfo.Node())
	if err != nil {
		return 0, framework.AsStatus(err)
	}

	usage := policy.Usage{
		UsedGPUs:  nodeInfo.Requested.ScalarResources[kube.ResourceNvidiaGPU],
		TotalGPUs: nodeInfo.Allocatable.ScalarResources[kube.ResourceNvidiaGPU],
	}
	cs.setEvaluation(nodeName, policy.Evaluate(cs.req, nodeGPU, usage))

	// Final normalized score is computed in NormalizeScore once all feasible nodes are collected.
	return 0, framework.NewStatus(framework.Success)
}

// ScoreExtensions returns the plugin itself to invoke NormalizeScore.
func (pl *GPUScheduler) ScoreExtensions() framework.ScoreExtensions {
	return pl
}

// NormalizeScore delegates cross-node scoring to internal/policy.
func (pl *GPUScheduler) NormalizeScore(_ context.Context, state *framework.CycleState, pod *v1.Pod, scores framework.NodeScoreList) *framework.Status {
	if len(scores) == 0 || kube.RequestedGPUs(pod) == 0 {
		return framework.NewStatus(framework.Success)
	}

	cs, err := readCycleState(state)
	if err != nil {
		return framework.AsStatus(err)
	}

	names := make([]string, len(scores))
	for i, ns := range scores {
		names[i] = ns.Name
	}
	computed := policy.Score(cs.req, cs.snapshotEvaluations(names))
	for i := range scores {
		if score, ok := computed[scores[i].Name]; ok {
			scores[i].Score = score
		} else {
			scores[i].Score = framework.MinNodeScore
		}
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
