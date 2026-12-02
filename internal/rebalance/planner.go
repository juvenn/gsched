package rebalance

import (
	"context"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"gsched/internal/kube"
	"gsched/internal/policy"
)

const (
	ReasonCostSavings     = policy.ReasonCostSavings
	ReasonDefragmentation = policy.ReasonDefragmentation

	// minReplicasForEviction prevents evicting single-replica services, which have no surge
	// on Pod eviction and would suffer full downtime during LLM weight cold-starts.
	minReplicasForEviction int32 = 2
)

// ClusterSnapshot is an immutable point-in-time view of cluster objects used by the planner.
type ClusterSnapshot = kube.ClusterSnapshot

// EvictionCandidate describes a single Pod selected for safe rebalancing eviction.
type EvictionCandidate struct {
	Pod              *v1.Pod
	WorkloadKey      string
	FromNode         string
	ToNode           string
	Reason           string
	Explanation      string
	HourlySavingsUSD float64
	SavingsPercent   float64
	RequestedGPUs    int64
}

type gpuNodeState struct {
	node *v1.Node
	gpu  policy.Node
}

// Plan evaluates the cluster snapshot and returns an ordered list of safe eviction candidates
// honoring rollout gates, cluster-scaled disruption budgets, per-workload wave dedup, and virtual slot reservation.
func Plan(ctx context.Context, now time.Time, cfg Config, snap ClusterSnapshot) []EvictionCandidate {
	if cfg.MaxEvictionsPercent <= 0 || cfg.EvaluatorFactory == nil {
		return nil
	}

	// 1. Inspect all active gsched GPU pods for rollout gates & cluster disruption budget.
	var totalGPUPods int
	var inFlightUnready int
	var sampleUnreadyPod string

	for _, pod := range snap.Pods {
		if pod == nil || kube.IsTerminalPod(pod) {
			continue
		}
		gpus := kube.RequestedGPUs(pod)
		if pod.Spec.SchedulerName != cfg.SchedulerName || gpus == 0 {
			continue
		}

		// Pause the cycle only for freshly Pending GPU pods (active rollout / scale-up).
		// Chronically stuck or image-failing Pending pods do not freeze cluster-wide rebalancing.
		if pod.Spec.NodeName == "" || pod.Status.Phase == v1.PodPending {
			if isFreshPendingPod(pod, now, cfg.PendingGracePeriod) {
				klog.InfoS("Pausing GPU rebalance cycle: fresh Pending GPU pod detected",
					"pod", kube.PodKey(pod),
					"age", kube.PodCreationAge(pod, now).Round(time.Second),
					"pendingGracePeriod", cfg.PendingGracePeriod,
				)
				return nil
			}
			continue
		}

		totalGPUPods++
		if isInFlightUnreadyPod(pod, now, cfg.PendingGracePeriod) {
			inFlightUnready++
			if sampleUnreadyPod == "" {
				sampleUnreadyPod = kube.PodKey(pod)
			}
		}
	}

	if totalGPUPods == 0 {
		return nil
	}

	budget := (totalGPUPods * cfg.MaxEvictionsPercent) / 100
	if budget < 1 {
		budget = 1
	}
	remainingBudget := budget - inFlightUnready
	if remainingBudget <= 0 {
		klog.InfoS("Skipping GPU rebalance cycle: cluster disruption budget exhausted",
			"budget", budget,
			"inFlightUnready", inFlightUnready,
			"samplePod", sampleUnreadyPod,
		)
		return nil
	}

	// 2. Build schedulable GPU node map.
	gpuNodes := make(map[string]*gpuNodeState)
	for _, node := range snap.Nodes {
		if !kube.IsNodeSchedulable(node) {
			continue
		}
		totalGPUs := node.Status.Allocatable[kube.ResourceNvidiaGPU]
		if totalGPUs.Value() <= 0 {
			continue
		}
		gpuInfo, err := kube.ParseNodeGPUInfo(node)
		if err != nil {
			continue
		}
		gpuNodes[node.Name] = &gpuNodeState{
			node: node,
			gpu:  gpuInfo,
		}
	}

	// 3. Index ReplicaSets for ownership & readiness checks, plus PVC/PV usage for shared-RWO safety.
	rsMap := make(map[string]*appsv1.ReplicaSet, len(snap.ReplicaSets))
	for _, rs := range snap.ReplicaSets {
		if rs != nil {
			rsMap[rs.Namespace+"/"+rs.Name] = rs
		}
	}
	pvcMap := make(map[string]*v1.PersistentVolumeClaim, len(snap.PVCs))
	for _, pvc := range snap.PVCs {
		if pvc != nil {
			pvcMap[pvc.Namespace+"/"+pvc.Name] = pvc
		}
	}
	pvMap := make(map[string]*v1.PersistentVolume, len(snap.PVs))
	for _, pv := range snap.PVs {
		if pv != nil {
			pvMap[pv.Name] = pv
		}
	}
	pvcPodCount := kube.CountActivePodsByPVC(snap.Pods)

	// 4. Evaluate each eligible Running gsched GPU pod, lazily building the placement evaluator
	// only if at least one pod passes the cheap eligibility gates.
	var eval PlacementEvaluator
	defer func() {
		if eval != nil {
			eval.Close()
		}
	}()

	allowedNodes := make([]string, 0, len(gpuNodes))
	for name := range gpuNodes {
		allowedNodes = append(allowedNodes, name)
	}

	var candidates []EvictionCandidate
	for _, pod := range snap.Pods {
		if pod == nil || kube.IsTerminalPod(pod) || pod.DeletionTimestamp != nil || pod.Status.Phase != v1.PodRunning || !kube.IsPodReady(pod) {
			continue
		}
		if pod.Spec.SchedulerName != cfg.SchedulerName || pod.Spec.NodeName == "" {
			continue
		}
		if !kube.RebalanceAllowed(pod) {
			continue
		}
		if kube.HasHostPathOrEphemeralVolume(pod) || kube.HasSharedRWOClaim(pod, pvcPodCount, pvcMap, pvMap) {
			continue
		}

		rsKey, ok := kube.OwningReplicaSetKey(pod)
		if !ok {
			continue
		}
		rs, ok := rsMap[rsKey]
		if !ok || !kube.IsReplicaSetFullyReady(rs, minReplicasForEviction) {
			continue
		}
		wlKey := kube.WorkloadKey(rs)

		if cfg.MinPodAge > 0 && now.Sub(kube.PodStartTime(pod)) < cfg.MinPodAge {
			continue
		}

		req, err := kube.ParsePodGPURequirements(pod)
		if err != nil || req.RequestedGPUs == 0 {
			continue
		}

		currentNode, ok := gpuNodes[pod.Spec.NodeName]
		if !ok {
			continue
		}

		if eval == nil {
			var err error
			eval, err = cfg.EvaluatorFactory(snap)
			if err != nil {
				klog.ErrorS(err, "Failed to build placement evaluator; skipping rebalance cycle")
				return nil
			}
		}

		cand, found := bestTargetForPod(ctx, pod, wlKey, req, currentNode, gpuNodes, allowedNodes, eval, cfg)
		if found {
			candidates = append(candidates, cand)
		}
	}

	if len(candidates) == 0 {
		return nil
	}

	// 6. Sort deterministically: highest hourly dollar savings first, then defrag, then pod key.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].HourlySavingsUSD != candidates[j].HourlySavingsUSD {
			return candidates[i].HourlySavingsUSD > candidates[j].HourlySavingsUSD
		}
		if candidates[i].Reason != candidates[j].Reason {
			return candidates[i].Reason == ReasonDefragmentation
		}
		return kube.PodKey(candidates[i].Pod) < kube.PodKey(candidates[j].Pod)
	})

	// 7. Greedily pick up to remainingBudget, at most 1 per workload (Deployment or standalone ReplicaSet),
	// reserving target capacity in the evaluator and recomputing the winning target + savings after prior reservations.
	evictedWorkload := make(map[string]bool)
	var selected []EvictionCandidate
	for _, cand := range candidates {
		if len(selected) >= remainingBudget {
			break
		}
		if evictedWorkload[cand.WorkloadKey] {
			continue
		}
		if len(selected) > 0 {
			req, err := kube.ParsePodGPURequirements(cand.Pod)
			if err != nil {
				continue
			}
			curNode, ok := gpuNodes[cand.FromNode]
			if !ok {
				continue
			}
			recomputed, found := bestTargetForPod(ctx, cand.Pod, cand.WorkloadKey, req, curNode, gpuNodes, allowedNodes, eval, cfg)
			if !found {
				continue
			}
			cand = recomputed
		}
		eval.Reserve(cand.Pod, cand.ToNode)
		evictedWorkload[cand.WorkloadKey] = true
		selected = append(selected, cand)
	}

	return selected
}

func bestTargetForPod(
	ctx context.Context,
	pod *v1.Pod,
	workloadKey string,
	req policy.Requirements,
	currentNode *gpuNodeState,
	gpuNodes map[string]*gpuNodeState,
	allowedNodes []string,
	eval PlacementEvaluator,
	cfg Config,
) (EvictionCandidate, bool) {
	evaluation, err := eval.Evaluate(ctx, pod, currentNode.node.Name, allowedNodes)
	if err != nil {
		klog.ErrorS(err, "Placement evaluation failed for rebalance candidate", "pod", kube.PodKey(pod))
		return EvictionCandidate{}, false
	}
	if len(evaluation.TargetScores) == 0 {
		return EvictionCandidate{}, false
	}

	eligibleTargets := make([]*gpuNodeState, 0, len(evaluation.TargetScores))
	for name := range evaluation.TargetScores {
		if candidate, ok := gpuNodes[name]; ok {
			eligibleTargets = append(eligibleTargets, candidate)
		}
	}
	if len(eligibleTargets) == 0 {
		return EvictionCandidate{}, false
	}

	// Find the highest-scoring eligible target under the full configured kube-scheduler Score pipeline.
	sort.Slice(eligibleTargets, func(i, j int) bool {
		si, sj := evaluation.TargetScores[eligibleTargets[i].node.Name], evaluation.TargetScores[eligibleTargets[j].node.Name]
		if si != sj {
			return si > sj
		}
		return eligibleTargets[i].node.Name < eligibleTargets[j].node.Name
	})

	winner := eligibleTargets[0]
	if evaluation.CurrentFeasible && evaluation.TargetScores[winner.node.Name] <= evaluation.CurrentScore {
		// Prevent ping-pong: only evict if the full scoring pipeline strictly prefers the target node.
		return EvictionCandidate{}, false
	}

	decision := policy.WorthMoving(req, currentNode.gpu, winner.gpu, policy.MoveThresholds{
		MinSavingsPercent:   cfg.MinSavingsPercent,
		DefragmentSingleGPU: cfg.DefragmentSingleGPU,
	})
	if !decision.Allowed {
		return EvictionCandidate{}, false
	}

	return EvictionCandidate{
		Pod:              pod,
		WorkloadKey:      workloadKey,
		FromNode:         currentNode.node.Name,
		ToNode:           winner.node.Name,
		Reason:           decision.Code,
		Explanation:      decision.Reason,
		HourlySavingsUSD: decision.HourlySavingsUSD,
		SavingsPercent:   decision.SavingsPercent,
		RequestedGPUs:    req.RequestedGPUs,
	}, true
}

func isFreshPendingPod(pod *v1.Pod, now time.Time, grace time.Duration) bool {
	if grace <= 0 || kube.IsChronicallyFailingPod(pod) {
		return false
	}
	return kube.PodCreationAge(pod, now) < grace
}

func isInFlightUnreadyPod(pod *v1.Pod, now time.Time, grace time.Duration) bool {
	if grace <= 0 {
		return false
	}
	if pod.DeletionTimestamp != nil {
		return now.Sub(pod.DeletionTimestamp.Time) < grace
	}
	if kube.IsPodReady(pod) || kube.IsChronicallyFailingPod(pod) {
		return false
	}
	return now.Sub(kube.PodStartTime(pod)) < grace
}
