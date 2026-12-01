package rebalancer

import (
	"fmt"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/klog/v2"

	"gsched/pkg/api"
	"gsched/pkg/plugin"
)

const (
	ReasonCostSavings     = "cost-savings"
	ReasonDefragmentation = "defragmentation"

	// minReplicasForEviction prevents evicting single-replica services, which have no surge
	// on Pod eviction and would suffer full downtime during LLM weight cold-starts.
	minReplicasForEviction int32 = 2
)

// ClusterSnapshot is an immutable point-in-time view of cluster objects used by the planner.
type ClusterSnapshot struct {
	Nodes                []*v1.Node
	Pods                 []*v1.Pod
	ReplicaSets          []*appsv1.ReplicaSet
	Namespaces           []*v1.Namespace
	PVCs                 []*v1.PersistentVolumeClaim
	PVs                  []*v1.PersistentVolume
	StorageClasses       []*storagev1.StorageClass
	CSINodes             []*storagev1.CSINode
	CSIDrivers           []*storagev1.CSIDriver
	CSIStorageCapacities []*storagev1.CSIStorageCapacity
	VolumeAttachments    []*storagev1.VolumeAttachment
}

// EvictionCandidate describes a single Pod selected for safe rebalancing eviction.
type EvictionCandidate struct {
	Pod              *v1.Pod
	WorkloadKey      string
	FromNode         string
	ToNode           string
	Reason           string
	HourlySavingsUSD float64
	SavingsPercent   float64
	RequestedGPUs    int64
}

type gpuNodeState struct {
	node      *v1.Node
	gpu       *api.NodeGPUInfo
	totalGPUs int64
	usedGPUs  int64
}

// Plan evaluates the cluster snapshot and returns an ordered list of safe eviction candidates
// honoring rollout gates, cluster-scaled disruption budgets, per-workload wave dedup, and virtual slot reservation.
func Plan(now time.Time, cfg Config, snap ClusterSnapshot) []EvictionCandidate {
	if cfg.MaxEvictionsPercent <= 0 {
		return nil
	}

	// 1. Inspect all active gsched GPU pods for rollout gates & cluster disruption budget.
	var totalGPUPods int
	var inFlightUnready int
	var sampleUnreadyPod string
	usedGPUsByNode := make(map[string]int64)

	for _, pod := range snap.Pods {
		if isTerminalPod(pod) {
			continue
		}
		gpus := api.RequestedGPUs(pod)
		if pod.Spec.NodeName != "" && gpus > 0 {
			usedGPUsByNode[pod.Spec.NodeName] += gpus
		}

		if pod.Spec.SchedulerName != cfg.SchedulerName || gpus == 0 {
			continue
		}

		// Pause the cycle only for freshly Pending GPU pods (active rollout / scale-up).
		// Chronically stuck or image-failing Pending pods do not freeze cluster-wide rebalancing.
		if pod.Spec.NodeName == "" || pod.Status.Phase == v1.PodPending {
			if isFreshPendingPod(pod, now, cfg.PendingGracePeriod) {
				klog.InfoS("Pausing GPU rebalance cycle: fresh Pending GPU pod detected",
					"pod", podKey(pod),
					"age", podCreationAge(pod, now).Round(time.Second),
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
				sampleUnreadyPod = podKey(pod)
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
		if !isNodeSchedulable(node) {
			continue
		}
		totalGPUs := node.Status.Allocatable[api.ResourceNvidiaGPU]
		if totalGPUs.Value() <= 0 {
			continue
		}
		gpuInfo, err := api.ParseNodeGPUInfo(node)
		if err != nil {
			continue
		}
		gpuNodes[node.Name] = &gpuNodeState{
			node:      node,
			gpu:       gpuInfo,
			totalGPUs: totalGPUs.Value(),
			usedGPUs:  usedGPUsByNode[node.Name],
		}
	}

	// 3. Index ReplicaSets for ownership & readiness checks, plus PVC/PV usage for shared-RWO safety.
	rsMap := make(map[string]*appsv1.ReplicaSet, len(snap.ReplicaSets))
	for _, rs := range snap.ReplicaSets {
		rsMap[rs.Namespace+"/"+rs.Name] = rs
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
	pvcPodCount := countActivePodsByPVC(snap.Pods)

	// 4. Evaluate each eligible Running gsched GPU pod, lazily building the Filter simulator
	// only if at least one pod passes the cheap eligibility gates.
	var sim *filterSimulator
	defer func() {
		if sim != nil {
			sim.Close()
		}
	}()

	var candidates []EvictionCandidate
	for _, pod := range snap.Pods {
		if isTerminalPod(pod) || pod.DeletionTimestamp != nil || pod.Status.Phase != v1.PodRunning || !isPodReady(pod) {
			continue
		}
		if pod.Spec.SchedulerName != cfg.SchedulerName || pod.Spec.NodeName == "" {
			continue
		}
		if !api.RebalanceAllowed(pod) {
			continue
		}
		if hasUnsupportedRebalanceVolume(pod) || hasSharedRWOClaim(pod, pvcPodCount, pvcMap, pvMap) {
			continue
		}

		rsKey, ok := owningReplicaSetKey(pod)
		if !ok {
			continue
		}
		rs, ok := rsMap[rsKey]
		if !ok || !isReplicaSetFullyReady(rs) {
			continue
		}
		wlKey := workloadKey(rs)

		if cfg.MinPodAge > 0 && now.Sub(podStartTime(pod)) < cfg.MinPodAge {
			continue
		}

		req, err := api.ParsePodGPURequirements(pod)
		if err != nil || req.RequestedGPUs == 0 {
			continue
		}

		currentNode, ok := gpuNodes[pod.Spec.NodeName]
		if !ok {
			continue
		}

		if sim == nil {
			var err error
			sim, err = newFilterSimulator(snap)
			if err != nil {
				klog.ErrorS(err, "Failed to build filter simulator; skipping rebalance cycle")
				return nil
			}
		}

		cand, found := bestTargetForPod(pod, wlKey, req, currentNode, gpuNodes, sim, cfg)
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
		return podKey(candidates[i].Pod) < podKey(candidates[j].Pod)
	})

	// 7. Greedily pick up to remainingBudget, at most 1 per workload (Deployment or standalone ReplicaSet),
	// reserving target capacity in the simulator.
	evictedWorkload := make(map[string]bool)
	var selected []EvictionCandidate
	for _, cand := range candidates {
		if len(selected) >= remainingBudget {
			break
		}
		if evictedWorkload[cand.WorkloadKey] {
			continue
		}
		if !sim.canFitOnNode(cand.Pod, cand.FromNode, cand.ToNode) {
			continue
		}
		sim.reservePod(cand.Pod, cand.FromNode, cand.ToNode)
		evictedWorkload[cand.WorkloadKey] = true
		selected = append(selected, cand)
	}

	return selected
}

func bestTargetForPod(
	pod *v1.Pod,
	workloadKey string,
	req *api.PodGPURequirements,
	currentNode *gpuNodeState,
	gpuNodes map[string]*gpuNodeState,
	sim *filterSimulator,
	cfg Config,
) (EvictionCandidate, bool) {
	feasible := sim.feasibleNodes(pod, currentNode.node.Name, gpuNodes)
	if len(feasible) == 0 {
		return EvictionCandidate{}, false
	}

	// Simulate GPUScheduler's exact scoring across currentNode (as if pod were rescheduled) + eligible target nodes.
	currentUsedWithoutPod := currentNode.usedGPUs - req.RequestedGPUs
	if currentUsedWithoutPod < 0 {
		currentUsedWithoutPod = 0
	}

	scoreInputs := []plugin.NodeScoreInput{
		{
			Name:      currentNode.node.Name,
			GPU:       currentNode.gpu,
			TotalGPUs: currentNode.totalGPUs,
			UsedGPUs:  currentUsedWithoutPod,
		},
	}

	eligibleTargets := make([]*gpuNodeState, 0, len(feasible))
	for _, candidate := range gpuNodes {
		if candidate.node.Name == currentNode.node.Name {
			continue
		}
		if !feasible[candidate.node.Name] {
			continue
		}
		eligibleTargets = append(eligibleTargets, candidate)
		scoreInputs = append(scoreInputs, plugin.NodeScoreInput{
			Name:      candidate.node.Name,
			GPU:       candidate.gpu,
			TotalGPUs: candidate.totalGPUs,
			UsedGPUs:  candidate.usedGPUs,
		})
	}

	if len(eligibleTargets) == 0 {
		return EvictionCandidate{}, false
	}

	scores := plugin.ScoreNodes(req, scoreInputs)
	currentScore := scores[currentNode.node.Name]

	// Find the highest-scoring eligible target (matching what gsched will pick after eviction).
	sort.Slice(eligibleTargets, func(i, j int) bool {
		si, sj := scores[eligibleTargets[i].node.Name], scores[eligibleTargets[j].node.Name]
		if si != sj {
			return si > sj
		}
		return eligibleTargets[i].node.Name < eligibleTargets[j].node.Name
	})

	winner := eligibleTargets[0]
	if scores[winner.node.Name] <= currentScore {
		// Prevent ping-pong: only evict if gsched strictly prefers the target node.
		return EvictionCandidate{}, false
	}

	curCost := currentNode.gpu.CostPerGPUHour
	winCost := winner.gpu.CostPerGPUHour
	var savingsPct float64
	if curCost > 0 && winCost < curCost {
		savingsPct = (curCost - winCost) / curCost * 100.0
	}
	hourlySavings := (curCost - winCost) * float64(req.RequestedGPUs)
	if hourlySavings < 0 {
		hourlySavings = 0
	}

	if savingsPct >= cfg.MinSavingsPercent && hourlySavings > 0 {
		return EvictionCandidate{
			Pod:              pod,
			WorkloadKey:      workloadKey,
			FromNode:         currentNode.node.Name,
			ToNode:           winner.node.Name,
			Reason:           ReasonCostSavings,
			HourlySavingsUSD: hourlySavings,
			SavingsPercent:   savingsPct,
			RequestedGPUs:    req.RequestedGPUs,
		}, true
	}

	isHighEndInterconnect := currentNode.gpu.Interconnect == api.TopologyNVLink || currentNode.gpu.Interconnect == api.TopologyNVSwitch
	if cfg.DefragmentSingleGPU && req.RequestedGPUs == 1 && isHighEndInterconnect &&
		winner.gpu.Interconnect == api.TopologyPCIe && winCost <= curCost {
		return EvictionCandidate{
			Pod:              pod,
			WorkloadKey:      workloadKey,
			FromNode:         currentNode.node.Name,
			ToNode:           winner.node.Name,
			Reason:           ReasonDefragmentation,
			HourlySavingsUSD: hourlySavings,
			SavingsPercent:   savingsPct,
			RequestedGPUs:    req.RequestedGPUs,
		}, true
	}

	return EvictionCandidate{}, false
}

func isTerminalPod(pod *v1.Pod) bool {
	return pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed
}

// hasUnsupportedRebalanceVolume reports whether pod mounts a volume whose replacement
// feasibility cannot be safely verified by simulating the existing pod:
//   - HostPath: node-local path existence/contents are not tracked by scheduler filters.
//   - Ephemeral (generic ephemeral PVC): replacement pod gets a new name/UID and requires
//     fresh dynamic PVC provisioning rather than reusing the old pod's bound claim.
func hasUnsupportedRebalanceVolume(pod *v1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.VolumeSource.HostPath != nil || vol.VolumeSource.Ephemeral != nil {
			return true
		}
	}
	return false
}

// countActivePodsByPVC counts distinct non-terminal Pods referencing each namespace/claimName.
func countActivePodsByPVC(pods []*v1.Pod) map[string]int {
	counts := make(map[string]int)
	for _, pod := range pods {
		if pod == nil || isTerminalPod(pod) {
			continue
		}
		seen := make(map[string]bool)
		for _, vol := range pod.Spec.Volumes {
			if vol.VolumeSource.PersistentVolumeClaim == nil {
				continue
			}
			claimName := vol.VolumeSource.PersistentVolumeClaim.ClaimName
			if claimName == "" || seen[claimName] {
				continue
			}
			seen[claimName] = true
			counts[pod.Namespace+"/"+claimName]++
		}
	}
	return counts
}

// hasSharedRWOClaim reports whether pod mounts a non-multi-node PVC (e.g. ReadWriteOnce)
// that is also referenced by at least one other active Pod in the same namespace.
// Evicting one Pod to another node while another Pod holds the RWO volume attached on the
// source node causes a Multi-Attach mount failure.
func hasSharedRWOClaim(
	pod *v1.Pod,
	pvcPodCount map[string]int,
	pvcMap map[string]*v1.PersistentVolumeClaim,
	pvMap map[string]*v1.PersistentVolume,
) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.VolumeSource.PersistentVolumeClaim == nil {
			continue
		}
		claimName := vol.VolumeSource.PersistentVolumeClaim.ClaimName
		if claimName == "" {
			continue
		}
		key := pod.Namespace + "/" + claimName
		if pvcPodCount[key] <= 1 {
			continue
		}
		pvc := pvcMap[key]
		var pv *v1.PersistentVolume
		if pvc != nil && pvc.Spec.VolumeName != "" {
			pv = pvMap[pvc.Spec.VolumeName]
		}
		if !isMultiNodePVC(pvc, pv) {
			return true
		}
	}
	return false
}

func isMultiNodePVC(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume) bool {
	var modes []v1.PersistentVolumeAccessMode
	if pv != nil && len(pv.Spec.AccessModes) > 0 {
		modes = pv.Spec.AccessModes
	} else if pvc != nil {
		modes = pvc.Spec.AccessModes
	}
	for _, m := range modes {
		if m == v1.ReadOnlyMany || m == v1.ReadWriteMany {
			return true
		}
	}
	return false
}

func isFreshPendingPod(pod *v1.Pod, now time.Time, grace time.Duration) bool {
	if grace <= 0 || isChronicallyFailingPod(pod) {
		return false
	}
	return podCreationAge(pod, now) < grace
}

func isInFlightUnreadyPod(pod *v1.Pod, now time.Time, grace time.Duration) bool {
	if grace <= 0 {
		return false
	}
	if pod.DeletionTimestamp != nil {
		return now.Sub(pod.DeletionTimestamp.Time) < grace
	}
	if isPodReady(pod) || isChronicallyFailingPod(pod) {
		return false
	}
	return now.Sub(podStartTime(pod)) < grace
}

func isChronicallyFailingPod(pod *v1.Pod) bool {
	check := func(statuses []v1.ContainerStatus) bool {
		for _, cs := range statuses {
			if cs.State.Waiting == nil {
				continue
			}
			switch cs.State.Waiting.Reason {
			case "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError":
				return true
			}
		}
		return false
	}
	return check(pod.Status.InitContainerStatuses) || check(pod.Status.ContainerStatuses)
}

func podCreationAge(pod *v1.Pod, now time.Time) time.Duration {
	if pod.CreationTimestamp.IsZero() {
		return 0
	}
	return now.Sub(pod.CreationTimestamp.Time)
}

func isPodReady(pod *v1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodReady && c.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}

func isNodeSchedulable(node *v1.Node) bool {
	if node == nil || node.Spec.Unschedulable {
		return false
	}
	for _, c := range node.Status.Conditions {
		if c.Type == v1.NodeReady && c.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}

func owningReplicaSetKey(pod *v1.Pod) (string, bool) {
	for _, ref := range pod.OwnerReferences {
		if ref.Kind == "ReplicaSet" && ref.Name != "" {
			return pod.Namespace + "/" + ref.Name, true
		}
	}
	return "", false
}

// workloadKey identifies the logical workload owning a ReplicaSet: its owning Deployment if present,
// falling back to the standalone ReplicaSet itself.
func workloadKey(rs *appsv1.ReplicaSet) string {
	for _, ref := range rs.OwnerReferences {
		if ref.Kind == "Deployment" && ref.Name != "" {
			return "deploy/" + rs.Namespace + "/" + ref.Name
		}
	}
	return "rs/" + rs.Namespace + "/" + rs.Name
}

func isReplicaSetFullyReady(rs *appsv1.ReplicaSet) bool {
	desired := int32(1)
	if rs.Spec.Replicas != nil {
		desired = *rs.Spec.Replicas
	}
	return desired >= minReplicasForEviction && rs.Status.ReadyReplicas >= desired
}

func podStartTime(pod *v1.Pod) time.Time {
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime.Time
	}
	return pod.CreationTimestamp.Time
}

func podKey(pod *v1.Pod) string {
	return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
}
