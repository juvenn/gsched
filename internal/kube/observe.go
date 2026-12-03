package kube

import (
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// WorkloadRef identifies the controlling Deployment or standalone ReplicaSet for a Pod
// along with the generation and desired replica assumptions captured prior to eviction.
type WorkloadRef struct {
	Kind            string
	Namespace       string
	Name            string
	UID             types.UID
	Generation      int64
	DesiredReplicas int32
}

// WorkloadObservation captures the current status of a Deployment or standalone ReplicaSet.
type WorkloadObservation struct {
	Found              bool
	UID                types.UID
	Generation         int64
	ObservedGeneration int64
	DesiredReplicas    int32
	ReadyReplicas      int32
	AvailableReplicas  int32
	UpdatedReplicas    int32
}

// FindPodByUID locates a Pod in pods matching uid.
func FindPodByUID(pods []*v1.Pod, uid types.UID) *v1.Pod {
	if uid == "" {
		return nil
	}
	for _, p := range pods {
		if p != nil && p.UID == uid {
			return p
		}
	}
	return nil
}

// ResolveWorkload finds the owning Deployment (if present in snap.Deployments) or standalone
// ReplicaSet for pod, returning its identity, generation, and desired replica count.
func ResolveWorkload(pod *v1.Pod, snap ClusterSnapshot) (WorkloadRef, bool) {
	if pod == nil {
		return WorkloadRef{}, false
	}
	var rs *appsv1.ReplicaSet
	for _, ref := range pod.OwnerReferences {
		if ref.Kind != "ReplicaSet" || ref.Name == "" {
			continue
		}
		for _, cand := range snap.ReplicaSets {
			if cand != nil && cand.Namespace == pod.Namespace && cand.Name == ref.Name {
				rs = cand
				break
			}
		}
		if rs != nil {
			break
		}
	}
	if rs == nil {
		return WorkloadRef{}, false
	}

	for _, ref := range rs.OwnerReferences {
		if ref.Kind != "Deployment" || ref.Name == "" {
			continue
		}
		for _, d := range snap.Deployments {
			if d != nil && d.Namespace == rs.Namespace && d.Name == ref.Name {
				desired := int32(1)
				if d.Spec.Replicas != nil {
					desired = *d.Spec.Replicas
				}
				return WorkloadRef{
					Kind:            "Deployment",
					Namespace:       d.Namespace,
					Name:            d.Name,
					UID:             d.UID,
					Generation:      d.Generation,
					DesiredReplicas: desired,
				}, true
			}
		}
	}

	desired := int32(1)
	if rs.Spec.Replicas != nil {
		desired = *rs.Spec.Replicas
	}
	return WorkloadRef{
		Kind:            "ReplicaSet",
		Namespace:       rs.Namespace,
		Name:            rs.Name,
		UID:             rs.UID,
		Generation:      rs.Generation,
		DesiredReplicas: desired,
	}, true
}

// ObserveWorkload inspects the current state of the named Deployment or ReplicaSet in snap.
func ObserveWorkload(snap ClusterSnapshot, kind, namespace, name string) WorkloadObservation {
	switch kind {
	case "Deployment":
		for _, d := range snap.Deployments {
			if d != nil && d.Namespace == namespace && d.Name == name {
				desired := int32(1)
				if d.Spec.Replicas != nil {
					desired = *d.Spec.Replicas
				}
				return WorkloadObservation{
					Found:              true,
					UID:                d.UID,
					Generation:         d.Generation,
					ObservedGeneration: d.Status.ObservedGeneration,
					DesiredReplicas:    desired,
					ReadyReplicas:      d.Status.ReadyReplicas,
					AvailableReplicas:  d.Status.AvailableReplicas,
					UpdatedReplicas:    d.Status.UpdatedReplicas,
				}
			}
		}
	case "ReplicaSet":
		for _, rs := range snap.ReplicaSets {
			if rs != nil && rs.Namespace == namespace && rs.Name == name {
				desired := int32(1)
				if rs.Spec.Replicas != nil {
					desired = *rs.Spec.Replicas
				}
				return WorkloadObservation{
					Found:              true,
					UID:                rs.UID,
					Generation:         rs.Generation,
					ObservedGeneration: rs.Status.ObservedGeneration,
					DesiredReplicas:    desired,
					ReadyReplicas:      rs.Status.ReadyReplicas,
					AvailableReplicas:  rs.Status.AvailableReplicas,
					UpdatedReplicas:    rs.Status.ReadyReplicas,
				}
			}
		}
	}
	return WorkloadObservation{}
}

// CountReadyWorkloadPods counts live, non-terminating, Ready pods belonging to the named
// Deployment or ReplicaSet, excluding excludePodUID if non-empty.
func CountReadyWorkloadPods(snap ClusterSnapshot, kind, namespace, name string, excludePodUID types.UID) int32 {
	allowedRS := make(map[string]bool)
	switch kind {
	case "Deployment":
		for _, rs := range snap.ReplicaSets {
			if rs == nil || rs.Namespace != namespace {
				continue
			}
			for _, ref := range rs.OwnerReferences {
				if ref.Kind == "Deployment" && ref.Name == name {
					allowedRS[rs.Name] = true
					break
				}
			}
		}
	case "ReplicaSet":
		allowedRS[name] = true
	default:
		return 0
	}

	if len(allowedRS) == 0 {
		return 0
	}

	var count int32
	for _, pod := range snap.Pods {
		if pod == nil || pod.Namespace != namespace {
			continue
		}
		if excludePodUID != "" && pod.UID == excludePodUID {
			continue
		}
		if pod.DeletionTimestamp != nil || IsTerminalPod(pod) || pod.Status.Phase != v1.PodRunning || !IsPodReady(pod) {
			continue
		}
		for _, ref := range pod.OwnerReferences {
			if ref.Kind == "ReplicaSet" && allowedRS[ref.Name] {
				count++
				break
			}
		}
	}
	return count
}

// IsTerminalPod reports whether a Pod has reached a terminal phase.
func IsTerminalPod(pod *v1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed
}

// IsPodReady reports whether a Pod currently has PodReady=True.
func IsPodReady(pod *v1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == v1.PodReady && c.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}

// IsChronicallyFailingPod reports whether any init or regular container is in a terminal-like waiting loop.
func IsChronicallyFailingPod(pod *v1.Pod) bool {
	if pod == nil {
		return false
	}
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

// PodCreationAge returns how long ago pod was created relative to now.
func PodCreationAge(pod *v1.Pod, now time.Time) time.Duration {
	if pod == nil || pod.CreationTimestamp.IsZero() {
		return 0
	}
	return now.Sub(pod.CreationTimestamp.Time)
}

// PodStartTime returns the pod's start time, falling back to creation time.
func PodStartTime(pod *v1.Pod) time.Time {
	if pod == nil {
		return time.Time{}
	}
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime.Time
	}
	return pod.CreationTimestamp.Time
}

// PodKey formats namespace/name for a Pod.
func PodKey(pod *v1.Pod) string {
	if pod == nil {
		return ""
	}
	return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
}

// IsNodeSchedulable reports whether a Node is Ready and not cordoned.
func IsNodeSchedulable(node *v1.Node) bool {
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

// OwningReplicaSetKey returns namespace/name of the ReplicaSet owning pod, if any.
func OwningReplicaSetKey(pod *v1.Pod) (string, bool) {
	if pod == nil {
		return "", false
	}
	for _, ref := range pod.OwnerReferences {
		if ref.Kind == "ReplicaSet" && ref.Name != "" {
			return pod.Namespace + "/" + ref.Name, true
		}
	}
	return "", false
}

// WorkloadKey identifies the logical workload owning a ReplicaSet: its owning Deployment if present,
// falling back to the standalone ReplicaSet itself.
func WorkloadKey(rs *appsv1.ReplicaSet) string {
	if rs == nil {
		return ""
	}
	for _, ref := range rs.OwnerReferences {
		if ref.Kind == "Deployment" && ref.Name != "" {
			return "deploy/" + rs.Namespace + "/" + ref.Name
		}
	}
	return "rs/" + rs.Namespace + "/" + rs.Name
}

// IsReplicaSetFullyReady reports whether rs has at least minReplicas desired and all desired replicas ready.
func IsReplicaSetFullyReady(rs *appsv1.ReplicaSet, minReplicas int32) bool {
	if rs == nil {
		return false
	}
	desired := int32(1)
	if rs.Spec.Replicas != nil {
		desired = *rs.Spec.Replicas
	}
	return desired >= minReplicas && rs.Status.ReadyReplicas >= desired
}

// HasHostPathOrEphemeralVolume reports whether pod mounts a HostPath or generic Ephemeral volume.
func HasHostPathOrEphemeralVolume(pod *v1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, vol := range pod.Spec.Volumes {
		if vol.VolumeSource.HostPath != nil || vol.VolumeSource.Ephemeral != nil {
			return true
		}
	}
	return false
}

// CountActivePodsByPVC counts distinct non-terminal Pods referencing each namespace/claimName.
func CountActivePodsByPVC(pods []*v1.Pod) map[string]int {
	counts := make(map[string]int)
	for _, pod := range pods {
		if pod == nil || IsTerminalPod(pod) {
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

// HasSharedRWOClaim reports whether pod mounts a non-multi-node PVC (e.g. ReadWriteOnce)
// that is also referenced by at least one other active Pod in the same namespace.
// Evicting one Pod to another node while another Pod holds the RWO volume attached on the
// source node causes a Multi-Attach mount failure.
func HasSharedRWOClaim(
	pod *v1.Pod,
	pvcPodCount map[string]int,
	pvcMap map[string]*v1.PersistentVolumeClaim,
	pvMap map[string]*v1.PersistentVolume,
) bool {
	if pod == nil {
		return false
	}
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
		if !IsMultiNodePVC(pvc, pv) {
			return true
		}
	}
	return false
}

// IsMultiNodePVC reports whether the bound PV (or PVC if unbound) allows multi-node access.
func IsMultiNodePVC(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume) bool {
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
