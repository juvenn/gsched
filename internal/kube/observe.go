package kube

import (
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
)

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
