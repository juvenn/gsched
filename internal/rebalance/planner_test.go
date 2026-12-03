package rebalance

import (
	"context"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"

	"gsched/internal/kube"
	"gsched/internal/scheduler"
)

func testEvaluatorFactory(profile *schedconfig.KubeSchedulerProfile) EvaluatorFactory {
	return func(snap kube.ClusterSnapshot) (PlacementEvaluator, error) {
		return scheduler.NewSimulator(snap, profile)
	}
}

func testNode(name, model string, vram int, interconnect, tier, cost string, gpus int64) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				kube.LabelGPUModel:     model,
				kube.LabelGPUVRAMGB:    fmt.Sprintf("%d", vram),
				kube.LabelInterconnect: interconnect,
				kube.LabelPricingTier:  tier,
			},
			Annotations: map[string]string{
				kube.AnnotationCostPerGPUHour: cost,
			},
		},
		Status: v1.NodeStatus{
			Allocatable: v1.ResourceList{
				v1.ResourceCPU:        resource.MustParse("32"),
				v1.ResourceMemory:     resource.MustParse("128Gi"),
				v1.ResourcePods:       resource.MustParse("110"),
				kube.ResourceNvidiaGPU: *resource.NewQuantity(gpus, resource.DecimalSI),
			},
			Conditions: []v1.NodeCondition{
				{Type: v1.NodeReady, Status: v1.ConditionTrue},
			},
		},
	}
}

func testRS(name string, replicas, ready int32) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       appsv1.ReplicaSetSpec{Replicas: &replicas},
		Status:     appsv1.ReplicaSetStatus{ReadyReplicas: ready},
	}
}

func testPod(name, nodeName, rsName string, gpus int64, age time.Duration, now time.Time, annotations map[string]string) *v1.Pod {
	start := metav1.NewTime(now.Add(-age))
	q := *resource.NewQuantity(gpus, resource.DecimalSI)
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			UID:               types.UID("uid-" + name),
			Annotations:       annotations,
			CreationTimestamp: start,
		},
		Spec: v1.PodSpec{
			SchedulerName: "gsched",
			NodeName:      nodeName,
			Containers: []v1.Container{
				{
					Name: "vllm",
					Resources: v1.ResourceRequirements{
						Limits:   v1.ResourceList{kube.ResourceNvidiaGPU: q},
						Requests: v1.ResourceList{kube.ResourceNvidiaGPU: q},
					},
				},
			},
		},
		Status: v1.PodStatus{
			Phase:     v1.PodRunning,
			StartTime: &start,
			Conditions: []v1.PodCondition{
				{Type: v1.PodReady, Status: v1.ConditionTrue},
			},
		},
	}
	if rsName != "" {
		p.OwnerReferences = []metav1.OwnerReference{
			{Kind: "ReplicaSet", Name: rsName},
		}
	}
	return p
}

func TestSelectNext(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	baseCfg := DefaultConfig()
	baseCfg.Enabled = true
	baseCfg.EvaluatorFactory = testEvaluatorFactory(nil)

	spotPrefs := map[string]string{
		kube.AnnotationMinVRAMGB:   "24",
		kube.AnnotationSpotPolicy:  "preferred",
		kube.AnnotationCostProfile: "cheapest",
	}

	t.Run("spillover pod on L4 on-demand moves to newly available L4 spot", func(t *testing.T) {
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
			Pods: []*v1.Pod{
				testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs),
			},
		}

		cand, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok {
			t.Fatalf("expected 1 eviction candidate, got none")
		}
		if cand.Pod.Name != "llama-8b-1" || cand.ToNode != "gpu-l4-spot-2" || cand.Reason != ReasonCostSavings {
			t.Fatalf("unexpected candidate: %+v", cand)
		}
	})

	t.Run("skips single-replica ReplicaSet to prevent full-service downtime", func(t *testing.T) {
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("solo-rs", 1, 1)},
			Pods: []*v1.Pod{
				testPod("solo-1", "gpu-l4-od-1", "solo-rs", 1, 10*time.Minute, now, spotPrefs),
			},
		}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for single-replica ReplicaSet, got %+v", plan)
		}
	})

	t.Run("below min savings threshold does not evict", func(t *testing.T) {
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-a", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-b", "L4", 24, "pcie", "on-demand", "0.63", 4), // 10% cheaper < 20%
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-1", 2, 2)},
			Pods: []*v1.Pod{
				testPod("p1", "gpu-l4-a", "rs-1", 1, 10*time.Minute, now, spotPrefs),
			},
		}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for 10%% savings, got %+v", plan)
		}
	})

	t.Run("pauses entire cycle when any gsched GPU pod is Pending", func(t *testing.T) {
		pendingPod := testPod("rollout-new", "", "rs-2", 1, 10*time.Second, now, spotPrefs)
		pendingPod.Status.Phase = v1.PodPending
		pendingPod.Status.Conditions = nil

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-1", 2, 2), testRS("rs-2", 2, 1)},
			Pods: []*v1.Pod{
				testPod("p1", "gpu-l4-od-1", "rs-1", 1, 10*time.Minute, now, spotPrefs),
				pendingPod,
			},
		}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions while Pending GPU pod exists, got %+v", plan)
		}
	})

	t.Run("skips pod whose owning ReplicaSet is mid-rollout (not fully ready)", func(t *testing.T) {
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-1", 2, 1)},
			Pods: []*v1.Pod{
				testPod("p1", "gpu-l4-od-1", "rs-1", 1, 10*time.Minute, now, spotPrefs),
			},
		}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for non-ready ReplicaSet, got %+v", plan)
		}
	})

	t.Run("skips standalone pod, young pod, and opted-out pod", func(t *testing.T) {
		optOut := map[string]string{
			kube.AnnotationSpotPolicy: "preferred",
			kube.AnnotationRebalance:  "false",
		}
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 8),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 8),
			},
			ReplicaSets: []*appsv1.ReplicaSet{
				testRS("rs-young", 2, 2),
				testRS("rs-optout", 2, 2),
			},
			Pods: []*v1.Pod{
				testPod("standalone", "gpu-l4-od-1", "", 1, 10*time.Minute, now, spotPrefs),
				testPod("young", "gpu-l4-od-1", "rs-young", 1, 2*time.Minute, now, spotPrefs),
				testPod("optout", "gpu-l4-od-1", "rs-optout", 1, 10*time.Minute, now, optOut),
			},
		}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when all pods blocked by guardrails, got %+v", plan)
		}
	})

	t.Run("selects single highest-savings candidate deterministically across multiple eligible workloads", func(t *testing.T) {
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 8),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 8),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-small", 2, 2), testRS("rs-big", 2, 2)},
			Pods: []*v1.Pod{
				testPod("small-1gpu", "gpu-l4-od-1", "rs-small", 1, 10*time.Minute, now, spotPrefs),
				testPod("big-2gpu", "gpu-l4-od-1", "rs-big", 2, 10*time.Minute, now, spotPrefs),
			},
		}

		cand, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || cand.Pod.Name != "big-2gpu" || cand.ToNode != "gpu-l4-spot-2" {
			t.Fatalf("expected single highest-savings candidate big-2gpu -> gpu-l4-spot-2, got ok=%v cand=%+v", ok, cand)
		}
	})

	t.Run("defragments 1-GPU pod stranded on H100 nvswitch onto pcie node", func(t *testing.T) {
		odPrefs := map[string]string{
			kube.AnnotationMinVRAMGB:   "24",
			kube.AnnotationSpotPolicy:  "forbidden",
			kube.AnnotationCostProfile: "balanced",
		}
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				// Same cost to specifically exercise the defragmentation rule (not just cost-savings).
				testNode("gpu-h100-od-1", "H100", 80, "nvswitch", "on-demand", "0.70", 8),
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-small", 2, 2)},
			Pods: []*v1.Pod{
				testPod("small-1gpu", "gpu-h100-od-1", "rs-small", 1, 10*time.Minute, now, odPrefs),
			},
		}
		cand, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || cand.Reason != ReasonDefragmentation || cand.ToNode != "gpu-l4-od-1" {
			t.Fatalf("expected defragmentation eviction to gpu-l4-od-1, got ok=%v cand=%+v", ok, cand)
		}
	})

	t.Run("skips cheaper node with untolerated taint and allows when tolerated", func(t *testing.T) {
		spot := testNode("gpu-l4-spot-tainted", "L4", 24, "pcie", "spot", "0.28", 4)
		spot.Spec.Taints = []v1.Taint{{Key: "dedicated", Value: "batch", Effect: v1.TaintEffectNoSchedule}}

		pod := testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs)
		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4), spot},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
			Pods:        []*v1.Pod{pod},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for untolerated tainted node, got %+v", plan)
		}

		pod.Spec.Tolerations = []v1.Toleration{{Key: "dedicated", Operator: v1.TolerationOpEqual, Value: "batch", Effect: v1.TaintEffectNoSchedule}}
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); !ok || plan.ToNode != "gpu-l4-spot-tainted" {
			t.Fatalf("expected eviction to gpu-l4-spot-tainted once tolerated, got %+v", plan)
		}
	})

	t.Run("respects nodeSelector and required nodeAffinity", func(t *testing.T) {
		spot := testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4)
		spot.Labels["pool"] = "batch"

		od := testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4)
		od.Labels["pool"] = "online"

		pod := testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs)
		pod.Spec.NodeSelector = map[string]string{"pool": "online"}

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{od, spot},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
			Pods:        []*v1.Pod{pod},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when nodeSelector does not match target node, got %+v", plan)
		}

		spot.Labels["pool"] = "online"
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); !ok || plan.ToNode != "gpu-l4-spot-2" {
			t.Fatalf("expected eviction once target node matches nodeSelector, got %+v", plan)
		}
	})

	t.Run("skips cheaper node with insufficient memory despite free GPUs", func(t *testing.T) {
		spot := testNode("gpu-l4-spot-lowmem", "L4", 24, "pcie", "spot", "0.28", 4)
		spot.Status.Allocatable[v1.ResourceMemory] = resource.MustParse("16Gi")

		pod := testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs)
		pod.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("32Gi")

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4), spot},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
			Pods:        []*v1.Pod{pod},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when target node lacks memory, got %+v", plan)
		}
	})

	t.Run("respects PodTopologySpread DoNotSchedule across zones", func(t *testing.T) {
		spotZoneA := testNode("gpu-l4-spot-a", "L4", 24, "pcie", "spot", "0.28", 4)
		spotZoneA.Labels["topology.kubernetes.io/zone"] = "us-east-1a"

		odZoneB := testNode("gpu-l4-od-b", "L4", 24, "pcie", "on-demand", "0.70", 4)
		odZoneB.Labels["topology.kubernetes.io/zone"] = "us-east-1b"

		spread := []v1.TopologySpreadConstraint{{
			MaxSkew:           1,
			TopologyKey:       "topology.kubernetes.io/zone",
			WhenUnsatisfiable: v1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "llama-spread"}},
		}}

		podA := testPod("llama-a", "gpu-l4-spot-a", "llama-spread-rs", 1, 10*time.Minute, now, spotPrefs)
		podA.Labels = map[string]string{"app": "llama-spread"}
		podA.Spec.TopologySpreadConstraints = spread

		podB := testPod("llama-b", "gpu-l4-od-b", "llama-spread-rs", 1, 10*time.Minute, now, spotPrefs)
		podB.Labels = map[string]string{"app": "llama-spread"}
		podB.Spec.TopologySpreadConstraints = spread

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{spotZoneA, odZoneB},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-spread-rs", 2, 2)},
			Pods:        []*v1.Pod{podA, podB},
		}

		// Moving podB from zone-b to zone-a would make skew = 2 - 0 = 2 > maxSkew(1).
		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions due to PodTopologySpread maxSkew=1, got %+v", plan)
		}
	})

	t.Run("respects cross-namespace PodAntiAffinity with namespaceSelector", func(t *testing.T) {
		spot := testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4)
		spot.Labels["kubernetes.io/hostname"] = "gpu-l4-spot-2"

		od := testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4)
		od.Labels["kubernetes.io/hostname"] = "gpu-l4-od-1"

		// Conflicting pod running on gpu-l4-spot-2 in a different namespace ("other-ns").
		blocker := testPod("blocker", "gpu-l4-spot-2", "", 1, 10*time.Minute, now, nil)
		blocker.Namespace = "other-ns"
		blocker.Labels = map[string]string{"conflict": "true"}

		pod := testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs)
		pod.Spec.Affinity = &v1.Affinity{
			PodAntiAffinity: &v1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
					TopologyKey:       "kubernetes.io/hostname",
					NamespaceSelector: &metav1.LabelSelector{}, // all namespaces
					LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"conflict": "true"}},
				}},
			},
		}

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{od, spot},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
			Pods:        []*v1.Pod{pod, blocker},
			Namespaces: []*v1.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "other-ns"}},
			},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions due to cross-namespace PodAntiAffinity, got %+v", plan)
		}
	})

	t.Run("stale Pending GPU pod beyond PendingGracePeriod does not freeze rebalancing", func(t *testing.T) {
		stalePending := testPod("stuck-vram", "", "rs-broken", 1, 15*time.Minute, now, spotPrefs)
		stalePending.Status.Phase = v1.PodPending
		stalePending.Status.Conditions = nil

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2), testRS("rs-broken", 2, 0)},
			Pods: []*v1.Pod{
				testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs),
				stalePending,
			},
		}

		cand, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || cand.Pod.Name != "llama-8b-1" || cand.ToNode != "gpu-l4-spot-2" {
			t.Fatalf("expected stale Pending pod not to block healthy rebalancing, got ok=%v cand=%+v", ok, cand)
		}
	})

	t.Run("rebalances shared network PVC while blocking incompatible zonal PVC, local PV, CSI volume limits, and hostPath", func(t *testing.T) {
		// 1. Shared ReadOnlyMany network PVC (e.g. EFS/Filestore model weights, no nodeAffinity) -> MUST rebalance.
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		sharedPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "shared-models", Namespace: "default", Annotations: boundAnno},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadOnlyMany},
				VolumeName:  "pv-shared-models",
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		sharedPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-shared-models"},
			Spec: v1.PersistentVolumeSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadOnlyMany},
				Capacity:    v1.ResourceList{v1.ResourceStorage: resource.MustParse("500Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					NFS: &v1.NFSVolumeSource{Server: "nfs.internal", Path: "/models"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		// 2. Zonal EBS/PD PVC bound to zone-a -> MUST NOT move to cheaper Spot node in zone-b.
		zonalPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "zonal-weights", Namespace: "default", Annotations: boundAnno},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				VolumeName:  "pv-zonal-a",
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		zonalPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-zonal-a"},
			Spec: v1.PersistentVolumeSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Capacity:    v1.ResourceList{v1.ResourceStorage: resource.MustParse("100Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-zonal-a"},
				},
				NodeAffinity: &v1.VolumeNodeAffinity{
					Required: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{{
							MatchExpressions: []v1.NodeSelectorRequirement{{
								Key:      "topology.kubernetes.io/zone",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{"us-east-1a"},
							}},
						}},
					},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		// 3. Local PV pinned to gpu-l4-od-1 -> MUST NOT move to any other node.
		localPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "local-nvme", Namespace: "default", Annotations: boundAnno},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				VolumeName:  "pv-local-od1",
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		localPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-local-od1"},
			Spec: v1.PersistentVolumeSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Capacity:    v1.ResourceList{v1.ResourceStorage: resource.MustParse("200Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					Local: &v1.LocalVolumeSource{Path: "/mnt/nvme0"},
				},
				NodeAffinity: &v1.VolumeNodeAffinity{
					Required: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{{
							MatchExpressions: []v1.NodeSelectorRequirement{{
								Key:      "kubernetes.io/hostname",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{"gpu-l4-od-1"},
							}},
						}},
					},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		odZoneA := testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 8)
		odZoneA.Labels["topology.kubernetes.io/zone"] = "us-east-1a"
		odZoneA.Labels["kubernetes.io/hostname"] = "gpu-l4-od-1"

		spotZoneB := testNode("gpu-l4-spot-b", "L4", 24, "pcie", "spot", "0.28", 8)
		spotZoneB.Labels["topology.kubernetes.io/zone"] = "us-east-1b"
		spotZoneB.Labels["kubernetes.io/hostname"] = "gpu-l4-spot-b"

		sharedPod := testPod("shared-pvc-pod", "gpu-l4-od-1", "rs-shared", 1, 10*time.Minute, now, spotPrefs)
		sharedPod.Spec.Volumes = []v1.Volume{
			{Name: "models", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-models"}}},
		}

		zonalPod := testPod("zonal-pvc-pod", "gpu-l4-od-1", "rs-zonal", 1, 10*time.Minute, now, spotPrefs)
		zonalPod.Spec.Volumes = []v1.Volume{
			{Name: "weights", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "zonal-weights"}}},
		}

		localPod := testPod("local-pv-pod", "gpu-l4-od-1", "rs-local", 1, 10*time.Minute, now, spotPrefs)
		localPod.Spec.Volumes = []v1.Volume{
			{Name: "nvme", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "local-nvme"}}},
		}

		hostPathPod := testPod("hostpath-pod", "gpu-l4-od-1", "rs-hp", 1, 10*time.Minute, now, spotPrefs)
		hostPathPod.Spec.Volumes = []v1.Volume{
			{Name: "local", VolumeSource: v1.VolumeSource{HostPath: &v1.HostPathVolumeSource{Path: "/mnt/nvme"}}},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{odZoneA, spotZoneB},
			ReplicaSets: []*appsv1.ReplicaSet{
				testRS("rs-shared", 2, 2),
				testRS("rs-zonal", 2, 2),
				testRS("rs-local", 2, 2),
				testRS("rs-hp", 2, 2),
			},
			Pods: []*v1.Pod{sharedPod, zonalPod, localPod, hostPathPod},
			PVCs: []*v1.PersistentVolumeClaim{sharedPVC, zonalPVC, localPVC},
			PVs:  []*v1.PersistentVolume{sharedPV, zonalPV, localPV},
		}

		cand, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || cand.Pod.Name != "shared-pvc-pod" || cand.ToNode != "gpu-l4-spot-b" {
			t.Fatalf("expected only shared-pvc-pod to rebalance to gpu-l4-spot-b, got ok=%v cand=%+v", ok, cand)
		}

		// After shared-pvc-pod has moved and a cheaper Spot node in zone-a exists, zonal-pvc-pod
		// becomes the next selected move (local-pv-pod & hostpath-pod stay blocked).
		spotZoneA := testNode("gpu-l4-spot-a", "L4", 24, "pcie", "spot", "0.28", 8)
		spotZoneA.Labels["topology.kubernetes.io/zone"] = "us-east-1a"
		spotZoneA.Labels["kubernetes.io/hostname"] = "gpu-l4-spot-a"
		snap.Nodes = append(snap.Nodes, spotZoneA)
		snap.Pods = []*v1.Pod{zonalPod, localPod, hostPathPod}

		cand, ok = SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || cand.Pod.Name != "zonal-pvc-pod" || cand.ToNode != "gpu-l4-spot-a" {
			t.Fatalf("expected zonal-pvc-pod to target gpu-l4-spot-a, got ok=%v cand=%+v", ok, cand)
		}

		// Once zonal-pvc-pod is gone, neither local-pv-pod nor hostpath-pod may be selected.
		snap.Pods = []*v1.Pod{localPod, hostPathPod}
		if cand, ok = SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected local-pv-pod and hostpath-pod to remain blocked, got %+v", cand)
		}
	})

	t.Run("respects CSI NodeVolumeLimits when target node is at max attached volumes", func(t *testing.T) {
		maxOne := int32(1)
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		pvcExisting := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-existing", Namespace: "default", Annotations: boundAnno},
			Spec:       v1.PersistentVolumeClaimSpec{VolumeName: "pv-existing"},
			Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		pvExisting := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-existing"},
			Spec: v1.PersistentVolumeSpec{
				Capacity: v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-existing"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}
		pvcCandidate := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-cand", Namespace: "default", Annotations: boundAnno},
			Spec:       v1.PersistentVolumeClaimSpec{VolumeName: "pv-cand"},
			Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		pvCandidate := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-cand"},
			Spec: v1.PersistentVolumeSpec{
				Capacity: v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-cand"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		// Target Spot node has CSI attachment limit = 1 and already runs a pod using pvc-existing.
		csiNodeSpot := &storagev1.CSINode{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-2"},
			Spec: storagev1.CSINodeSpec{
				Drivers: []storagev1.CSINodeDriver{{
					Name:        "ebs.csi.aws.com",
					NodeID:      "i-spot-2",
					Allocatable: &storagev1.VolumeNodeResources{Count: &maxOne},
				}},
			},
		}

		existingOnSpot := testPod("existing-spot", "gpu-l4-spot-2", "rs-existing", 1, 10*time.Minute, now, spotPrefs)
		existingOnSpot.Spec.Volumes = []v1.Volume{
			{Name: "v1", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-existing"}}},
		}
		candOnOD := testPod("cand-od", "gpu-l4-od-1", "rs-cand", 1, 10*time.Minute, now, spotPrefs)
		candOnOD.Spec.Volumes = []v1.Volume{
			{Name: "v2", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-cand"}}},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-existing", 2, 2), testRS("rs-cand", 2, 2)},
			Pods:        []*v1.Pod{existingOnSpot, candOnOD},
			PVCs:        []*v1.PersistentVolumeClaim{pvcExisting, pvcCandidate},
			PVs:         []*v1.PersistentVolume{pvExisting, pvCandidate},
			CSINodes:    []*storagev1.CSINode{csiNodeSpot},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when target node exceeds CSI NodeVolumeLimits, got %+v", plan)
		}
	})

	t.Run("respects dangling VolumeAttachment without a Pod on target node", func(t *testing.T) {
		maxOne := int32(1)
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		pvDetachingName := "pv-detaching"
		pvDetaching := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvDetachingName},
			Spec: v1.PersistentVolumeSpec{
				Capacity: v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-detaching"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}
		pvcCand := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-cand", Namespace: "default", Annotations: boundAnno},
			Spec:       v1.PersistentVolumeClaimSpec{VolumeName: "pv-cand"},
			Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		pvCand := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-cand"},
			Spec: v1.PersistentVolumeSpec{
				Capacity: v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-cand"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}
		csiNodeSpot := &storagev1.CSINode{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-2"},
			Spec: storagev1.CSINodeSpec{
				Drivers: []storagev1.CSINodeDriver{{
					Name:        "ebs.csi.aws.com",
					NodeID:      "i-spot-2",
					Allocatable: &storagev1.VolumeNodeResources{Count: &maxOne},
				}},
			},
		}
		// Dangling VolumeAttachment (e.g. delayed detach) with NO running Pod on gpu-l4-spot-2.
		danglingVA := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "csi-att-detaching"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: "ebs.csi.aws.com",
				NodeName: "gpu-l4-spot-2",
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvDetachingName},
			},
			Status: storagev1.VolumeAttachmentStatus{Attached: true},
		}

		candOnOD := testPod("cand-od", "gpu-l4-od-1", "rs-cand", 1, 10*time.Minute, now, spotPrefs)
		candOnOD.Spec.Volumes = []v1.Volume{
			{Name: "v2", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-cand"}}},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets:       []*appsv1.ReplicaSet{testRS("rs-cand", 2, 2)},
			Pods:              []*v1.Pod{candOnOD},
			PVCs:              []*v1.PersistentVolumeClaim{pvcCand},
			PVs:               []*v1.PersistentVolume{pvDetaching, pvCand},
			CSINodes:          []*storagev1.CSINode{csiNodeSpot},
			VolumeAttachments: []*storagev1.VolumeAttachment{danglingVA},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when dangling VolumeAttachment exhausts CSI limit, got %+v", plan)
		}
	})

	t.Run("excludes pods with generic ephemeral volumes even when existing generated PVC is bound", func(t *testing.T) {
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		ephemeralPod := testPod("eph-pod", "gpu-l4-od-1", "rs-eph", 1, 10*time.Minute, now, spotPrefs)
		ephemeralPod.Spec.Volumes = []v1.Volume{
			{
				Name: "scratch",
				VolumeSource: v1.VolumeSource{
					Ephemeral: &v1.EphemeralVolumeSource{
						VolumeClaimTemplate: &v1.PersistentVolumeClaimTemplate{
							Spec: v1.PersistentVolumeClaimSpec{
								AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
							},
						},
					},
				},
			},
		}
		// Existing generated claim owned by eph-pod: replacement pod would need fresh provisioning.
		isController := true
		oldGeneratedPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "eph-pod-scratch",
				Namespace:   "default",
				Annotations: boundAnno,
				OwnerReferences: []metav1.OwnerReference{{
					Kind:       "Pod",
					Name:       ephemeralPod.Name,
					UID:        ephemeralPod.UID,
					Controller: &isController,
				}},
			},
			Spec:   v1.PersistentVolumeClaimSpec{VolumeName: "pv-old-eph"},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		oldPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-old-eph"},
			Spec: v1.PersistentVolumeSpec{
				Capacity: v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-old-eph"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-eph", 2, 2)},
			Pods:        []*v1.Pod{ephemeralPod},
			PVCs:        []*v1.PersistentVolumeClaim{oldGeneratedPVC},
			PVs:         []*v1.PersistentVolume{oldPV},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for pod with generic ephemeral volume, got %+v", plan)
		}
	})

	t.Run("skips shared ReadWriteOnce PVC across two replicas on source node to avoid Multi-Attach", func(t *testing.T) {
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		rwoPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "shared-rwo", Namespace: "default", Annotations: boundAnno},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				VolumeName:  "pv-shared-rwo",
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		rwoPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-shared-rwo"},
			Spec: v1.PersistentVolumeSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Capacity:    v1.ResourceList{v1.ResourceStorage: resource.MustParse("100Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-shared-rwo"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		// Two replicas on gpu-l4-od-1 sharing the same RWO PVC.
		rep1 := testPod("rwo-rep-1", "gpu-l4-od-1", "rs-rwo", 1, 10*time.Minute, now, spotPrefs)
		rep1.Spec.Volumes = []v1.Volume{
			{Name: "weights", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-rwo"}}},
		}
		rep2 := testPod("rwo-rep-2", "gpu-l4-od-1", "rs-rwo", 1, 10*time.Minute, now, spotPrefs)
		rep2.Spec.Volumes = []v1.Volume{
			{Name: "weights", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-rwo"}}},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-rwo", 2, 2)},
			Pods:        []*v1.Pod{rep1, rep2},
			PVCs:        []*v1.PersistentVolumeClaim{rwoPVC},
			PVs:         []*v1.PersistentVolume{rwoPV},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions for two replicas sharing a ReadWriteOnce PVC, got %+v", plan)
		}
	})

	t.Run("does not evict when default kube-scheduler scorers outweigh GPUScheduler gain", func(t *testing.T) {
		// Both nodes are On-Demand L4 (25% cost savings: $0.70 -> $0.52), so GPUScheduler gives
		// gpu-l4-cheap a modest edge (+35*10 = +350 pts under balanced profile, or +180 pts).
		// However, gpu-l4-cheap carries a PreferNoSchedule taint (-300 pts) and the pod has a
		// soft preferredDuringScheduling nodeAffinity favoring gpu-l4-od-1 (+200 pts).
		// Combined default scorers (+500 pts for current node) outweigh GPUScheduler's gain,
		// so the real scheduler would place the pod back on gpu-l4-od-1 -> must NOT evict!
		od := testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4)
		od.Labels["zone-pref"] = "primary"

		cheaper := testNode("gpu-l4-cheap", "L4", 24, "pcie", "on-demand", "0.52", 4)
		cheaper.Labels["zone-pref"] = "secondary"
		cheaper.Spec.Taints = []v1.Taint{{
			Key:    "avoid-me",
			Value:  "true",
			Effect: v1.TaintEffectPreferNoSchedule,
		}}

		odBalanced := map[string]string{
			kube.AnnotationMinVRAMGB:   "24",
			kube.AnnotationSpotPolicy:  "forbidden",
			kube.AnnotationCostProfile: "balanced",
		}
		pod := testPod("soft-pref-pod", "gpu-l4-od-1", "rs-soft", 1, 10*time.Minute, now, odBalanced)
		pod.Spec.Affinity = &v1.Affinity{
			NodeAffinity: &v1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []v1.PreferredSchedulingTerm{{
					Weight: 100,
					Preference: v1.NodeSelectorTerm{
						MatchExpressions: []v1.NodeSelectorRequirement{{
							Key:      "zone-pref",
							Operator: v1.NodeSelectorOpIn,
							Values:   []string{"primary"},
						}},
					},
				}},
			},
		}

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{od, cheaper},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-soft", 2, 2)},
			Pods:        []*v1.Pod{pod},
		}

		if plan, ok := SelectNext(context.Background(), now, baseCfg, snap); ok {
			t.Fatalf("expected 0 evictions when PreferNoSchedule + soft NodeAffinity outweigh GPUScheduler gain, got %+v", plan)
		}

		// Removing the PreferNoSchedule taint and soft affinity lets GPUScheduler's 25% savings win cleanly.
		cheaper.Spec.Taints = nil
		pod.Spec.Affinity = nil
		plan, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || plan.ToNode != "gpu-l4-cheap" {
			t.Fatalf("expected eviction to gpu-l4-cheap once competing soft scorers are removed, got %+v", plan)
		}
	})

	t.Run("rebalances exclusively used ReadWriteOncePod PVC without stale usedPVCSet rejection", func(t *testing.T) {
		boundAnno := map[string]string{"pv.kubernetes.io/bind-completed": "yes"}
		rwopPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "exclusive-rwop", Namespace: "default", Annotations: boundAnno},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOncePod},
				VolumeName:  "pv-exclusive-rwop",
			},
			Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
		}
		rwopPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-exclusive-rwop"},
			Spec: v1.PersistentVolumeSpec{
				AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOncePod},
				Capacity:    v1.ResourceList{v1.ResourceStorage: resource.MustParse("50Gi")},
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-rwop"},
				},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeBound},
		}

		pod := testPod("rwop-pod", "gpu-l4-od-1", "rs-rwop", 1, 10*time.Minute, now, spotPrefs)
		pod.Spec.Volumes = []v1.Volume{
			{Name: "weights", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "exclusive-rwop"}}},
		}

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-rwop", 2, 2)},
			Pods:        []*v1.Pod{pod},
			PVCs:        []*v1.PersistentVolumeClaim{rwopPVC},
			PVs:         []*v1.PersistentVolume{rwopPV},
		}

		plan, ok := SelectNext(context.Background(), now, baseCfg, snap)
		if !ok || plan.Pod.Name != "rwop-pod" || plan.ToNode != "gpu-l4-spot-2" {
			t.Fatalf("expected exclusively used RWOP PVC pod to rebalance to gpu-l4-spot-2, got %+v", plan)
		}
	})

	t.Run("honors customized KubeSchedulerProfile weights in simulator", func(t *testing.T) {
		customYAML := `apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
profiles:
  - schedulerName: gsched
    plugins:
      preFilter:
        enabled:
          - name: GPUScheduler
      filter:
        enabled:
          - name: GPUScheduler
      preScore:
        enabled:
          - name: GPUScheduler
      score:
        enabled:
          - name: GPUScheduler
            weight: 1
`
		obj, _, err := scheme.Codecs.UniversalDecoder().Decode([]byte(customYAML), nil, nil)
		if err != nil {
			t.Fatalf("decoding custom scheduler config: %v", err)
		}
		customProfile := &obj.(*schedconfig.KubeSchedulerConfiguration).Profiles[0]

		spot := testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4)
		spot.Spec.Taints = []v1.Taint{{Key: "prefer-avoid", Value: "true", Effect: v1.TaintEffectPreferNoSchedule}}

		snap := ClusterSnapshot{
			Nodes:       []*v1.Node{testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4), spot},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-custom", 2, 2)},
			Pods:        []*v1.Pod{testPod("custom-pod", "gpu-l4-od-1", "rs-custom", 1, 10*time.Minute, now, spotPrefs)},
		}

		// With custom GPUScheduler weight=1 (max 100 pts), PreferNoSchedule (weight=3 -> 300 pts) wins on od-1 -> 0 evictions.
		cfgLowWeight := baseCfg
		cfgLowWeight.EvaluatorFactory = testEvaluatorFactory(customProfile)
		if plan, ok := SelectNext(context.Background(), now, cfgLowWeight, snap); ok {
			t.Fatalf("expected 0 evictions with custom GPUScheduler weight=1 against PreferNoSchedule, got %+v", plan)
		}

		// With default weight=10 (850 vs 670 = +180? wait: spot has +400+ in GPUScheduler? Actually 850 vs 670+300=970,
		// so verify higher custom weight=30 flips the decision to gpu-l4-spot-2).
		highWeightProfile := customProfile.DeepCopy()
		for i := range highWeightProfile.Plugins.Score.Enabled {
			if highWeightProfile.Plugins.Score.Enabled[i].Name == "GPUScheduler" {
				highWeightProfile.Plugins.Score.Enabled[i].Weight = 30
			}
		}
		cfgHighWeight := baseCfg
		cfgHighWeight.EvaluatorFactory = testEvaluatorFactory(highWeightProfile)
		if cand, ok := SelectNext(context.Background(), now, cfgHighWeight, snap); !ok || cand.ToNode != "gpu-l4-spot-2" {
			t.Fatalf("expected eviction to gpu-l4-spot-2 with custom GPUScheduler weight=30, got ok=%v cand=%+v", ok, cand)
		}
	})
}
