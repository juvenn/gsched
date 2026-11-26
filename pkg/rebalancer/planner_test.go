package rebalancer

import (
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gsched/pkg/api"
)

func testNode(name, model string, vram int, interconnect, tier, cost string, gpus int64) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				api.LabelGPUModel:     model,
				api.LabelGPUVRAMGB:    fmt.Sprintf("%d", vram),
				api.LabelInterconnect: interconnect,
				api.LabelPricingTier:  tier,
			},
			Annotations: map[string]string{
				api.AnnotationCostPerGPUHour: cost,
			},
		},
		Status: v1.NodeStatus{
			Allocatable: v1.ResourceList{
				api.ResourceNvidiaGPU: *resource.NewQuantity(gpus, resource.DecimalSI),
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
						Limits:   v1.ResourceList{api.ResourceNvidiaGPU: q},
						Requests: v1.ResourceList{api.ResourceNvidiaGPU: q},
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

func TestPlan(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	baseCfg := DefaultConfig()
	baseCfg.Enabled = true

	spotPrefs := map[string]string{
		api.AnnotationMinVRAMGB:   "24",
		api.AnnotationSpotPolicy:  "preferred",
		api.AnnotationCostProfile: "cheapest",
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

		plan := Plan(now, baseCfg, snap, nil)
		if len(plan) != 1 {
			t.Fatalf("expected 1 eviction candidate, got %d: %+v", len(plan), plan)
		}
		if plan[0].Pod.Name != "llama-8b-1" || plan[0].ToNode != "gpu-l4-spot-2" || plan[0].Reason != ReasonCostSavings {
			t.Fatalf("unexpected plan: %+v", plan[0])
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
		if plan := Plan(now, baseCfg, snap, nil); len(plan) != 0 {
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
		if plan := Plan(now, baseCfg, snap, nil); len(plan) != 0 {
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
		if plan := Plan(now, baseCfg, snap, nil); len(plan) != 0 {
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
		if plan := Plan(now, baseCfg, snap, nil); len(plan) != 0 {
			t.Fatalf("expected 0 evictions for non-ready ReplicaSet, got %+v", plan)
		}
	})

	t.Run("skips standalone pod, young pod, opted-out pod, and cooled-down ReplicaSet", func(t *testing.T) {
		optOut := map[string]string{
			api.AnnotationSpotPolicy: "preferred",
			api.AnnotationRebalance:  "false",
		}
		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 8),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 8),
			},
			ReplicaSets: []*appsv1.ReplicaSet{
				testRS("rs-young", 2, 2),
				testRS("rs-optout", 2, 2),
				testRS("rs-cool", 2, 2),
			},
			Pods: []*v1.Pod{
				testPod("standalone", "gpu-l4-od-1", "", 1, 10*time.Minute, now, spotPrefs),
				testPod("young", "gpu-l4-od-1", "rs-young", 1, 2*time.Minute, now, spotPrefs),
				testPod("optout", "gpu-l4-od-1", "rs-optout", 1, 10*time.Minute, now, optOut),
				testPod("cooled", "gpu-l4-od-1", "rs-cool", 1, 10*time.Minute, now, spotPrefs),
			},
		}
		lastEvicted := map[string]time.Time{
			"default/rs-cool": now.Add(-5 * time.Minute), // < 15m cooldown
		}
		if plan := Plan(now, baseCfg, snap, lastEvicted); len(plan) != 0 {
			t.Fatalf("expected 0 evictions when all pods blocked by guardrails, got %+v", plan)
		}
	})

	t.Run("defragments 1-GPU pod stranded on H100 nvswitch onto pcie node", func(t *testing.T) {
		odPrefs := map[string]string{
			api.AnnotationMinVRAMGB:   "24",
			api.AnnotationSpotPolicy:  "forbidden",
			api.AnnotationCostProfile: "balanced",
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
		plan := Plan(now, baseCfg, snap, nil)
		if len(plan) != 1 || plan[0].Reason != ReasonDefragmentation || plan[0].ToNode != "gpu-l4-od-1" {
			t.Fatalf("expected defragmentation eviction to gpu-l4-od-1, got %+v", plan)
		}
	})

	t.Run("cluster-scaled 4% budget subtracts in-flight unready pods and reserves virtual GPU slots", func(t *testing.T) {
		// 100 running GPU pods across 4 ReplicaSets -> 4% budget = 4.
		// 1 pod is currently unready -> remainingBudget = 3.
		// Target spot node has only 2 free GPUs -> virtual slot reservation caps evictions to 2!
		nodes := []*v1.Node{
			testNode("gpu-l4-od-big", "L4", 24, "pcie", "on-demand", "0.70", 120),
			testNode("gpu-l4-spot-small", "L4", 24, "pcie", "spot", "0.28", 2),
		}
		var rsets []*appsv1.ReplicaSet
		var pods []*v1.Pod

		// 4 distinct ReplicaSets with 25 pods each (100 pods total).
		for r := 0; r < 4; r++ {
			rsName := fmt.Sprintf("rs-%d", r)
			rsets = append(rsets, testRS(rsName, 25, 25))
			for i := 0; i < 25; i++ {
				p := testPod(fmt.Sprintf("pod-%d-%02d", r, i), "gpu-l4-od-big", rsName, 1, 10*time.Minute, now, spotPrefs)
				if r == 3 && i == 0 {
					// Mark 1 pod unready (simulating an in-flight cold start)
					p.Status.Conditions = []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionFalse}}
				}
				pods = append(pods, p)
			}
		}

		plan := Plan(now, baseCfg, ClusterSnapshot{Nodes: nodes, Pods: pods, ReplicaSets: rsets}, nil)
		if len(plan) != 2 {
			t.Fatalf("expected 2 evictions (limited by 2 free GPUs on target node), got %d: %+v", len(plan), plan)
		}
		if plan[0].ReplicaSetKey == plan[1].ReplicaSetKey {
			t.Fatalf("expected at most 1 eviction per ReplicaSet, got %+v", plan)
		}
	})
}
