package scheduler

import (
	"context"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"

	"gsched/internal/kube"
)

func init() {
	metrics.Register()
}

func newIntegrationFramework(t *testing.T, gpuWeight int32, nodes ...*framework.NodeInfo) (framework.Framework, []*framework.NodeInfo) {
	t.Helper()

	rawNodes := make([]*v1.Node, 0, len(nodes))
	var allPods []*v1.Pod
	for _, ni := range nodes {
		rawNodes = append(rawNodes, ni.Node())
		for _, pi := range ni.Pods {
			p := pi.Pod.DeepCopy()
			p.Spec.NodeName = ni.Node().Name
			allPods = append(allPods, p)
		}
	}

	snap := cache.NewSnapshot(allPods, rawNodes)
	reg := runtime.Registry{
		Name:               New,
		queuesort.Name:     queuesort.New,
		defaultbinder.Name: defaultbinder.New,
		noderesources.Name: func(ctx context.Context, plArgs k8sruntime.Object, h framework.Handle) (framework.Plugin, error) {
			return noderesources.NewFit(ctx, plArgs, h, feature.Features{})
		},
	}

	profile := &config.KubeSchedulerProfile{
		SchedulerName: "gsched",
		Plugins: &config.Plugins{
			QueueSort: config.PluginSet{
				Enabled: []config.Plugin{{Name: queuesort.Name}},
			},
			Bind: config.PluginSet{
				Enabled: []config.Plugin{{Name: defaultbinder.Name}},
			},
			PreFilter: config.PluginSet{
				Enabled: []config.Plugin{
					{Name: noderesources.Name},
					{Name: Name},
				},
			},
			Filter: config.PluginSet{
				Enabled: []config.Plugin{
					{Name: noderesources.Name},
					{Name: Name},
				},
			},
			PreScore: config.PluginSet{
				Enabled: []config.Plugin{
					{Name: Name},
				},
			},
			Score: config.PluginSet{
				Enabled: []config.Plugin{
					{Name: noderesources.Name, Weight: 1},
					{Name: Name, Weight: gpuWeight},
				},
			},
		},
		PluginConfig: []config.PluginConfig{
			{
				Name: noderesources.Name,
				Args: &config.NodeResourcesFitArgs{
					ScoringStrategy: &config.ScoringStrategy{
						Type: config.LeastAllocated,
						Resources: []config.ResourceSpec{
							{Name: string(v1.ResourceCPU), Weight: 1},
							{Name: string(v1.ResourceMemory), Weight: 1},
							{Name: string(kube.ResourceNvidiaGPU), Weight: 1},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	fwk, err := runtime.NewFramework(ctx, reg, profile, runtime.WithSnapshotSharedLister(snap))
	if err != nil {
		t.Fatalf("runtime.NewFramework() failed: %v", err)
	}
	return fwk, nodes
}

func TestFrameworkIntegration(t *testing.T) {
	ctx := context.Background()

	t.Run("GPUScheduler weight overrides NodeResourcesFit LeastAllocated to bin-pack", func(t *testing.T) {
		usedSpot := makeGPUNode("gpu-l4-spot-1", "L4", 24, "pcie", "spot", "0.28", 4, 2)
		emptySpot := makeGPUNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4, 0)
		fullSpot := makeGPUNode("gpu-l4-spot-full", "L4", 24, "pcie", "spot", "0.28", 4, 4)
		fwk, nodeInfos := newIntegrationFramework(t, 10, usedSpot, emptySpot, fullSpot)

		pod := makeGPUPod("llama-8b-replica", 1, map[string]string{
			kube.AnnotationMinVRAMGB:   "24",
			kube.AnnotationSpotPolicy:  "preferred",
			kube.AnnotationCostProfile: "cheapest",
		})

		state := framework.NewCycleState()
		_, st, _ := fwk.RunPreFilterPlugins(ctx, state, pod)
		if !st.IsSuccess() {
			t.Fatalf("RunPreFilterPlugins failed: %v", st)
		}

		var feasible []*framework.NodeInfo
		for _, ni := range nodeInfos {
			if fwk.RunFilterPlugins(ctx, state, pod, ni).IsSuccess() {
				feasible = append(feasible, ni)
			}
		}
		if len(feasible) != 2 {
			t.Fatalf("expected 2 feasible nodes (fullSpot filtered by NodeResourcesFit), got %d", len(feasible))
		}

		pluginScores, st := fwk.RunScorePlugins(ctx, state, pod, feasible)
		if !st.IsSuccess() {
			t.Fatalf("RunScorePlugins failed: %v", st)
		}

		totals := make(map[string]int64)
		for _, nps := range pluginScores {
			totals[nps.Name] = nps.TotalScore
		}
		if totals["gpu-l4-spot-1"] <= totals["gpu-l4-spot-2"] {
			t.Fatalf("expected partially-used gpu-l4-spot-1 to beat empty gpu-l4-spot-2: totals=%+v", totals)
		}
	})

	t.Run("non-GPU pod skips GPUScheduler cleanly on unlabeled CPU node", func(t *testing.T) {
		cpuNode := framework.NewNodeInfo()
		cpuNode.SetNode(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-1"},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("16"),
					v1.ResourceMemory: resource.MustParse("64Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
			},
		})
		fwk, nodeInfos := newIntegrationFramework(t, 10, cpuNode)

		pod := makeGPUPod("nginx", 0, nil)
		state := framework.NewCycleState()

		_, st, _ := fwk.RunPreFilterPlugins(ctx, state, pod)
		if !st.IsSuccess() {
			t.Fatalf("RunPreFilterPlugins failed for non-GPU pod: %v", st)
		}

		if st := fwk.RunFilterPlugins(ctx, state, pod, nodeInfos[0]); !st.IsSuccess() {
			t.Fatalf("RunFilterPlugins rejected non-GPU pod on CPU node: %v", st)
		}

		if st := fwk.RunPreScorePlugins(ctx, state, pod, nodeInfos); !st.IsSuccess() {
			t.Fatalf("RunPreScorePlugins failed for non-GPU pod: %v", st)
		}

		if _, st := fwk.RunScorePlugins(ctx, state, pod, nodeInfos); !st.IsSuccess() {
			t.Fatalf("RunScorePlugins failed for non-GPU pod: %v", st)
		}
	})
}
