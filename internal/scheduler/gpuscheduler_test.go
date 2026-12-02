package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/internal/kube"
)

func makeGPUNode(name, model string, vram int, interconnect, tier, cost string, totalGPUs int64, usedGPUs int64) *framework.NodeInfo {
	node := &v1.Node{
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
				kube.ResourceNvidiaGPU: *resource.NewQuantity(totalGPUs, resource.DecimalSI),
			},
			Capacity: v1.ResourceList{
				v1.ResourceCPU:        resource.MustParse("32"),
				v1.ResourceMemory:     resource.MustParse("128Gi"),
				v1.ResourcePods:       resource.MustParse("110"),
				kube.ResourceNvidiaGPU: *resource.NewQuantity(totalGPUs, resource.DecimalSI),
			},
		},
	}

	var existingPods []*v1.Pod
	if usedGPUs > 0 {
		existingPods = append(existingPods, makeGPUPod("existing-pod", usedGPUs, nil))
	}
	ni := framework.NewNodeInfo(existingPods...)
	ni.SetNode(node)
	return ni
}

func makeGPUPod(name string, gpus int64, annotations map[string]string) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Annotations: annotations,
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{Name: "inference"},
			},
		},
	}
	if gpus > 0 {
		q := *resource.NewQuantity(gpus, resource.DecimalSI)
		p.Spec.Containers[0].Resources.Limits = v1.ResourceList{kube.ResourceNvidiaGPU: q}
		p.Spec.Containers[0].Resources.Requests = v1.ResourceList{kube.ResourceNvidiaGPU: q}
	}
	return p
}

func newTestPlugin(t *testing.T, nodes ...*framework.NodeInfo) *GPUScheduler {
	t.Helper()
	rawNodes := make([]*v1.Node, 0, len(nodes))
	for _, ni := range nodes {
		rawNodes = append(rawNodes, ni.Node())
	}
	var allPods []*v1.Pod
	for _, ni := range nodes {
		for _, pi := range ni.Pods {
			p := pi.Pod.DeepCopy()
			p.Spec.NodeName = ni.Node().Name
			allPods = append(allPods, p)
		}
	}

	snap := cache.NewSnapshot(allPods, rawNodes)
	handle := &fakeHandle{snapshot: snap}
	p, err := New(context.Background(), nil, handle)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	return p.(*GPUScheduler)
}

type fakeHandle struct {
	framework.Handle
	snapshot framework.SharedLister
}

func (f *fakeHandle) SnapshotSharedLister() framework.SharedLister {
	return f.snapshot
}

func TestPreFilter(t *testing.T) {
	pl := &GPUScheduler{}
	ctx := context.Background()

	t.Run("skips non-GPU pods", func(t *testing.T) {
		state := framework.NewCycleState()
		pod := makeGPUPod("nginx", 0, nil)
		_, status := pl.PreFilter(ctx, state, pod)
		if !status.IsSkip() {
			t.Fatalf("expected Skip status, got %v", status)
		}
	})

	t.Run("rejects invalid pod annotations", func(t *testing.T) {
		state := framework.NewCycleState()
		pod := makeGPUPod("bad", 1, map[string]string{kube.AnnotationTopology: "infiniband"})
		_, status := pl.PreFilter(ctx, state, pod)
		if status.Code() != framework.UnschedulableAndUnresolvable {
			t.Fatalf("expected UnschedulableAndUnresolvable, got %v", status)
		}
	})

	t.Run("succeeds and populates CycleState for valid GPU pod", func(t *testing.T) {
		state := framework.NewCycleState()
		pod := makeGPUPod("ok", 2, map[string]string{kube.AnnotationMinVRAMGB: "24"})
		_, status := pl.PreFilter(ctx, state, pod)
		if !status.IsSuccess() {
			t.Fatalf("expected Success, got %v", status)
		}
		cs, err := readCycleState(state)
		if err != nil {
			t.Fatalf("readCycleState() error: %v", err)
		}
		if cs.req.RequestedGPUs != 2 || cs.req.MinVRAMGB != 24 {
			t.Fatalf("unexpected CycleState req: %+v", cs.req)
		}
	})
}

func TestFilter(t *testing.T) {
	ctx := context.Background()
	pl := &GPUScheduler{}

	l4Spot := makeGPUNode("gpu-l4-spot-1", "L4", 24, "pcie", "spot", "0.28", 4, 0)
	l4OD := makeGPUNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4, 0)
	a100NVLink := makeGPUNode("gpu-a100-od-1", "A100", 80, "nvlink", "on-demand", "2.80", 8, 0)
	h100NVSwitch := makeGPUNode("gpu-h100-od-1", "H100", 80, "nvswitch", "on-demand", "3.90", 8, 0)
	unlabeledNode := framework.NewNodeInfo()
	unlabeledNode.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-only"}})

	tests := []struct {
		name      string
		pod       *v1.Pod
		node      *framework.NodeInfo
		wantAllow bool
	}{
		{
			name:      "rejects node missing gsched metadata",
			pod:       makeGPUPod("p", 1, nil),
			node:      unlabeledNode,
			wantAllow: false,
		},
		{
			name:      "vram exact boundary passes",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationMinVRAMGB: "24"}),
			node:      l4OD,
			wantAllow: true,
		},
		{
			name:      "vram below minimum fails",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationMinVRAMGB: "25"}),
			node:      l4OD,
			wantAllow: false,
		},
		{
			name:      "model allowlist match case-insensitive",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationGPUModels: "a100,h100"}),
			node:      a100NVLink,
			wantAllow: true,
		},
		{
			name:      "model allowlist mismatch",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationGPUModels: "A100,H100"}),
			node:      l4OD,
			wantAllow: false,
		},
		{
			name:      "topology nvlink accepts nvswitch",
			pod:       makeGPUPod("p", 4, map[string]string{kube.AnnotationTopology: "nvlink"}),
			node:      h100NVSwitch,
			wantAllow: true,
		},
		{
			name:      "topology nvlink rejects pcie",
			pod:       makeGPUPod("p", 4, map[string]string{kube.AnnotationTopology: "nvlink"}),
			node:      l4OD,
			wantAllow: false,
		},
		{
			name:      "topology nvswitch rejects nvlink",
			pod:       makeGPUPod("p", 4, map[string]string{kube.AnnotationTopology: "nvswitch"}),
			node:      a100NVLink,
			wantAllow: false,
		},
		{
			name:      "default spot-policy forbidden rejects spot",
			pod:       makeGPUPod("p", 1, nil),
			node:      l4Spot,
			wantAllow: false,
		},
		{
			name:      "spot-policy required accepts spot",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationSpotPolicy: "required"}),
			node:      l4Spot,
			wantAllow: true,
		},
		{
			name:      "spot-policy required rejects on-demand",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationSpotPolicy: "required"}),
			node:      l4OD,
			wantAllow: false,
		},
		{
			name:      "spot-policy preferred accepts both spot and on-demand",
			pod:       makeGPUPod("p", 1, map[string]string{kube.AnnotationSpotPolicy: "preferred"}),
			node:      l4Spot,
			wantAllow: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := framework.NewCycleState()
			_, st := pl.PreFilter(ctx, state, tc.pod)
			if !st.IsSuccess() {
				t.Fatalf("PreFilter failed: %v", st)
			}
			got := pl.Filter(ctx, state, tc.pod, tc.node)
			if got.IsSuccess() != tc.wantAllow {
				t.Fatalf("Filter() success=%v (status=%v), want %v", got.IsSuccess(), got, tc.wantAllow)
			}
		})
	}
}

func runScoreCycle(t *testing.T, pl *GPUScheduler, pod *v1.Pod, nodeNames []string) map[string]int64 {
	t.Helper()
	ctx := context.Background()
	state := framework.NewCycleState()
	_, st := pl.PreFilter(ctx, state, pod)
	if !st.IsSuccess() {
		t.Fatalf("PreFilter failed: %v", st)
	}

	scores := make(framework.NodeScoreList, len(nodeNames))
	for i, name := range nodeNames {
		s, st := pl.Score(ctx, state, pod, name)
		if !st.IsSuccess() {
			t.Fatalf("Score(%s) failed: %v", name, st)
		}
		scores[i] = framework.NodeScore{Name: name, Score: s}
	}

	if st := pl.NormalizeScore(ctx, state, pod, scores); !st.IsSuccess() {
		t.Fatalf("NormalizeScore failed: %v", st)
	}

	out := make(map[string]int64, len(scores))
	for _, ns := range scores {
		out[ns.Name] = ns.Score
	}
	return out
}

func TestScoreAndNormalize(t *testing.T) {
	t.Run("worked 3-node example from spec", func(t *testing.T) {
		n1 := makeGPUNode("gpu-l4-spot-1", "L4", 24, "pcie", "spot", "0.28", 4, 0)
		n2 := makeGPUNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4, 0)
		n3 := makeGPUNode("gpu-h100-od-1", "H100", 80, "nvswitch", "on-demand", "3.90", 8, 0)
		pl := newTestPlugin(t, n1, n2, n3)

		pod := makeGPUPod("llama-8b-api", 1, map[string]string{
			kube.AnnotationMinVRAMGB:   "24",
			kube.AnnotationTopology:    "any",
			kube.AnnotationSpotPolicy:  "preferred",
			kube.AnnotationCostProfile: "cheapest",
		})

		got := runScoreCycle(t, pl, pod, []string{"gpu-l4-spot-1", "gpu-l4-od-1", "gpu-h100-od-1"})
		if got["gpu-l4-spot-1"] != 85 {
			t.Errorf("gpu-l4-spot-1 score = %d, want 85", got["gpu-l4-spot-1"])
		}
		if got["gpu-l4-od-1"] != 67 {
			t.Errorf("gpu-l4-od-1 score = %d, want 67", got["gpu-l4-od-1"])
		}
		if !(got["gpu-l4-spot-1"] > got["gpu-l4-od-1"] && got["gpu-l4-od-1"] > got["gpu-h100-od-1"]) {
			t.Errorf("unexpected score ordering: %+v", got)
		}
	})

	t.Run("bin-packing boosts partially used node on replica 2", func(t *testing.T) {
		n1 := makeGPUNode("gpu-l4-spot-1", "L4", 24, "pcie", "spot", "0.28", 4, 1)
		n2 := makeGPUNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4, 0)
		pl := newTestPlugin(t, n1, n2)

		pod := makeGPUPod("replica-2", 1, map[string]string{
			kube.AnnotationSpotPolicy:  "preferred",
			kube.AnnotationCostProfile: "cheapest",
		})

		got := runScoreCycle(t, pl, pod, []string{"gpu-l4-spot-1", "gpu-l4-spot-2"})
		if got["gpu-l4-spot-1"] <= got["gpu-l4-spot-2"] {
			t.Fatalf("expected partially used node to score higher: %+v", got)
		}
	})

	t.Run("single feasible node handles minCost == maxCost cleanly", func(t *testing.T) {
		n1 := makeGPUNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4, 0)
		pl := newTestPlugin(t, n1)

		pod := makeGPUPod("solo", 1, nil)
		got := runScoreCycle(t, pl, pod, []string{"gpu-l4-od-1"})
		if got["gpu-l4-od-1"] < framework.MinNodeScore || got["gpu-l4-od-1"] > framework.MaxNodeScore {
			t.Fatalf("score out of bounds: %d", got["gpu-l4-od-1"])
		}
	})

	t.Run("multi-GPU performance profile prefers nvswitch over nvlink", func(t *testing.T) {
		a100 := makeGPUNode("gpu-a100-od-1", "A100", 80, "nvlink", "on-demand", "2.80", 8, 0)
		h100 := makeGPUNode("gpu-h100-od-1", "H100", 80, "nvswitch", "on-demand", "3.90", 8, 0)
		pl := newTestPlugin(t, a100, h100)

		perfPod := makeGPUPod("llama-70b-perf", 4, map[string]string{
			kube.AnnotationMinVRAMGB:   "80",
			kube.AnnotationTopology:    "nvlink",
			kube.AnnotationCostProfile: "performance",
		})
		perfScores := runScoreCycle(t, pl, perfPod, []string{"gpu-a100-od-1", "gpu-h100-od-1"})
		if perfScores["gpu-h100-od-1"] <= perfScores["gpu-a100-od-1"] {
			t.Fatalf("expected performance profile to prefer H100 (nvswitch) over A100 (nvlink): %+v", perfScores)
		}

		cheapPod := makeGPUPod("llama-70b-cheap", 4, map[string]string{
			kube.AnnotationMinVRAMGB:   "80",
			kube.AnnotationTopology:    "nvlink",
			kube.AnnotationCostProfile: "cheapest",
		})
		cheapScores := runScoreCycle(t, pl, cheapPod, []string{"gpu-a100-od-1", "gpu-h100-od-1"})
		if cheapScores["gpu-a100-od-1"] <= cheapScores["gpu-h100-od-1"] {
			t.Fatalf("expected cheapest profile to prefer A100 over H100: %+v", cheapScores)
		}
	})

	t.Run("concurrent Score calls are race-free", func(t *testing.T) {
		const numNodes = 50
		nodes := make([]*framework.NodeInfo, numNodes)
		names := make([]string, numNodes)
		for i := 0; i < numNodes; i++ {
			name := fmt.Sprintf("node-%02d", i)
			names[i] = name
			nodes[i] = makeGPUNode(name, "L4", 24, "pcie", "on-demand", fmt.Sprintf("%.2f", 0.50+float64(i)*0.05), 4, int64(i%4))
		}
		pl := newTestPlugin(t, nodes...)
		pod := makeGPUPod("concurrent-pod", 1, map[string]string{kube.AnnotationCostProfile: "balanced"})

		ctx := context.Background()
		state := framework.NewCycleState()
		if _, st := pl.PreFilter(ctx, state, pod); !st.IsSuccess() {
			t.Fatalf("PreFilter failed: %v", st)
		}

		scores := make(framework.NodeScoreList, numNodes)
		var wg sync.WaitGroup
		for i, name := range names {
			wg.Add(1)
			go func(idx int, nodeName string) {
				defer wg.Done()
				s, st := pl.Score(ctx, state, pod, nodeName)
				if !st.IsSuccess() {
					t.Errorf("Score(%s) failed: %v", nodeName, st)
				}
				scores[idx] = framework.NodeScore{Name: nodeName, Score: s}
			}(i, name)
		}
		wg.Wait()

		if st := pl.NormalizeScore(ctx, state, pod, scores); !st.IsSuccess() {
			t.Fatalf("NormalizeScore failed: %v", st)
		}
		for _, ns := range scores {
			if ns.Score < framework.MinNodeScore || ns.Score > framework.MaxNodeScore {
				t.Fatalf("node %s score %d out of bounds", ns.Name, ns.Score)
			}
		}
	})
}
