package kube

import (
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gsched/internal/policy"
)

func gpuContainer(name string, limit, req string) v1.Container {
	c := v1.Container{Name: name}
	if limit != "" {
		c.Resources.Limits = v1.ResourceList{
			ResourceNvidiaGPU: resource.MustParse(limit),
		}
	}
	if req != "" {
		c.Resources.Requests = v1.ResourceList{
			ResourceNvidiaGPU: resource.MustParse(req),
		}
	}
	return c
}

func TestRequestedGPUs(t *testing.T) {
	tests := []struct {
		name string
		pod  *v1.Pod
		want int64
	}{
		{
			name: "nil pod",
			pod:  nil,
			want: 0,
		},
		{
			name: "cpu-only pod",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Containers: []v1.Container{{Name: "nginx"}},
				},
			},
			want: 0,
		},
		{
			name: "single container with gpu limit",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Containers: []v1.Container{gpuContainer("vllm", "2", "")},
				},
			},
			want: 2,
		},
		{
			name: "single container fallback to gpu request when limit unset",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Containers: []v1.Container{gpuContainer("vllm", "", "1")},
				},
			},
			want: 1,
		},
		{
			name: "multi-container sums gpu limits",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						gpuContainer("model-a", "1", ""),
						gpuContainer("model-b", "2", ""),
					},
				},
			},
			want: 3,
		},
		{
			name: "initContainer dominates when larger than regular container sum",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					InitContainers: []v1.Container{
						gpuContainer("loader", "4", ""),
						gpuContainer("check", "1", ""),
					},
					Containers: []v1.Container{
						gpuContainer("serve", "2", ""),
					},
				},
			},
			want: 4,
		},
		{
			name: "regular container sum dominates when larger than initContainer",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					InitContainers: []v1.Container{
						gpuContainer("loader", "1", ""),
					},
					Containers: []v1.Container{
						gpuContainer("a", "2", ""),
						gpuContainer("b", "2", ""),
					},
				},
			},
			want: 4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := RequestedGPUs(tc.pod); got != tc.want {
				t.Fatalf("RequestedGPUs() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestParsePodGPURequirements(t *testing.T) {
	t.Run("defaults when no annotations present", func(t *testing.T) {
		pod := &v1.Pod{
			Spec: v1.PodSpec{
				Containers: []v1.Container{gpuContainer("vllm", "1", "")},
			},
		}
		got, err := ParsePodGPURequirements(pod)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.RequestedGPUs != 1 ||
			got.MinVRAMGB != 0 ||
			len(got.AllowedModels) != 0 ||
			got.MinTopology != policy.TopologyAny ||
			got.SpotPolicy != policy.SpotPolicyForbidden ||
			got.CostProfile != policy.CostProfileBalanced {
			t.Fatalf("unexpected defaults: %+v", got)
		}
		if !got.AllowsModel("L4") || !got.AllowsModel("H100") {
			t.Fatalf("empty allowlist should allow any model")
		}
	})

	t.Run("valid full annotations with case and whitespace normalization", func(t *testing.T) {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{
					AnnotationMinVRAMGB:   " 24 ",
					AnnotationGPUModels:   " l4 , A10G, A100 ",
					AnnotationTopology:    "NVLink",
					AnnotationSpotPolicy:  "Preferred",
					AnnotationCostProfile: "Cheapest",
				},
			},
			Spec: v1.PodSpec{
				Containers: []v1.Container{gpuContainer("vllm", "2", "")},
			},
		}
		got, err := ParsePodGPURequirements(pod)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.RequestedGPUs != 2 || got.MinVRAMGB != 24 || got.MinTopology != policy.TopologyNVLink ||
			got.SpotPolicy != policy.SpotPolicyPreferred || got.CostProfile != policy.CostProfileCheapest {
			t.Fatalf("unexpected parsed requirements: %+v", got)
		}
		if !got.AllowsModel("L4") || !got.AllowsModel("a10g") || !got.AllowsModel("A100") {
			t.Fatalf("expected L4, A10G, A100 to be allowed")
		}
		if got.AllowsModel("T4") {
			t.Fatalf("expected T4 to be disallowed")
		}
	})

	invalidCases := []struct {
		name        string
		annotations map[string]string
		errSubstr   string
	}{
		{
			name:        "non-numeric min-vram-gb",
			annotations: map[string]string{AnnotationMinVRAMGB: "abc"},
			errSubstr:   AnnotationMinVRAMGB,
		},
		{
			name:        "negative min-vram-gb",
			annotations: map[string]string{AnnotationMinVRAMGB: "-8"},
			errSubstr:   AnnotationMinVRAMGB,
		},
		{
			name:        "empty gpu-models csv",
			annotations: map[string]string{AnnotationGPUModels: " , "},
			errSubstr:   AnnotationGPUModels,
		},
		{
			name:        "unknown topology",
			annotations: map[string]string{AnnotationTopology: "infiniband"},
			errSubstr:   AnnotationTopology,
		},
		{
			name:        "unknown spot-policy",
			annotations: map[string]string{AnnotationSpotPolicy: "maybe"},
			errSubstr:   AnnotationSpotPolicy,
		},
		{
			name:        "unknown cost-profile",
			annotations: map[string]string{AnnotationCostProfile: "ultra"},
			errSubstr:   AnnotationCostProfile,
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations},
			}
			_, err := ParsePodGPURequirements(pod)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errSubstr)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.errSubstr)
			}
		})
	}
}

func TestParseNodeGPUInfo(t *testing.T) {
	validNode := func() *v1.Node {
		return &v1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "gpu-l4-spot-1",
				Labels: map[string]string{
					LabelGPUModel:     "L4",
					LabelGPUVRAMGB:    "24",
					LabelInterconnect: "pcie",
					LabelPricingTier:  "spot",
				},
				Annotations: map[string]string{
					AnnotationCostPerGPUHour: "0.28",
				},
			},
		}
	}

	t.Run("valid node metadata", func(t *testing.T) {
		info, err := ParseNodeGPUInfo(validNode())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Model != "L4" || info.VRAMGB != 24 || info.Interconnect != policy.TopologyPCIe ||
			info.PricingTier != policy.PricingTierSpot || info.CostPerGPUHour != 0.28 {
			t.Fatalf("unexpected node info: %+v", info)
		}
	})

	invalidMutations := []struct {
		name      string
		mutate    func(*v1.Node)
		errSubstr string
	}{
		{
			name:      "missing gpu-model",
			mutate:    func(n *v1.Node) { delete(n.Labels, LabelGPUModel) },
			errSubstr: LabelGPUModel,
		},
		{
			name:      "missing gpu-vram-gb",
			mutate:    func(n *v1.Node) { delete(n.Labels, LabelGPUVRAMGB) },
			errSubstr: LabelGPUVRAMGB,
		},
		{
			name:      "zero gpu-vram-gb",
			mutate:    func(n *v1.Node) { n.Labels[LabelGPUVRAMGB] = "0" },
			errSubstr: LabelGPUVRAMGB,
		},
		{
			name:      "invalid interconnect any",
			mutate:    func(n *v1.Node) { n.Labels[LabelInterconnect] = "any" },
			errSubstr: LabelInterconnect,
		},
		{
			name:      "missing interconnect",
			mutate:    func(n *v1.Node) { delete(n.Labels, LabelInterconnect) },
			errSubstr: LabelInterconnect,
		},
		{
			name:      "invalid pricing tier",
			mutate:    func(n *v1.Node) { n.Labels[LabelPricingTier] = "preemptible" },
			errSubstr: LabelPricingTier,
		},
		{
			name:      "missing cost-per-gpu-hour",
			mutate:    func(n *v1.Node) { delete(n.Annotations, AnnotationCostPerGPUHour) },
			errSubstr: AnnotationCostPerGPUHour,
		},
		{
			name:      "negative cost-per-gpu-hour",
			mutate:    func(n *v1.Node) { n.Annotations[AnnotationCostPerGPUHour] = "-0.50" },
			errSubstr: AnnotationCostPerGPUHour,
		},
		{
			name:      "NaN cost-per-gpu-hour",
			mutate:    func(n *v1.Node) { n.Annotations[AnnotationCostPerGPUHour] = "NaN" },
			errSubstr: AnnotationCostPerGPUHour,
		},
	}

	for _, tc := range invalidMutations {
		t.Run(tc.name, func(t *testing.T) {
			n := validNode()
			tc.mutate(n)
			_, err := ParseNodeGPUInfo(n)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errSubstr)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.errSubstr)
			}
		})
	}
}
