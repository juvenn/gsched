//go:build e2e

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"gsched/pkg/api"
)

func waitForScheduledPods(ctx context.Context, r *resources.Resources, labelSelector string, expected int) ([]v1.Pod, error) {
	var matched []v1.Pod
	err := wait.For(func(ctx context.Context) (bool, error) {
		var list v1.PodList
		if err := r.List(ctx, &list, resources.WithLabelSelector(labelSelector)); err != nil {
			return false, err
		}
		var scheduled []v1.Pod
		for _, p := range list.Items {
			if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
				scheduled = append(scheduled, p)
			}
		}
		if len(scheduled) == expected {
			matched = scheduled
			return true, nil
		}
		return false, nil
	}, wait.WithTimeout(30*time.Second), wait.WithInterval(500*time.Millisecond))
	return matched, err
}

func TestGSchedEndToEnd(t *testing.T) {
	scenario1 := features.New("Scenario 1: Cost + Bin-Packing + Graceful Spillover").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			file := filepath.Join(repoRoot, "manifests", "examples", "llama-8b-api.yaml")
			if err := decoder.DecodeEachFile(ctx, os.DirFS(filepath.Dir(file)), filepath.Base(file),
				decoder.CreateHandler(cfg.Client().Resources()),
				decoder.MutateNamespace("default"),
			); err != nil {
				t.Fatalf("applying llama-8b-api: %v", err)
			}
			return ctx
		}).
		Assess("packs 4 replicas onto gpu-l4-spot-1 and spills 5th onto gpu-l4-od-1", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pods, err := waitForScheduledPods(ctx, cfg.Client().Resources(), "app=llama-8b-api", 5)
			if err != nil {
				t.Fatalf("waiting for llama-8b-api pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range pods {
				counts[p.Spec.NodeName]++
			}
			if counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-od-1"] != 1 {
				t.Fatalf("unexpected placement counts: got %v, want gpu-l4-spot-1=4, gpu-l4-od-1=1", counts)
			}
			return ctx
		}).
		Feature()

	scenario2 := features.New("Scenario 2: Anti-Fragmentation + Multi-GPU Topology").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			file := filepath.Join(repoRoot, "manifests", "examples", "llama-70b-prod.yaml")
			if err := decoder.DecodeEachFile(ctx, os.DirFS(filepath.Dir(file)), filepath.Base(file),
				decoder.CreateHandler(cfg.Client().Resources()),
				decoder.MutateNamespace("default"),
			); err != nil {
				t.Fatalf("applying llama-70b-prod: %v", err)
			}
			return ctx
		}).
		Assess("places 4-GPU nvlink performance pod on gpu-h100-od-1", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pods, err := waitForScheduledPods(ctx, cfg.Client().Resources(), "app=llama-70b-prod", 1)
			if err != nil {
				t.Fatalf("waiting for llama-70b-prod: %v", err)
			}
			if pods[0].Spec.NodeName != "gpu-h100-od-1" {
				t.Fatalf("expected gpu-h100-od-1, got %s", pods[0].Spec.NodeName)
			}
			return ctx
		}).
		Feature()

	scenario3 := features.New("Scenario 3: Reserved vs On-Demand Preference").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			q := resource.MustParse("1")
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "reserved-test",
					Namespace: "default",
					Labels:    map[string]string{"app": "reserved-test"},
					Annotations: map[string]string{
						api.AnnotationMinVRAMGB:   "40",
						api.AnnotationSpotPolicy:  "forbidden",
						api.AnnotationCostProfile: "balanced",
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: "gsched",
					Containers: []v1.Container{{
						Name:  "vllm",
						Image: "vllm/vllm-openai:latest",
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{api.ResourceNvidiaGPU: q},
							Requests: v1.ResourceList{api.ResourceNvidiaGPU: q},
						},
					}},
				},
			}
			if err := applyManifest(ctx, pod, cfg); err != nil {
				t.Fatalf("creating reserved-test pod: %v", err)
			}
			return ctx
		}).
		Assess("prefers gpu-a100-res-1 reserved node", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pods, err := waitForScheduledPods(ctx, cfg.Client().Resources(), "app=reserved-test", 1)
			if err != nil {
				t.Fatalf("waiting for reserved-test: %v", err)
			}
			if pods[0].Spec.NodeName != "gpu-a100-res-1" {
				t.Fatalf("expected gpu-a100-res-1, got %s", pods[0].Spec.NodeName)
			}
			return ctx
		}).
		Feature()

	scenario4 := features.New("Scenario 4: Unschedulable Diagnostics").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			q := resource.MustParse("1")
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "impossible-vram",
					Namespace: "default",
					Annotations: map[string]string{
						api.AnnotationMinVRAMGB: "160",
					},
				},
				Spec: v1.PodSpec{
					SchedulerName: "gsched",
					Containers: []v1.Container{{
						Name:  "vllm",
						Image: "vllm/vllm-openai:latest",
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{api.ResourceNvidiaGPU: q},
							Requests: v1.ResourceList{api.ResourceNvidiaGPU: q},
						},
					}},
				},
			}
			if err := applyManifest(ctx, pod, cfg); err != nil {
				t.Fatalf("creating impossible-vram pod: %v", err)
			}
			return ctx
		}).
		Assess("stays Pending with clear VRAM FailedScheduling event", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			err := wait.For(func(ctx context.Context) (bool, error) {
				var events v1.EventList
				if err := r.List(ctx, &events, resources.WithFieldSelector("involvedObject.name=impossible-vram")); err != nil {
					return false, err
				}
				for _, e := range events.Items {
					if e.Reason == "FailedScheduling" && strings.Contains(e.Message, "VRAM") {
						return true, nil
					}
				}
				return false, nil
			}, wait.WithTimeout(15*time.Second), wait.WithInterval(500*time.Millisecond))
			if err != nil {
				t.Fatalf("expected FailedScheduling event mentioning VRAM: %v", err)
			}

			var pod v1.Pod
			if err := r.Get(ctx, "impossible-vram", "default", &pod); err != nil {
				t.Fatalf("getting impossible-vram: %v", err)
			}
			if pod.Status.Phase != v1.PodPending {
				t.Fatalf("expected Pending, got %s", pod.Status.Phase)
			}
			return ctx
		}).
		Feature()

	scenario5 := features.New("Scenario 5: Non-GPU Pod Isolation").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cpu-only-nginx",
					Namespace: "default",
					Labels:    map[string]string{"app": "cpu-only-nginx"},
				},
				Spec: v1.PodSpec{
					SchedulerName: "gsched",
					Containers:    []v1.Container{{Name: "nginx", Image: "nginx:alpine"}},
				},
			}
			if err := applyManifest(ctx, pod, cfg); err != nil {
				t.Fatalf("creating cpu-only-nginx: %v", err)
			}
			return ctx
		}).
		Assess("schedules CPU-only pod cleanly without requiring GPU labels", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if _, err := waitForScheduledPods(ctx, cfg.Client().Resources(), "app=cpu-only-nginx", 1); err != nil {
				t.Fatalf("waiting for cpu-only-nginx: %v", err)
			}
			return ctx
		}).
		Feature()

	scenario6 := features.New("Scenario 6: Live Cost Rebalancing").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			// Delete Pending impossible-vram so the rebalancer's Pending-GPU-pod rollout gate clears.
			imp := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "impossible-vram", Namespace: "default"}}
			if err := r.Delete(ctx, imp); err != nil {
				t.Fatalf("deleting impossible-vram: %v", err)
			}

			// Add a new cheap L4 Spot node ($0.28/GPU-hr).
			spotNode := &v1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: "gpu-l4-spot-2",
					Annotations: map[string]string{
						"kwok.x-k8s.io/node":         "fake",
						api.AnnotationCostPerGPUHour: "0.28",
					},
					Labels: map[string]string{
						"type":                "kwok",
						api.LabelGPUModel:     "L4",
						api.LabelGPUVRAMGB:    "24",
						api.LabelInterconnect: "pcie",
						api.LabelPricingTier:  "spot",
					},
				},
				Status: v1.NodeStatus{
					Allocatable: v1.ResourceList{
						v1.ResourceCPU:        resource.MustParse("32"),
						v1.ResourceMemory:     resource.MustParse("128Gi"),
						v1.ResourcePods:       resource.MustParse("110"),
						api.ResourceNvidiaGPU: resource.MustParse("4"),
					},
					Capacity: v1.ResourceList{
						v1.ResourceCPU:        resource.MustParse("32"),
						v1.ResourceMemory:     resource.MustParse("128Gi"),
						v1.ResourcePods:       resource.MustParse("110"),
						api.ResourceNvidiaGPU: resource.MustParse("4"),
					},
					Phase: v1.NodeRunning,
				},
			}
			if err := r.Create(ctx, spotNode); err != nil {
				t.Fatalf("creating gpu-l4-spot-2: %v", err)
			}
			return ctx
		}).
		Assess("rebalances spillover llama-8b-api pod from gpu-l4-od-1 to gpu-l4-spot-2", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			err := wait.For(func(ctx context.Context) (bool, error) {
				var list v1.PodList
				if err := r.List(ctx, &list, resources.WithLabelSelector("app=llama-8b-api")); err != nil {
					return false, err
				}
				counts := make(map[string]int)
				for _, p := range list.Items {
					if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
						counts[p.Spec.NodeName]++
					}
				}
				return counts["gpu-l4-od-1"] == 0 && counts["gpu-l4-spot-1"] == 4 && counts["gpu-l4-spot-2"] == 1, nil
			}, wait.WithTimeout(30*time.Second), wait.WithInterval(500*time.Millisecond))
			if err != nil {
				t.Fatalf("expected spillover replica to move from gpu-l4-od-1 to gpu-l4-spot-2: %v", err)
			}
			return ctx
		}).
		Feature()

	testenv.Test(t, scenario1, scenario2, scenario3, scenario4, scenario5, scenario6)
}
