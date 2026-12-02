//go:build e2e

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"gsched/internal/kube"
)

func TestScheduling(t *testing.T) {
	costAndSpillover := features.New("Cost + Bin-Packing + Graceful Spillover").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			file := filepath.Join(repoRoot, "manifests", "examples", "llama-8b-kube.yaml")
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
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "llama-8b-api", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting llama-8b-api: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=llama-8b-api"); err != nil {
				t.Fatalf("waiting for llama-8b-api cleanup: %v", err)
			}
			return ctx
		}).
		Feature()

	multiGPUTopology := features.New("Anti-Fragmentation + Multi-GPU Topology").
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
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-prod", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting llama-70b-prod: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=llama-70b-prod"); err != nil {
				t.Fatalf("waiting for llama-70b-prod cleanup: %v", err)
			}
			return ctx
		}).
		Feature()

	reservedPreference := features.New("Reserved vs On-Demand Preference").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pod := makeGPUPod("reserved-test", "reserved-test", 1, map[string]string{
				kube.AnnotationMinVRAMGB:   "40",
				kube.AnnotationSpotPolicy:  "forbidden",
				kube.AnnotationCostProfile: "balanced",
			})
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
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "reserved-test", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting reserved-test: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=reserved-test"); err != nil {
				t.Fatalf("waiting for reserved-test cleanup: %v", err)
			}
			return ctx
		}).
		Feature()

	unschedulableDiagnostics := features.New("Unschedulable Diagnostics").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pod := makeGPUPod("impossible-vram", "impossible-vram", 1, map[string]string{
				kube.AnnotationMinVRAMGB: "160",
			})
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
			}, wait.WithTimeout(15*time.Second), wait.WithInterval(300*time.Millisecond))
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
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "impossible-vram", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting impossible-vram: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=impossible-vram"); err != nil {
				t.Fatalf("waiting for impossible-vram cleanup: %v", err)
			}
			return ctx
		}).
		Feature()

	nonGPUIsolation := features.New("Non-GPU Pod Isolation").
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
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "cpu-only-nginx", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting cpu-only-nginx: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=cpu-only-nginx"); err != nil {
				t.Fatalf("waiting for cpu-only-nginx cleanup: %v", err)
			}
			return ctx
		}).
		Feature()

	testenv.Test(t, costAndSpillover, multiGPUTopology, reservedPreference, unschedulableDiagnostics, nonGPUIsolation)
}
