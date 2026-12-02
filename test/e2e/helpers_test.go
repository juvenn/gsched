//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"

	"gsched/internal/kube"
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
	}, wait.WithTimeout(30*time.Second), wait.WithInterval(300*time.Millisecond))
	return matched, err
}

func waitForNoPods(ctx context.Context, r *resources.Resources, labelSelector string) error {
	return wait.For(func(ctx context.Context) (bool, error) {
		var list v1.PodList
		if err := r.List(ctx, &list, resources.WithLabelSelector(labelSelector)); err != nil {
			return false, err
		}
		return len(list.Items) == 0, nil
	}, wait.WithTimeout(20*time.Second), wait.WithInterval(200*time.Millisecond))
}

func deleteIfExists(ctx context.Context, r *resources.Resources, obj k8s.Object) error {
	if err := r.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func makeGPUPod(name, appLabel string, gpus int64, annotations map[string]string) *v1.Pod {
	q := *resource.NewQuantity(gpus, resource.DecimalSI)
	labels := map[string]string{}
	if appLabel != "" {
		labels["app"] = appLabel
	}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   "default",
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: v1.PodSpec{
			SchedulerName: "gsched",
			Containers: []v1.Container{{
				Name:  "vllm",
				Image: "vllm/vllm-openai:latest",
				Resources: v1.ResourceRequirements{
					Limits:   v1.ResourceList{kube.ResourceNvidiaGPU: q},
					Requests: v1.ResourceList{kube.ResourceNvidiaGPU: q},
				},
			}},
		},
	}
}

func makeGPUDeployment(name string, replicas int32, gpus int64, annotations map[string]string) *appsv1.Deployment {
	q := *resource.NewQuantity(gpus, resource.DecimalSI)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: v1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": name},
					Annotations: annotations,
				},
				Spec: v1.PodSpec{
					SchedulerName: "gsched",
					Containers: []v1.Container{{
						Name:  "vllm",
						Image: "vllm/vllm-openai:latest",
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{kube.ResourceNvidiaGPU: q},
							Requests: v1.ResourceList{kube.ResourceNvidiaGPU: q},
						},
					}},
				},
			},
		},
	}
}

func makeKWOKGPUNode(name, model string, vramGB int, interconnect, tier, cost string, gpus int64) *v1.Node {
	gpuQty := *resource.NewQuantity(gpus, resource.DecimalSI)
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Annotations: map[string]string{
				"kwok.x-k8s.io/node":         "fake",
				kube.AnnotationCostPerGPUHour: cost,
			},
			Labels: map[string]string{
				"type":                "kwok",
				kube.LabelGPUModel:     model,
				kube.LabelGPUVRAMGB:    fmt.Sprintf("%d", vramGB),
				kube.LabelInterconnect: interconnect,
				kube.LabelPricingTier:  tier,
			},
		},
		Status: v1.NodeStatus{
			Allocatable: v1.ResourceList{
				v1.ResourceCPU:        resource.MustParse("32"),
				v1.ResourceMemory:     resource.MustParse("128Gi"),
				v1.ResourcePods:       resource.MustParse("110"),
				kube.ResourceNvidiaGPU: gpuQty,
			},
			Capacity: v1.ResourceList{
				v1.ResourceCPU:        resource.MustParse("32"),
				v1.ResourceMemory:     resource.MustParse("128Gi"),
				v1.ResourcePods:       resource.MustParse("110"),
				kube.ResourceNvidiaGPU: gpuQty,
			},
			Phase: v1.NodeRunning,
		},
	}
}
