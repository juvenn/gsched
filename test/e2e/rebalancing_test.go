//go:build e2e

package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"gsched/internal/kube"
)

func TestRebalancing(t *testing.T) {
	spotPrefs := map[string]string{
		kube.AnnotationMinVRAMGB:   "24",
		kube.AnnotationSpotPolicy:  "preferred",
		kube.AnnotationCostProfile: "cheapest",
	}

	costRebalanceAndSingleReplicaGuard := features.New("Live Cost Rebalancing & Single-Replica Protection").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// 1. Deploy 5-replica multi-replica workload: 4 pack onto gpu-l4-spot-1, 1 spills to gpu-l4-od-1.
			multiDep := makeGPUDeployment("rebal-multi", 5, 1, spotPrefs)
			if err := r.Create(ctx, multiDep); err != nil {
				t.Fatalf("creating rebal-multi deployment: %v", err)
			}
			multiPods, err := waitForScheduledPods(ctx, r, "app=rebal-multi", 5)
			if err != nil {
				t.Fatalf("waiting for rebal-multi pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range multiPods {
				counts[p.Spec.NodeName]++
			}
			if counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-od-1"] != 1 {
				t.Fatalf("expected rebal-multi initial placement 4 on gpu-l4-spot-1 and 1 on gpu-l4-od-1, got %v", counts)
			}

			// 2. Deploy 1-replica workload: spills onto gpu-l4-od-1 and must NOT be evicted.
			soloDep := makeGPUDeployment("solo-spillover", 1, 1, spotPrefs)
			if err := r.Create(ctx, soloDep); err != nil {
				t.Fatalf("creating solo-spillover deployment: %v", err)
			}
			soloPods, err := waitForScheduledPods(ctx, r, "app=solo-spillover", 1)
			if err != nil {
				t.Fatalf("waiting for solo-spillover pod: %v", err)
			}
			if soloPods[0].Spec.NodeName != "gpu-l4-od-1" {
				t.Fatalf("expected solo-spillover to spill onto gpu-l4-od-1, got %s", soloPods[0].Spec.NodeName)
			}

			// 3. Add a new cheap L4 Spot node ($0.28/GPU-hr).
			spotNode := makeKWOKGPUNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4)
			if err := r.Create(ctx, spotNode); err != nil {
				t.Fatalf("creating gpu-l4-spot-2: %v", err)
			}
			return ctx
		}).
		Assess("rebalances multi-replica spillover to gpu-l4-spot-2 with 1 eviction event and preserves single-replica service", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			err := wait.For(func(ctx context.Context) (bool, error) {
				var list v1.PodList
				if err := r.List(ctx, &list, resources.WithLabelSelector("app=rebal-multi")); err != nil {
					return false, err
				}
				counts := make(map[string]int)
				for _, p := range list.Items {
					if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
						counts[p.Spec.NodeName]++
					}
				}
				return counts["gpu-l4-od-1"] == 0 && counts["gpu-l4-spot-1"] == 4 && counts["gpu-l4-spot-2"] == 1, nil
			}, wait.WithTimeout(30*time.Second), wait.WithInterval(300*time.Millisecond))
			if err != nil {
				t.Fatalf("expected rebal-multi spillover pod to move from gpu-l4-od-1 to gpu-l4-spot-2: %v", err)
			}

			// Verify exactly 1 RebalanceEvicted Event was emitted across both HA replicas.
			var events v1.EventList
			if err := r.List(ctx, &events, resources.WithFieldSelector("reason=RebalanceEvicted")); err != nil {
				t.Fatalf("listing RebalanceEvicted events: %v", err)
			}
			if len(events.Items) != 1 {
				t.Fatalf("expected exactly 1 RebalanceEvicted event across 2 replicas, got %d", len(events.Items))
			}

			// Verify single-replica solo-spillover was NOT evicted and remains on gpu-l4-od-1.
			var soloList v1.PodList
			if err := r.List(ctx, &soloList, resources.WithLabelSelector("app=solo-spillover")); err != nil {
				t.Fatalf("listing solo-spillover pods: %v", err)
			}
			if len(soloList.Items) != 1 || soloList.Items[0].Spec.NodeName != "gpu-l4-od-1" {
				t.Fatalf("expected single-replica solo-spillover to remain on gpu-l4-od-1, got %+v", soloList.Items)
			}

			// Verify cluster-wide operation & cooldown state ConfigMap was persisted in kube-system.
			var stateCM v1.ConfigMap
			if err := r.Get(ctx, "gsched-rebalancer-state", "kube-system", &stateCM); err != nil {
				t.Fatalf("expected kube-system/gsched-rebalancer-state ConfigMap after eviction: %v", err)
			}
			rawState := strings.TrimSpace(stateCM.Data["state.json"])
			if rawState == "" || !strings.Contains(rawState, `"version": 1`) {
				t.Fatalf("expected valid state.json in state ConfigMap, got %q", rawState)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			for _, name := range []string{"rebal-multi", "solo-spillover"} {
				if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}); err != nil {
					t.Fatalf("deleting %s: %v", name, err)
				}
			}
			if err := waitForNoPods(ctx, r, "app=rebal-multi"); err != nil {
				t.Fatalf("waiting for rebal-multi cleanup: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=solo-spillover"); err != nil {
				t.Fatalf("waiting for solo-spillover cleanup: %v", err)
			}
			if err := deleteIfExists(ctx, r, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-2"}}); err != nil {
				t.Fatalf("deleting gpu-l4-spot-2: %v", err)
			}
			return ctx
		}).
		Feature()

	taintedSpotGuard := features.New("No Eviction Ping-Pong to Tainted Cheaper Spot Node").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// Deploy 5-replica workload: 4 pack onto gpu-l4-spot-1, 1 spills to gpu-l4-od-1.
			dep := makeGPUDeployment("rebal-taint-guard", 5, 1, spotPrefs)
			if err := r.Create(ctx, dep); err != nil {
				t.Fatalf("creating rebal-taint-guard deployment: %v", err)
			}
			pods, err := waitForScheduledPods(ctx, r, "app=rebal-taint-guard", 5)
			if err != nil {
				t.Fatalf("waiting for rebal-taint-guard pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range pods {
				counts[p.Spec.NodeName]++
			}
			if counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-od-1"] != 1 {
				t.Fatalf("expected initial placement 4 on gpu-l4-spot-1 and 1 on gpu-l4-od-1, got %v", counts)
			}

			// Add a cheaper L4 Spot node tainted with dedicated=batch:NoSchedule (untolerated by workload).
			taintedSpot := makeKWOKGPUNode("gpu-l4-spot-tainted", "L4", 24, "pcie", "spot", "0.28", 4)
			taintedSpot.Spec.Taints = []v1.Taint{{
				Key:    "dedicated",
				Value:  "batch",
				Effect: v1.TaintEffectNoSchedule,
			}}
			if err := r.Create(ctx, taintedSpot); err != nil {
				t.Fatalf("creating gpu-l4-spot-tainted: %v", err)
			}
			return ctx
		}).
		Assess("does not evict spillover pod when the only cheaper Spot node has an untolerated taint", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// Wait across ~2 rebalance intervals (GSCHED_REBALANCE_INTERVAL=2s) to ensure no eviction occurs.
			time.Sleep(5 * time.Second)

			var list v1.PodList
			if err := r.List(ctx, &list, resources.WithLabelSelector("app=rebal-taint-guard")); err != nil {
				t.Fatalf("listing rebal-taint-guard pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range list.Items {
				if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
					counts[p.Spec.NodeName]++
				}
			}
			if counts["gpu-l4-od-1"] != 1 || counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-spot-tainted"] != 0 {
				t.Fatalf("expected spillover pod to stay on gpu-l4-od-1 without moving to tainted node, got %v", counts)
			}

			var events v1.EventList
			if err := r.List(ctx, &events, resources.WithFieldSelector("reason=RebalanceEvicted")); err != nil {
				t.Fatalf("listing RebalanceEvicted events: %v", err)
			}
			for _, e := range events.Items {
				if e.InvolvedObject.Kind == "Pod" && strings.HasPrefix(e.InvolvedObject.Name, "rebal-taint-guard") {
					t.Fatalf("expected 0 RebalanceEvicted events for rebal-taint-guard, found %s", e.InvolvedObject.Name)
				}
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "rebal-taint-guard", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting rebal-taint-guard: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=rebal-taint-guard"); err != nil {
				t.Fatalf("waiting for rebal-taint-guard cleanup: %v", err)
			}
			if err := deleteIfExists(ctx, r, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-tainted"}}); err != nil {
				t.Fatalf("deleting gpu-l4-spot-tainted: %v", err)
			}
			return ctx
		}).
		Feature()

	stalePendingDoesNotFreeze := features.New("Stale Pending Pod Does Not Freeze Rebalancing").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// 1. Create a permanently unschedulable GPU pod (impossible VRAM).
			stuckPod := makeGPUPod("stuck-vram-e2e", "stuck-vram-e2e", 1, map[string]string{
				kube.AnnotationMinVRAMGB: "160",
			})
			if err := r.Create(ctx, stuckPod); err != nil {
				t.Fatalf("creating stuck-vram-e2e pod: %v", err)
			}

			// 2. Deploy 5-replica workload: 4 on gpu-l4-spot-1, 1 spillover on gpu-l4-od-1.
			dep := makeGPUDeployment("rebal-stale-pending", 5, 1, spotPrefs)
			if err := r.Create(ctx, dep); err != nil {
				t.Fatalf("creating rebal-stale-pending deployment: %v", err)
			}
			pods, err := waitForScheduledPods(ctx, r, "app=rebal-stale-pending", 5)
			if err != nil {
				t.Fatalf("waiting for rebal-stale-pending pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range pods {
				counts[p.Spec.NodeName]++
			}
			if counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-od-1"] != 1 {
				t.Fatalf("expected initial placement 4 on gpu-l4-spot-1 and 1 on gpu-l4-od-1, got %v", counts)
			}

			// 3. Add a new cheap L4 Spot node ($0.28/GPU-hr).
			spotNode := makeKWOKGPUNode("gpu-l4-spot-3", "L4", 24, "pcie", "spot", "0.28", 4)
			if err := r.Create(ctx, spotNode); err != nil {
				t.Fatalf("creating gpu-l4-spot-3: %v", err)
			}
			return ctx
		}).
		Assess("rebalances healthy workload once stuck Pending pod ages past PendingGracePeriod", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			err := wait.For(func(ctx context.Context) (bool, error) {
				var list v1.PodList
				if err := r.List(ctx, &list, resources.WithLabelSelector("app=rebal-stale-pending")); err != nil {
					return false, err
				}
				counts := make(map[string]int)
				for _, p := range list.Items {
					if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
						counts[p.Spec.NodeName]++
					}
				}
				return counts["gpu-l4-od-1"] == 0 && counts["gpu-l4-spot-1"] == 4 && counts["gpu-l4-spot-3"] == 1, nil
			}, wait.WithTimeout(30*time.Second), wait.WithInterval(300*time.Millisecond))
			if err != nil {
				t.Fatalf("expected rebal-stale-pending to rebalance despite stale Pending pod: %v", err)
			}

			var stuck v1.Pod
			if err := r.Get(ctx, "stuck-vram-e2e", "default", &stuck); err != nil {
				t.Fatalf("getting stuck-vram-e2e: %v", err)
			}
			if stuck.Status.Phase != v1.PodPending {
				t.Fatalf("expected stuck-vram-e2e to remain Pending, got %s", stuck.Status.Phase)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "stuck-vram-e2e", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting stuck-vram-e2e: %v", err)
			}
			if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "rebal-stale-pending", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting rebal-stale-pending: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=rebal-stale-pending"); err != nil {
				t.Fatalf("waiting for rebal-stale-pending cleanup: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=stuck-vram-e2e"); err != nil {
				t.Fatalf("waiting for stuck-vram-e2e cleanup: %v", err)
			}
			if err := deleteIfExists(ctx, r, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-3"}}); err != nil {
				t.Fatalf("deleting gpu-l4-spot-3: %v", err)
			}
			return ctx
		}).
		Feature()

	pdbBlocksEviction := features.New("PodDisruptionBudget Blocks Rebalance Eviction").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// 1. Deploy 5-replica workload: 4 on gpu-l4-spot-1, 1 spillover on gpu-l4-od-1.
			dep := makeGPUDeployment("rebal-pdb-guard", 5, 1, spotPrefs)
			if err := r.Create(ctx, dep); err != nil {
				t.Fatalf("creating rebal-pdb-guard deployment: %v", err)
			}
			pods, err := waitForScheduledPods(ctx, r, "app=rebal-pdb-guard", 5)
			if err != nil {
				t.Fatalf("waiting for rebal-pdb-guard pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range pods {
				counts[p.Spec.NodeName]++
			}
			if counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-od-1"] != 1 {
				t.Fatalf("expected initial placement 4 on gpu-l4-spot-1 and 1 on gpu-l4-od-1, got %v", counts)
			}

			// 2. Create a strict PDB (minAvailable: 100%) and wait for disruption controller to populate status.
			minAvail := intstr.FromString("100%")
			pdb := &policyv1.PodDisruptionBudget{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "rebal-pdb-guard",
					Namespace: "default",
				},
				Spec: policyv1.PodDisruptionBudgetSpec{
					MinAvailable: &minAvail,
					Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "rebal-pdb-guard"}},
				},
			}
			if err := r.Create(ctx, pdb); err != nil {
				t.Fatalf("creating PodDisruptionBudget: %v", err)
			}
			err = wait.For(func(ctx context.Context) (bool, error) {
				var cur policyv1.PodDisruptionBudget
				if err := r.Get(ctx, "rebal-pdb-guard", "default", &cur); err != nil {
					return false, err
				}
				return cur.Status.ExpectedPods == 5 && cur.Status.CurrentHealthy == 5 && cur.Status.DisruptionsAllowed == 0, nil
			}, wait.WithTimeout(20*time.Second), wait.WithInterval(200*time.Millisecond))
			if err != nil {
				t.Fatalf("waiting for PDB status to reflect 5 healthy pods and 0 disruptions allowed: %v", err)
			}

			// 3. Add a cheaper L4 Spot node ($0.28/GPU-hr).
			spotNode := makeKWOKGPUNode("gpu-l4-spot-pdb", "L4", 24, "pcie", "spot", "0.28", 4)
			if err := r.Create(ctx, spotNode); err != nil {
				t.Fatalf("creating gpu-l4-spot-pdb: %v", err)
			}
			return ctx
		}).
		Assess("defers eviction on 429 TooManyRequests when PDB allows 0 disruptions", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()

			// Wait across ~2 rebalance intervals (GSCHED_REBALANCE_INTERVAL=2s) to ensure PDB blocks eviction.
			time.Sleep(5 * time.Second)

			var list v1.PodList
			if err := r.List(ctx, &list, resources.WithLabelSelector("app=rebal-pdb-guard")); err != nil {
				t.Fatalf("listing rebal-pdb-guard pods: %v", err)
			}
			counts := make(map[string]int)
			for _, p := range list.Items {
				if p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
					counts[p.Spec.NodeName]++
				}
			}
			if counts["gpu-l4-od-1"] != 1 || counts["gpu-l4-spot-1"] != 4 || counts["gpu-l4-spot-pdb"] != 0 {
				t.Fatalf("expected PDB to prevent moving spillover pod off gpu-l4-od-1, got %v", counts)
			}

			var events v1.EventList
			if err := r.List(ctx, &events, resources.WithFieldSelector("reason=RebalanceEvicted")); err != nil {
				t.Fatalf("listing RebalanceEvicted events: %v", err)
			}
			for _, e := range events.Items {
				if e.InvolvedObject.Kind == "Pod" && strings.HasPrefix(e.InvolvedObject.Name, "rebal-pdb-guard") {
					t.Fatalf("expected 0 RebalanceEvicted events for PDB-protected workload, found %s", e.InvolvedObject.Name)
				}
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "rebal-pdb-guard", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting rebal-pdb-guard PDB: %v", err)
			}
			if err := deleteIfExists(ctx, r, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "rebal-pdb-guard", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting rebal-pdb-guard: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=rebal-pdb-guard"); err != nil {
				t.Fatalf("waiting for rebal-pdb-guard cleanup: %v", err)
			}
			if err := deleteIfExists(ctx, r, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-l4-spot-pdb"}}); err != nil {
				t.Fatalf("deleting gpu-l4-spot-pdb: %v", err)
			}
			return ctx
		}).
		Feature()

	testenv.Test(t, costRebalanceAndSingleReplicaGuard, taintedSpotGuard, stalePendingDoesNotFreeze, pdbBlocksEviction)
}
