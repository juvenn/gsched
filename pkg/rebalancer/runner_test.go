package rebalancer

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"

	"gsched/pkg/api"
)

func newTestRunner(cfg Config, now time.Time, client *fake.Clientset, snap ClusterSnapshot) (*Runner, *events.FakeRecorder) {
	nodeIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, n := range snap.Nodes {
		_ = nodeIdx.Add(n)
	}
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, p := range snap.Pods {
		_ = podIdx.Add(p)
	}
	rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, rs := range snap.ReplicaSets {
		_ = rsIdx.Add(rs)
	}

	recorder := events.NewFakeRecorder(10)
	return &Runner{
		cfg:         cfg,
		client:      client,
		nodeLister:  corelisters.NewNodeLister(nodeIdx),
		podLister:   corelisters.NewPodLister(podIdx),
		rsLister:    appslisters.NewReplicaSetLister(rsIdx),
		recorder:    recorder,
		now:         func() time.Time { return now },
		lastEvicted: make(map[string]time.Time),
	}, recorder
}

func TestRunnerRunOnce(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	spotPrefs := map[string]string{
		api.AnnotationMinVRAMGB:   "24",
		api.AnnotationSpotPolicy:  "preferred",
		api.AnnotationCostProfile: "cheapest",
	}

	makeSnap := func() ClusterSnapshot {
		return ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 1, 1)},
			Pods: []*v1.Pod{
				testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs),
			},
		}
	}

	t.Run("dry-run emits event without calling Eviction API", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.DryRun = true

		client := fake.NewSimpleClientset()
		runner, rec := newTestRunner(cfg, now, client, makeSnap())

		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if len(client.Actions()) != 0 {
			t.Fatalf("expected 0 API actions in dry-run, got %d", len(client.Actions()))
		}
		select {
		case evt := <-rec.Events:
			if evt == "" {
				t.Fatalf("expected non-empty dry-run event")
			}
		default:
			t.Fatalf("expected RebalanceDryRun event")
		}
	})

	t.Run("live mode calls policy/v1 Eviction and enforces cooldown on repeat cycle", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				return true, nil, nil
			}
			return false, nil, nil
		})
		runner, rec := newTestRunner(cfg, now, client, makeSnap())

		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if len(client.Actions()) != 1 {
			t.Fatalf("expected 1 Eviction action, got %d", len(client.Actions()))
		}
		if client.Actions()[0].GetSubresource() != "eviction" {
			t.Fatalf("expected eviction subresource, got %q", client.Actions()[0].GetSubresource())
		}
		select {
		case <-rec.Events:
		default:
			t.Fatalf("expected RebalanceEvicted event")
		}

		// Immediate second run should be blocked by per-ReplicaSet cooldown.
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("second RunOnce() error: %v", err)
		}
		if len(client.Actions()) != 1 {
			t.Fatalf("expected cooldown to block second eviction, got %d actions", len(client.Actions()))
		}
	})

	t.Run("handles PDB 429 TooManyRequests gracefully without recording cooldown", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				return true, nil, apierrors.NewTooManyRequests("cannot evict pod as it would violate the pod's disruption budget", 10)
			}
			return false, nil, nil
		})
		_ = schema.GroupResource{}

		runner, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() should handle 429 gracefully, got error: %v", err)
		}
		if len(runner.snapshotLastEvicted()) != 0 {
			t.Fatalf("expected no cooldown recorded on 429 PDB block")
		}
	})
}
