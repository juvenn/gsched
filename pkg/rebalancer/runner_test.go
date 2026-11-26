package rebalancer

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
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
			ReplicaSets: []*appsv1.ReplicaSet{testRS("llama-8b-rs", 2, 2)},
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

	t.Run("stops eviction loop immediately when context is canceled", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		runner, _ := newTestRunner(cfg, now, client, makeSnap())

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if len(client.Actions()) != 0 {
			t.Fatalf("expected 0 eviction calls on canceled context, got %d", len(client.Actions()))
		}
	})
}

func TestUniqueLeaderIdentity(t *testing.T) {
	id1 := uniqueLeaderIdentity("same-host")
	id2 := uniqueLeaderIdentity("same-host")
	if !strings.HasPrefix(id1, "same-host_") || !strings.HasPrefix(id2, "same-host_") {
		t.Fatalf("expected prefix same-host_, got %q and %q", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct per-process UUIDs for identical base, got %q", id1)
	}
}

func TestStartFromEnvSingleton(t *testing.T) {
	t.Setenv(EnvRebalanceEnabled, "true")

	origStart := startRunnerFunc
	startOnce = sync.Once{}
	t.Cleanup(func() {
		startRunnerFunc = origStart
		startOnce = sync.Once{}
	})

	var calls atomic.Int32
	startRunnerFunc = func(
		_ context.Context,
		_ Config,
		_ kubernetes.Interface,
		_ kubernetes.Interface,
		_ informers.SharedInformerFactory,
		_ events.EventRecorder,
	) *Runner {
		calls.Add(1)
		return nil
	}

	client := fake.NewSimpleClientset()
	factory := informers.NewSharedInformerFactory(client, 0)

	for i := 0; i < 3; i++ {
		if err := StartFromEnv(context.Background(), client, nil, factory, nil); err != nil {
			t.Fatalf("StartFromEnv() call %d error: %v", i+1, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected StartFromEnv to spawn rebalancer once across multiple profile calls, got %d", got)
	}
}

func TestRunnerLeaderElection(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	spotPrefs := map[string]string{
		api.AnnotationMinVRAMGB:   "24",
		api.AnnotationSpotPolicy:  "preferred",
		api.AnnotationCostProfile: "cheapest",
	}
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

	var evictionCount atomic.Int32
	evictClient := fake.NewSimpleClientset()
	evictClient.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "eviction" {
			evictionCount.Add(1)
			return true, nil, nil
		}
		return false, nil, nil
	})
	leaseClient := fake.NewSimpleClientset()

	makeCfg := func(identity string) Config {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Interval = 50 * time.Millisecond
		cfg.Cooldown = 10 * time.Minute
		cfg.LeaderElect = true
		cfg.LeaseNamespace = "kube-system"
		cfg.LeaseName = "gsched-rebalancer-test"
		cfg.LeaderIdentity = identity
		cfg.LeaseDuration = 2 * time.Second
		cfg.RenewDeadline = 1 * time.Second
		cfg.RetryPeriod = 100 * time.Millisecond
		return cfg
	}

	runnerA, _ := newTestRunner(makeCfg("gsched-a"), now, evictClient, snap)
	runnerA.leaseClient = leaseClient
	runnerB, _ := newTestRunner(makeCfg("gsched-b"), now, evictClient, snap)
	runnerB.leaseClient = leaseClient

	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelA()
	defer cancelB()

	doneA := make(chan struct{})
	doneB := make(chan struct{})
	go func() {
		defer close(doneA)
		runnerA.Run(ctxA)
	}()

	// Wait until runnerA acquires the Lease on leaseClient and performs exactly 1 eviction on evictClient.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		lease, err := leaseClient.CoordinationV1().Leases("kube-system").Get(context.Background(), "gsched-rebalancer-test", metav1.GetOptions{})
		if err == nil && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == "gsched-a" && evictionCount.Load() >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := evictionCount.Load(); got != 1 {
		t.Fatalf("expected leader gsched-a to perform exactly 1 eviction, got %d", got)
	}

	// Start standby runnerB and verify it does NOT evict while gsched-a holds the Lease.
	go func() {
		defer close(doneB)
		runnerB.Run(ctxB)
	}()
	time.Sleep(350 * time.Millisecond)
	if got := evictionCount.Load(); got != 1 {
		t.Fatalf("expected standby gsched-b not to evict while gsched-a holds lease, got %d total evictions", got)
	}

	// Stop runnerA; verify runnerB takes over leadership on leaseClient.
	cancelA()
	<-doneA

	failoverDeadline := time.Now().Add(4 * time.Second)
	tookOver := false
	for time.Now().Before(failoverDeadline) {
		lease, err := leaseClient.CoordinationV1().Leases("kube-system").Get(context.Background(), "gsched-rebalancer-test", metav1.GetOptions{})
		if err == nil && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == "gsched-b" {
			tookOver = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancelB()
	<-doneB

	if !tookOver {
		t.Fatalf("expected standby gsched-b to acquire lease after gsched-a stopped")
	}
}
