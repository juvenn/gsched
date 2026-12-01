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
		cfg:        cfg,
		client:     client,
		nodeLister: corelisters.NewNodeLister(nodeIdx),
		podLister:  corelisters.NewPodLister(podIdx),
		rsLister:   appslisters.NewReplicaSetLister(rsIdx),
		recorder:   recorder,
		now:        func() time.Time { return now },
	}, recorder
}

func countEvictionActions(actions []k8stesting.Action) int {
	n := 0
	for _, a := range actions {
		if a.GetVerb() == "create" && a.GetResource().Resource == "pods" && a.GetSubresource() == "eviction" {
			n++
		}
	}
	return n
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

	t.Run("dry-run emits event without calling Eviction API or writing state ConfigMap", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.DryRun = true

		client := fake.NewSimpleClientset()
		runner, rec := newTestRunner(cfg, now, client, makeSnap())

		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 0 {
			t.Fatalf("expected 0 eviction actions in dry-run, got %d", got)
		}
		if _, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "gsched-rebalancer-state", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no state ConfigMap created in dry-run, got err=%v", err)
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

	t.Run("live mode calls policy/v1 Eviction, persists state ConfigMap, and enforces cooldown", func(t *testing.T) {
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
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected 1 Eviction action, got %d", got)
		}
		cm, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "gsched-rebalancer-state", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected state ConfigMap to be created: %v", err)
		}
		if got, want := cm.Data[stateKeyLastRebalanced], now.UTC().Format(time.RFC3339); got != want {
			t.Fatalf("expected lastRebalanced=%q, got %q", want, got)
		}
		select {
		case <-rec.Events:
		default:
			t.Fatalf("expected RebalanceEvicted event")
		}

		// Immediate second run should be blocked by cluster-wide cooldown.
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("second RunOnce() error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected cooldown to block second eviction, got %d evictions", got)
		}
	})

	t.Run("persists cooldown across Runner restarts and failovers via ConfigMap", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute

		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				return true, nil, nil
			}
			return false, nil, nil
		})

		// Runner 1 evicts at t0 and persists lastRebalanced to ConfigMap.
		runner1, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner1.RunOnce(context.Background()); err != nil {
			t.Fatalf("runner1 RunOnce() error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected 1 eviction from runner1, got %d", got)
		}

		// Fresh Runner 2 (simulating restart/failover with empty in-memory state) at t0+5m must skip.
		t5 := now.Add(5 * time.Minute)
		runner2, _ := newTestRunner(cfg, t5, client, makeSnap())
		if err := runner2.RunOnce(context.Background()); err != nil {
			t.Fatalf("runner2 RunOnce() at t+5m error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected persisted ConfigMap cooldown to block runner2 at t+5m, got %d evictions", got)
		}

		// Once Cooldown has elapsed (t0+16m), Runner 2 evicts and updates ConfigMap via Patch.
		t16 := now.Add(16 * time.Minute)
		runner2.now = func() time.Time { return t16 }
		if err := runner2.RunOnce(context.Background()); err != nil {
			t.Fatalf("runner2 RunOnce() at t+16m error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 2 {
			t.Fatalf("expected runner2 to evict once cooldown elapsed, got %d evictions", got)
		}
		cm, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "gsched-rebalancer-state", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("reading updated state ConfigMap: %v", err)
		}
		if got, want := cm.Data[stateKeyLastRebalanced], t16.UTC().Format(time.RFC3339); got != want {
			t.Fatalf("expected updated lastRebalanced=%q, got %q", want, got)
		}
	})

	t.Run("fails closed and skips rebalancing when state ConfigMap GET fails", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute

		client := fake.NewSimpleClientset()
		client.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "gsched-rebalancer-state", nil)
		})

		runner, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err == nil {
			t.Fatalf("expected RunOnce() to fail closed on state ConfigMap GET error")
		}
		if got := countEvictionActions(client.Actions()); got != 0 {
			t.Fatalf("expected 0 evictions when state ConfigMap GET fails, got %d", got)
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

		runner, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() should handle 429 gracefully, got error: %v", err)
		}
		if !runner.getLastRebalanced().IsZero() {
			t.Fatalf("expected no in-memory cooldown recorded on 429 PDB block")
		}
		if _, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "gsched-rebalancer-state", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no state ConfigMap created on 429 PDB block, got err=%v", err)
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

	t.Run("persists state ConfigMap when context is canceled mid-wave after an eviction", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.MaxEvictionsPercent = 100

		snap := ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 8),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 8),
			},
			ReplicaSets: []*appsv1.ReplicaSet{testRS("rs-a", 2, 2), testRS("rs-b", 2, 2)},
			Pods: []*v1.Pod{
				testPod("pod-a", "gpu-l4-od-1", "rs-a", 1, 10*time.Minute, now, spotPrefs),
				testPod("pod-b", "gpu-l4-od-1", "rs-b", 1, 10*time.Minute, now, spotPrefs),
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				// Simulate lease loss / shutdown right after the first eviction succeeds.
				cancel()
				return true, nil, nil
			}
			return false, nil, nil
		})

		runner, _ := newTestRunner(cfg, now, client, snap)
		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected loop to stop after 1 eviction on context cancel, got %d", got)
		}
		cm, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "gsched-rebalancer-state", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected state ConfigMap to be persisted despite mid-wave cancel: %v", err)
		}
		if got, want := cm.Data[stateKeyLastRebalanced], now.UTC().Format(time.RFC3339); got != want {
			t.Fatalf("expected lastRebalanced=%q, got %q", want, got)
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
		if err := StartFromEnv(context.Background(), client, nil, factory, nil, nil); err != nil {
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
