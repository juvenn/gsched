package rebalance

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"

	"gsched/internal/kube"
)

type mutableSnapshotProvider struct {
	snap ClusterSnapshot
}

func (s *mutableSnapshotProvider) Snapshot() (ClusterSnapshot, error) {
	return s.snap, nil
}

func (s *mutableSnapshotProvider) Synced() []cache.InformerSynced {
	return nil
}

func newTestRunner(cfg Config, now time.Time, client *fake.Clientset, snap ClusterSnapshot) (*Runner, *mutableSnapshotProvider, *events.FakeRecorder) {
	if cfg.EvaluatorFactory == nil {
		cfg.EvaluatorFactory = testEvaluatorFactory(nil)
	}
	obs := &mutableSnapshotProvider{snap: snap}
	recorder := events.NewFakeRecorder(10)
	return &Runner{
		cfg:      cfg,
		client:   client,
		observer: obs,
		recorder: recorder,
		now:      func() time.Time { return now },
	}, obs, recorder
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

func readPersistedState(t *testing.T, client *fake.Clientset, name string) RebalanceState {
	t.Helper()
	cm, err := client.CoreV1().ConfigMaps("kube-system").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting state ConfigMap %s: %v", name, err)
	}
	var st RebalanceState
	if err := json.Unmarshal([]byte(cm.Data[stateDataKey]), &st); err != nil {
		t.Fatalf("decoding state.json: %v (raw=%q)", err, cm.Data[stateDataKey])
	}
	return st
}

func testDeployment(name string, uid types.UID, generation, observedGen int64, desired, ready, available, updated int32) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  "default",
			UID:        uid,
			Generation: generation,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &desired,
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: observedGen,
			ReadyReplicas:      ready,
			AvailableReplicas:  available,
			UpdatedReplicas:    updated,
		},
	}
}

func testOwnedRS(name, deployName string, deployUID types.UID, replicas, ready int32) *appsv1.ReplicaSet {
	rs := testRS(name, replicas, ready)
	rs.UID = types.UID("uid-" + name)
	rs.Generation = 1
	rs.Status.ObservedGeneration = 1
	rs.OwnerReferences = []metav1.OwnerReference{
		{Kind: "Deployment", Name: deployName, UID: deployUID},
	}
	return rs
}

func TestRunnerRunOnce(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	spotPrefs := map[string]string{
		kube.AnnotationMinVRAMGB:   "24",
		kube.AnnotationSpotPolicy:  "preferred",
		kube.AnnotationCostProfile: "cheapest",
	}

	makeSnap := func() ClusterSnapshot {
		return ClusterSnapshot{
			Nodes: []*v1.Node{
				testNode("gpu-l4-od-1", "L4", 24, "pcie", "on-demand", "0.70", 4),
				testNode("gpu-l4-spot-2", "L4", 24, "pcie", "spot", "0.28", 4),
			},
			Deployments: []*appsv1.Deployment{
				testDeployment("llama-8b", "deploy-uid-1", 3, 3, 2, 2, 2, 2),
			},
			ReplicaSets: []*appsv1.ReplicaSet{
				testOwnedRS("llama-8b-rs", "llama-8b", "deploy-uid-1", 2, 2),
			},
			Pods: []*v1.Pod{
				testPod("llama-8b-1", "gpu-l4-od-1", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs),
				testPod("llama-8b-2", "gpu-l4-spot-2", "llama-8b-rs", 1, 10*time.Minute, now, spotPrefs),
			},
		}
	}

	allowEviction := func(client *fake.Clientset) {
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				return true, nil, nil
			}
			return false, nil, nil
		})
	}

	t.Run("dry-run emits event without calling Eviction API or writing state ConfigMap", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.DryRun = true

		client := fake.NewSimpleClientset()
		runner, _, rec := newTestRunner(cfg, now, client, makeSnap())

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
			if !strings.Contains(evt, "RebalanceDryRun") {
				t.Fatalf("expected RebalanceDryRun event, got %q", evt)
			}
		default:
			t.Fatalf("expected RebalanceDryRun event")
		}
	})

	t.Run("persists Prepared before UID-preconditioned Evict, transitions to WaitingRecovery, and enforces recovery then cooldown", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute
		cfg.RecoveryTimeout = 10 * time.Minute

		var order []string
		var evictedUID types.UID
		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			cm := action.(k8stesting.CreateAction).GetObject().(*v1.ConfigMap)
			var st RebalanceState
			_ = json.Unmarshal([]byte(cm.Data[stateDataKey]), &st)
			if st.Active != nil {
				order = append(order, "cm-create:"+string(st.Active.Phase))
			}
			return false, nil, nil
		})
		client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			cm := action.(k8stesting.UpdateAction).GetObject().(*v1.ConfigMap)
			var st RebalanceState
			_ = json.Unmarshal([]byte(cm.Data[stateDataKey]), &st)
			if st.Active != nil {
				order = append(order, "cm-update:"+string(st.Active.Phase))
			} else {
				order = append(order, "cm-update:idle")
			}
			return false, nil, nil
		})
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				ev := action.(k8stesting.CreateAction).GetObject().(*policyv1.Eviction)
				if ev.DeleteOptions != nil && ev.DeleteOptions.Preconditions != nil && ev.DeleteOptions.Preconditions.UID != nil {
					evictedUID = *ev.DeleteOptions.Preconditions.UID
				}
				order = append(order, "evict")
				return true, nil, nil
			}
			return false, nil, nil
		})

		runner, obs, rec := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}

		wantOrder := []string{"cm-create:Prepared", "evict", "cm-update:WaitingRecovery"}
		if strings.Join(order, ",") != strings.Join(wantOrder, ",") {
			t.Fatalf("write/evict order = %v, want %v", order, wantOrder)
		}
		if evictedUID != "uid-llama-8b-1" {
			t.Fatalf("expected eviction Preconditions.UID=uid-llama-8b-1, got %q", evictedUID)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active == nil || st.Active.Phase != PhaseWaitingRecovery || st.Active.Workload.Kind != "Deployment" || st.Active.WorkloadGeneration != 3 {
			t.Fatalf("unexpected active operation: %+v", st.Active)
		}
		select {
		case evt := <-rec.Events:
			if !strings.Contains(evt, "RebalanceEvicted") {
				t.Fatalf("expected RebalanceEvicted event, got %q", evt)
			}
		default:
			t.Fatalf("expected RebalanceEvicted event")
		}

		// Even if Deployment status is momentarily stale (still reporting 2/2) after fast pod deletion,
		// having only 1 Ready live pod in snap.Pods must keep the operation in WaitingRecovery.
		t1 := now.Add(1 * time.Minute)
		runner.now = func() time.Time { return t1 }
		obs.snap.Pods = []*v1.Pod{
			testPod("llama-8b-2", "gpu-l4-spot-2", "llama-8b-rs", 1, 11*time.Minute, t1, spotPrefs),
		}
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() during stale Deployment status error: %v", err)
		}
		st = readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active == nil || st.Active.Phase != PhaseWaitingRecovery {
			t.Fatalf("expected WaitingRecovery while only 1 live pod is Ready despite stale Deployment status, got %+v", st.Active)
		}

		// While replacement is starting (original pod gone, Deployment 1/2 available), stays WaitingRecovery.
		t2 := now.Add(2 * time.Minute)
		runner.now = func() time.Time { return t2 }
		obs.snap.Pods = []*v1.Pod{
			testPod("llama-8b-2", "gpu-l4-spot-2", "llama-8b-rs", 1, 12*time.Minute, t2, spotPrefs),
			testPod("llama-8b-replacement", "gpu-l4-spot-2", "llama-8b-rs", 1, 1*time.Minute, t2, spotPrefs),
		}
		obs.snap.Deployments = []*appsv1.Deployment{
			testDeployment("llama-8b", "deploy-uid-1", 3, 3, 2, 1, 1, 2),
		}
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() during recovery error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected no new eviction while WaitingRecovery, got %d", got)
		}
		st = readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active == nil || st.Active.Phase != PhaseWaitingRecovery {
			t.Fatalf("expected operation to remain WaitingRecovery, got %+v", st.Active)
		}

		// Once live pods are Ready AND Deployment ObservedGeneration & Available/Ready replicas catch up,
		// operation completes and sets cooldown.
		t4 := now.Add(4 * time.Minute)
		runner.now = func() time.Time { return t4 }
		obs.snap.Deployments = []*appsv1.Deployment{
			testDeployment("llama-8b", "deploy-uid-1", 3, 3, 2, 2, 2, 2),
		}
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() on recovery error: %v", err)
		}
		st = readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active != nil {
			t.Fatalf("expected Active cleared after recovery, got %+v", st.Active)
		}
		if st.NextEligibleAt == nil || !st.NextEligibleAt.Time.Equal(t4.Add(15*time.Minute)) {
			t.Fatalf("expected NextEligibleAt=%s, got %+v", t4.Add(15*time.Minute), st.NextEligibleAt)
		}

		// Cooldown blocks a fresh Runner (simulating failover) at t4+5m.
		runner2, _, _ := newTestRunner(cfg, t4.Add(5*time.Minute), client, makeSnap())
		if err := runner2.RunOnce(context.Background()); err != nil {
			t.Fatalf("runner2 RunOnce() during cooldown error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 1 {
			t.Fatalf("expected cooldown to block runner2, got %d evictions", got)
		}

		// After cooldown elapses (t4+16m), runner2 can start a new operation.
		runner2.now = func() time.Time { return t4.Add(16 * time.Minute) }
		if err := runner2.RunOnce(context.Background()); err != nil {
			t.Fatalf("runner2 RunOnce() after cooldown error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 2 {
			t.Fatalf("expected second eviction after cooldown, got %d", got)
		}
	})

	t.Run("reconciles Prepared crash when original pod still running by clearing Active without cooldown", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute

		client := fake.NewSimpleClientset()
		store := newStateStore(client, cfg.LeaseNamespace, cfg.LeaseName)
		rec := &stateRecord{
			state: RebalanceState{
				Version: stateSchemaVersion,
				Active: &RebalanceOperation{
					ID:                 "move-crash1",
					Phase:              PhasePrepared,
					Workload:           ObjectIdentity{Kind: "Deployment", Namespace: "default", Name: "llama-8b", UID: "deploy-uid-1"},
					Pod:                ObjectIdentity{Kind: "Pod", Namespace: "default", Name: "llama-8b-1", UID: "uid-llama-8b-1"},
					WorkloadGeneration: 3,
					DesiredReplicas:    2,
					CreatedAt:          metav1.NewTime(now),
					DeadlineAt:         metav1.NewTime(now.Add(10 * time.Minute)),
				},
			},
		}
		if err := store.save(context.Background(), rec); err != nil {
			t.Fatalf("seeding Prepared state: %v", err)
		}

		runner, _, _ := newTestRunner(cfg, now.Add(1*time.Minute), client, makeSnap())
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if got := countEvictionActions(client.Actions()); got != 0 {
			t.Fatalf("expected no blind retry eviction when reconciling Prepared, got %d", got)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active != nil || st.NextEligibleAt != nil {
			t.Fatalf("expected Active and NextEligibleAt cleared, got %+v", st)
		}
	})

	t.Run("reconciles Prepared crash when original pod is terminating into WaitingRecovery", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		store := newStateStore(client, cfg.LeaseNamespace, cfg.LeaseName)
		rec := &stateRecord{
			state: RebalanceState{
				Version: stateSchemaVersion,
				Active: &RebalanceOperation{
					ID:                 "move-crash2",
					Phase:              PhasePrepared,
					Workload:           ObjectIdentity{Kind: "Deployment", Namespace: "default", Name: "llama-8b", UID: "deploy-uid-1"},
					Pod:                ObjectIdentity{Kind: "Pod", Namespace: "default", Name: "llama-8b-1", UID: "uid-llama-8b-1"},
					WorkloadGeneration: 3,
					DesiredReplicas:    2,
					CreatedAt:          metav1.NewTime(now),
					DeadlineAt:         metav1.NewTime(now.Add(10 * time.Minute)),
				},
			},
		}
		if err := store.save(context.Background(), rec); err != nil {
			t.Fatalf("seeding Prepared state: %v", err)
		}

		snap := makeSnap()
		delTime := metav1.NewTime(now.Add(10 * time.Second))
		snap.Pods[0].DeletionTimestamp = &delTime

		runner, _, _ := newTestRunner(cfg, now.Add(1*time.Minute), client, snap)
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active == nil || st.Active.Phase != PhaseWaitingRecovery {
			t.Fatalf("expected Prepared -> WaitingRecovery, got %+v", st.Active)
		}
	})

	t.Run("discards timed-out WaitingRecovery operation, emits warning, and applies cooldown", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute

		client := fake.NewSimpleClientset()
		store := newStateStore(client, cfg.LeaseNamespace, cfg.LeaseName)
		rec := &stateRecord{
			state: RebalanceState{
				Version: stateSchemaVersion,
				Active: &RebalanceOperation{
					ID:                 "move-timeout",
					Phase:              PhaseWaitingRecovery,
					Workload:           ObjectIdentity{Kind: "Deployment", Namespace: "default", Name: "llama-8b", UID: "deploy-uid-1"},
					Pod:                ObjectIdentity{Kind: "Pod", Namespace: "default", Name: "llama-8b-1", UID: "uid-llama-8b-1"},
					WorkloadGeneration: 3,
					DesiredReplicas:    2,
					CreatedAt:          metav1.NewTime(now),
					DeadlineAt:         metav1.NewTime(now.Add(10 * time.Minute)),
				},
			},
		}
		if err := store.save(context.Background(), rec); err != nil {
			t.Fatalf("seeding WaitingRecovery state: %v", err)
		}

		snap := makeSnap()
		snap.Pods = nil // original pod gone, replacement stuck unready
		snap.Deployments = []*appsv1.Deployment{
			testDeployment("llama-8b", "deploy-uid-1", 3, 3, 2, 1, 1, 2),
		}

		tLate := now.Add(11 * time.Minute)
		runner, _, recorder := newTestRunner(cfg, tLate, client, snap)
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active != nil {
			t.Fatalf("expected timed-out Active operation to be discarded, got %+v", st.Active)
		}
		if st.NextEligibleAt == nil || !st.NextEligibleAt.Time.Equal(tLate.Add(15*time.Minute)) {
			t.Fatalf("expected cooldown set after timeout, got %+v", st.NextEligibleAt)
		}
		select {
		case evt := <-recorder.Events:
			if !strings.Contains(evt, "RebalanceRecoveryTimeout") {
				t.Fatalf("expected RebalanceRecoveryTimeout event, got %q", evt)
			}
		default:
			t.Fatalf("expected RebalanceRecoveryTimeout warning event")
		}
	})

	t.Run("discards active operation and applies cooldown when workload generation changes", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 10 * time.Minute

		client := fake.NewSimpleClientset()
		store := newStateStore(client, cfg.LeaseNamespace, cfg.LeaseName)
		rec := &stateRecord{
			state: RebalanceState{
				Version: stateSchemaVersion,
				Active: &RebalanceOperation{
					ID:                 "move-gen",
					Phase:              PhaseWaitingRecovery,
					Workload:           ObjectIdentity{Kind: "Deployment", Namespace: "default", Name: "llama-8b", UID: "deploy-uid-1"},
					Pod:                ObjectIdentity{Kind: "Pod", Namespace: "default", Name: "llama-8b-1", UID: "uid-llama-8b-1"},
					WorkloadGeneration: 3,
					DesiredReplicas:    2,
					CreatedAt:          metav1.NewTime(now),
					DeadlineAt:         metav1.NewTime(now.Add(10 * time.Minute)),
				},
			},
		}
		if err := store.save(context.Background(), rec); err != nil {
			t.Fatalf("seeding WaitingRecovery state: %v", err)
		}

		snap := makeSnap()
		snap.Deployments = []*appsv1.Deployment{
			testDeployment("llama-8b", "deploy-uid-1", 4, 4, 2, 1, 1, 1),
		}

		t2 := now.Add(2 * time.Minute)
		runner, _, _ := newTestRunner(cfg, t2, client, snap)
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active != nil || st.NextEligibleAt == nil {
			t.Fatalf("expected Active discarded and cooldown set on generation change, got %+v", st)
		}
	})

	t.Run("fails closed without evicting when Prepared state write hits ResourceVersion conflict", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		allowEviction(client)
		client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "gsched-rebalancer-state", nil)
		})

		runner, _, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err == nil {
			t.Fatalf("expected error on state ConfigMap conflict")
		}
		if got := countEvictionActions(client.Actions()); got != 0 {
			t.Fatalf("expected 0 evictions when Prepared write fails, got %d", got)
		}
	})

	t.Run("fails closed and skips rebalancing when state ConfigMap GET fails", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		client.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "gsched-rebalancer-state", nil)
		})

		runner, _, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err == nil {
			t.Fatalf("expected RunOnce() to fail closed on state ConfigMap GET error")
		}
		if got := countEvictionActions(client.Actions()); got != 0 {
			t.Fatalf("expected 0 evictions when state ConfigMap GET fails, got %d", got)
		}
	})

	t.Run("handles PDB 429 TooManyRequests by clearing Active without recording cooldown", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.Cooldown = 15 * time.Minute

		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				return true, nil, apierrors.NewTooManyRequests("cannot evict pod as it would violate the pod's disruption budget", 10)
			}
			return false, nil, nil
		})

		runner, _, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() should handle 429 gracefully, got error: %v", err)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active != nil || st.NextEligibleAt != nil {
			t.Fatalf("expected Active and NextEligibleAt nil after PDB 429, got %+v", st)
		}
	})

	t.Run("stops immediately when context is canceled", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		client := fake.NewSimpleClientset()
		runner, _, _ := newTestRunner(cfg, now, client, makeSnap())

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		if len(client.Actions()) != 0 {
			t.Fatalf("expected 0 API calls on canceled context, got %d", len(client.Actions()))
		}
	})

	t.Run("persists WaitingRecovery when context is canceled right after eviction succeeds", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Enabled = true

		ctx, cancel := context.WithCancel(context.Background())
		client := fake.NewSimpleClientset()
		client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "eviction" {
				cancel()
				return true, nil, nil
			}
			return false, nil, nil
		})

		runner, _, _ := newTestRunner(cfg, now, client, makeSnap())
		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce() error: %v", err)
		}
		st := readPersistedState(t, client, "gsched-rebalancer-state")
		if st.Active == nil || st.Active.Phase != PhaseWaitingRecovery {
			t.Fatalf("expected WaitingRecovery persisted despite post-eviction cancel, got %+v", st.Active)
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

func TestNewRunnerValidation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Enabled = true
	client := fake.NewSimpleClientset()
	obs := &mutableSnapshotProvider{}

	if _, err := NewRunner(cfg, RunnerDeps{Observer: obs}); err == nil {
		t.Fatalf("expected error when Client is nil")
	}
	if _, err := NewRunner(cfg, RunnerDeps{Client: client}); err == nil {
		t.Fatalf("expected error when Observer is nil")
	}

	r, err := NewRunner(cfg, RunnerDeps{Client: client, Observer: obs})
	if err != nil {
		t.Fatalf("NewRunner() unexpected error: %v", err)
	}
	if r.cfg.LeaderIdentity == "" {
		t.Fatalf("expected NewRunner to populate unique LeaderIdentity when LeaderElect is true")
	}
}

func TestLauncherStartsOncePerInstance(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.LeaderElect = false

	var calls atomic.Int32
	launcher := NewLauncher()
	launcher.runFunc = func(_ context.Context, _ *Runner) {
		calls.Add(1)
	}
	launcher.Configure(cfg)

	client := fake.NewSimpleClientset()
	deps := RuntimeDeps{
		Client:          client,
		InformerFactory: informers.NewSharedInformerFactory(client, 0),
		Recorder:        events.NewFakeRecorder(1),
	}

	for i := 0; i < 3; i++ {
		if err := launcher.Start(context.Background(), deps); err != nil {
			t.Fatalf("Start() call %d error: %v", i+1, err)
		}
	}
	launcher.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected Launcher to start once per instance, got %d", got)
	}
}

func TestRunnerLeaderElection(t *testing.T) {
	now := time.Date(2026, 11, 25, 17, 0, 0, 0, time.UTC)
	spotPrefs := map[string]string{
		kube.AnnotationMinVRAMGB:   "24",
		kube.AnnotationSpotPolicy:  "preferred",
		kube.AnnotationCostProfile: "cheapest",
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

	runnerA, _, _ := newTestRunner(makeCfg("gsched-a"), now, evictClient, snap)
	runnerA.leaseClient = leaseClient
	runnerB, _, _ := newTestRunner(makeCfg("gsched-b"), now, evictClient, snap)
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
