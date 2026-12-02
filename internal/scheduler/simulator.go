package scheduler

import (
	"context"
	"fmt"
	"sort"
	"sync"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	schedcache "k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"

	"gsched/internal/kube"
)

const defaultSchedulerConfigYAML = `apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
profiles:
  - schedulerName: gsched
    plugins:
      preFilter:
        enabled:
          - name: GPUScheduler
      filter:
        enabled:
          - name: GPUScheduler
      preScore:
        enabled:
          - name: GPUScheduler
      score:
        enabled:
          - name: GPUScheduler
            weight: 10
`

var registerMetricsOnce sync.Once

// SimulationResult holds predicted placement scores for a pod if evicted and rescheduled.
// Scores are point-in-time predictions, not reservations.
type SimulationResult struct {
	TargetScores    map[string]int64
	CurrentScore    int64
	CurrentFeasible bool
}

// swappableSnapshot implements framework.SharedLister backed by a replaceable *schedcache.Snapshot.
type swappableSnapshot struct {
	snap *schedcache.Snapshot
}

func (s *swappableSnapshot) NodeInfos() framework.NodeInfoLister {
	return s.snap.NodeInfos()
}

func (s *swappableSnapshot) StorageInfos() framework.StorageInfoLister {
	return s.snap.StorageInfos()
}

// Simulator runs the real kube-scheduler PreFilter/Filter and PreScore/Score plugins
// (including storage and GPUScheduler plugins) against a private point-in-time snapshot.
// A Simulator instance is not safe for concurrent Evaluate or Reserve calls.
type Simulator struct {
	cancel        context.CancelFunc
	nodes         []*v1.Node
	scheduledPods []*v1.Pod
	sharedSnap    *swappableSnapshot
	fwk           framework.Framework
}

// NewSimulator constructs a placement Simulator initialized from snap and an optional scheduler profile.
func NewSimulator(snap kube.ClusterSnapshot, customProfile *config.KubeSchedulerProfile) (*Simulator, error) {
	registerMetricsOnce.Do(metrics.Register)

	scheduledPods := make([]*v1.Pod, 0, len(snap.Pods))
	for _, p := range snap.Pods {
		if p == nil || kube.IsTerminalPod(p) || p.Spec.NodeName == "" {
			continue
		}
		scheduledPods = append(scheduledPods, p)
	}

	namespaces := snap.Namespaces
	if len(namespaces) == 0 {
		// Fallback for tests that omit ClusterSnapshot.Namespaces: synthesize from pod namespaces
		// so InterPodAffinity namespaceSelector (e.g. {}) still resolves namespaces accurately.
		seen := make(map[string]bool)
		for _, p := range scheduledPods {
			if p.Namespace != "" && !seen[p.Namespace] {
				seen[p.Namespace] = true
				namespaces = append(namespaces, &v1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: p.Namespace},
				})
			}
		}
	}

	profile, err := buildSimulationProfile(customProfile)
	if err != nil {
		return nil, err
	}

	var objects []runtime.Object
	for _, ns := range namespaces {
		if ns != nil {
			objects = append(objects, ns)
		}
	}
	for _, rs := range snap.ReplicaSets {
		if rs != nil {
			objects = append(objects, rs)
		}
	}
	for _, svc := range snap.Services {
		if svc != nil {
			objects = append(objects, svc)
		}
	}
	for _, rc := range snap.ReplicationControllers {
		if rc != nil {
			objects = append(objects, rc)
		}
	}
	for _, sts := range snap.StatefulSets {
		if sts != nil {
			objects = append(objects, sts)
		}
	}
	for _, pvc := range snap.PVCs {
		if pvc != nil {
			objects = append(objects, pvc)
		}
	}
	for _, pv := range snap.PVs {
		if pv != nil {
			objects = append(objects, pv)
		}
	}
	for _, sc := range snap.StorageClasses {
		if sc != nil {
			objects = append(objects, sc)
		}
	}
	for _, cn := range snap.CSINodes {
		if cn != nil {
			objects = append(objects, cn)
		}
	}
	for _, cd := range snap.CSIDrivers {
		if cd != nil {
			objects = append(objects, cd)
		}
	}
	for _, c := range snap.CSIStorageCapacities {
		if c != nil {
			objects = append(objects, c)
		}
	}
	for _, va := range snap.VolumeAttachments {
		if va != nil {
			objects = append(objects, va)
		}
	}

	sharedSnap := &swappableSnapshot{
		snap: schedcache.NewSnapshot(scheduledPods, snap.Nodes),
	}

	fakeClient := fake.NewSimpleClientset(objects...)
	informerFactory := informers.NewSharedInformerFactory(fakeClient, 0)

	reg := plugins.NewInTreeRegistry()
	reg[Name] = New

	informerCtx, cancel := context.WithCancel(context.Background())
	fwk, err := schedruntime.NewFramework(
		informerCtx,
		reg,
		profile,
		schedruntime.WithClientSet(fakeClient),
		schedruntime.WithSnapshotSharedLister(sharedSnap),
		schedruntime.WithInformerFactory(informerFactory),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("creating placement simulation framework: %w", err)
	}

	informerFactory.Start(informerCtx.Done())
	informerFactory.WaitForCacheSync(informerCtx.Done())

	return &Simulator{
		cancel:        cancel,
		nodes:         snap.Nodes,
		scheduledPods: scheduledPods,
		sharedSnap:    sharedSnap,
		fwk:           fwk,
	}, nil
}

func buildSimulationProfile(custom *config.KubeSchedulerProfile) (*config.KubeSchedulerProfile, error) {
	if custom != nil {
		return custom.DeepCopy(), nil
	}
	obj, _, err := scheme.Codecs.UniversalDecoder().Decode([]byte(defaultSchedulerConfigYAML), nil, nil)
	if err != nil {
		return nil, fmt.Errorf("decoding default simulation scheduler profile: %w", err)
	}
	cfg, ok := obj.(*config.KubeSchedulerConfiguration)
	if !ok || len(cfg.Profiles) == 0 {
		return nil, fmt.Errorf("unexpected decoded simulation scheduler config type %T", obj)
	}
	return cfg.Profiles[0].DeepCopy(), nil
}

// Close releases background informer goroutines held by the simulator.
func (s *Simulator) Close() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

func podsWithout(pods []*v1.Pod, target *v1.Pod) []*v1.Pod {
	out := make([]*v1.Pod, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		if p.Namespace == target.Namespace && p.Name == target.Name {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (s *Simulator) withPodRemovedFromSnapshot(pod *v1.Pod, fn func()) {
	prev := s.sharedSnap.snap
	s.sharedSnap.snap = schedcache.NewSnapshot(podsWithout(s.scheduledPods, pod), s.nodes)
	defer func() {
		s.sharedSnap.snap = prev
	}()
	fn()
}

// Evaluate runs the full PreFilter -> Filter -> PreScore -> Score pipeline for pod against
// allowedNodes with pod removed from the point-in-time snapshot.
func (s *Simulator) Evaluate(ctx context.Context, pod *v1.Pod, currentNode string, allowedNodes []string) (SimulationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var result SimulationResult
	var evalErr error

	s.withPodRemovedFromSnapshot(pod, func() {
		if err := ctx.Err(); err != nil {
			evalErr = err
			return
		}

		podToSchedule := pod.DeepCopy()
		podToSchedule.Spec.NodeName = ""

		state := framework.NewCycleState()
		preRes, st, _ := s.fwk.RunPreFilterPlugins(ctx, state, podToSchedule)
		if !st.IsSuccess() {
			if st.IsRejected() {
				return
			}
			evalErr = fmt.Errorf("running PreFilter plugins: %w", st.AsError())
			return
		}

		names := append([]string(nil), allowedNodes...)
		sort.Strings(names)

		feasible := make([]*framework.NodeInfo, 0, len(names))
		hasTarget := false
		for _, name := range names {
			if preRes != nil && !preRes.AllNodes() && !preRes.NodeNames.Has(name) {
				continue
			}
			ni, err := s.sharedSnap.NodeInfos().Get(name)
			if err != nil || ni == nil || ni.Node() == nil {
				continue
			}
			if st := s.fwk.RunFilterPlugins(ctx, state, podToSchedule, ni); !st.IsSuccess() {
				if !st.IsRejected() {
					evalErr = fmt.Errorf("running Filter plugins on node %q: %w", name, st.AsError())
					return
				}
				continue
			}
			feasible = append(feasible, ni)
			if name == currentNode {
				result.CurrentFeasible = true
			} else {
				hasTarget = true
			}
		}
		if !hasTarget {
			return
		}

		result.TargetScores = make(map[string]int64, len(feasible))
		if len(feasible) == 1 {
			// Matches kube-scheduler's 1-node shortcut when only one feasible target exists.
			result.TargetScores[feasible[0].Node().Name] = 1
			return
		}

		if st := s.fwk.RunPreScorePlugins(ctx, state, podToSchedule, feasible); !st.IsSuccess() {
			result.TargetScores = nil
			evalErr = fmt.Errorf("running PreScore plugins: %w", st.AsError())
			return
		}
		pluginScores, st := s.fwk.RunScorePlugins(ctx, state, podToSchedule, feasible)
		if !st.IsSuccess() {
			result.TargetScores = nil
			evalErr = fmt.Errorf("running Score plugins: %w", st.AsError())
			return
		}

		for _, nps := range pluginScores {
			if nps.Name == currentNode {
				result.CurrentScore = nps.TotalScore
			} else {
				result.TargetScores[nps.Name] = nps.TotalScore
			}
		}
	})
	return result, evalErr
}

// Reserve virtually moves pod from its current node to targetNode in the scratch snapshot.
func (s *Simulator) Reserve(pod *v1.Pod, targetNode string) {
	reserved := pod.DeepCopy()
	reserved.Spec.NodeName = targetNode

	replaced := false
	for i, existing := range s.scheduledPods {
		if existing != nil && existing.Namespace == pod.Namespace && existing.Name == pod.Name {
			s.scheduledPods[i] = reserved
			replaced = true
			break
		}
	}
	if !replaced {
		s.scheduledPods = append(s.scheduledPods, reserved)
	}
	s.sharedSnap.snap = schedcache.NewSnapshot(s.scheduledPods, s.nodes)
}
