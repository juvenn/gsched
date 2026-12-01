package rebalancer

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

	"gsched/pkg/plugin"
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

// swappableSnapshot implements framework.SharedLister backed by a replaceable *schedcache.Snapshot.
// Swapping the snapshot when evaluating a candidate (with that candidate removed) or after a
// reservation keeps NodeInfos, affinity lists, and StorageInfos (usedPVCSet for RWOP) completely
// consistent without mutating NodeInfo in place or recreating the framework.
type swappableSnapshot struct {
	snap *schedcache.Snapshot
}

func (s *swappableSnapshot) NodeInfos() framework.NodeInfoLister {
	return s.snap.NodeInfos()
}

func (s *swappableSnapshot) StorageInfos() framework.StorageInfoLister {
	return s.snap.StorageInfos()
}

// filterSimulator runs the real kube-scheduler PreFilter/Filter and PreScore/Score plugins
// (using the configured scheduler profile or upstream defaults + GPUScheduler) against a
// private point-in-time cluster snapshot so the rebalancer never drifts from actual scheduling.
type filterSimulator struct {
	ctx           context.Context
	cancel        context.CancelFunc
	nodes         []*v1.Node
	scheduledPods []*v1.Pod
	sharedSnap    *swappableSnapshot
	fwk           framework.Framework
}

func newFilterSimulator(cluster ClusterSnapshot, customProfile *config.KubeSchedulerProfile) (*filterSimulator, error) {
	registerMetricsOnce.Do(metrics.Register)

	scheduledPods := make([]*v1.Pod, 0, len(cluster.Pods))
	for _, p := range cluster.Pods {
		if p == nil || isTerminalPod(p) || p.Spec.NodeName == "" {
			continue
		}
		scheduledPods = append(scheduledPods, p)
	}

	namespaces := cluster.Namespaces
	if len(namespaces) == 0 {
		// Fallback for unit tests that omit ClusterSnapshot.Namespaces: synthesize from pod namespaces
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

	// Seed an in-memory fake Clientset + SharedInformerFactory with the point-in-time snapshot
	// objects so informer-backed plugins (InterPodAffinity, PodTopologySpread SystemDefaulting,
	// VolumeBinding, VolumeRestrictions, VolumeZone, NodeVolumeLimits) populate their listers
	// and AssumeCaches cleanly.
	var objects []runtime.Object
	for _, ns := range namespaces {
		if ns != nil {
			objects = append(objects, ns)
		}
	}
	for _, rs := range cluster.ReplicaSets {
		if rs != nil {
			objects = append(objects, rs)
		}
	}
	for _, svc := range cluster.Services {
		if svc != nil {
			objects = append(objects, svc)
		}
	}
	for _, rc := range cluster.ReplicationControllers {
		if rc != nil {
			objects = append(objects, rc)
		}
	}
	for _, sts := range cluster.StatefulSets {
		if sts != nil {
			objects = append(objects, sts)
		}
	}
	for _, pvc := range cluster.PVCs {
		if pvc != nil {
			objects = append(objects, pvc)
		}
	}
	for _, pv := range cluster.PVs {
		if pv != nil {
			objects = append(objects, pv)
		}
	}
	for _, sc := range cluster.StorageClasses {
		if sc != nil {
			objects = append(objects, sc)
		}
	}
	for _, cn := range cluster.CSINodes {
		if cn != nil {
			objects = append(objects, cn)
		}
	}
	for _, cd := range cluster.CSIDrivers {
		if cd != nil {
			objects = append(objects, cd)
		}
	}
	for _, c := range cluster.CSIStorageCapacities {
		if c != nil {
			objects = append(objects, c)
		}
	}
	for _, va := range cluster.VolumeAttachments {
		if va != nil {
			objects = append(objects, va)
		}
	}

	sharedSnap := &swappableSnapshot{
		snap: schedcache.NewSnapshot(scheduledPods, cluster.Nodes),
	}

	fakeClient := fake.NewSimpleClientset(objects...)
	informerFactory := informers.NewSharedInformerFactory(fakeClient, 0)

	reg := plugins.NewInTreeRegistry()
	reg[plugin.Name] = plugin.New

	ctx, cancel := context.WithCancel(context.Background())
	fwk, err := schedruntime.NewFramework(
		ctx,
		reg,
		profile,
		schedruntime.WithClientSet(fakeClient),
		schedruntime.WithSnapshotSharedLister(sharedSnap),
		schedruntime.WithInformerFactory(informerFactory),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("creating filter simulation framework: %w", err)
	}

	informerFactory.Start(ctx.Done())
	informerFactory.WaitForCacheSync(ctx.Done())

	return &filterSimulator{
		ctx:           ctx,
		cancel:        cancel,
		nodes:         cluster.Nodes,
		scheduledPods: scheduledPods,
		sharedSnap:    sharedSnap,
		fwk:           fwk,
	}, nil
}

// buildSimulationProfile returns a deep copy of custom if provided, or decodes the default
// KubeSchedulerConfiguration (inheriting all upstream v1 defaults: SystemDefaulting for
// PodTopologySpread, HardPodAffinityWeight=1, default score weights, plus GPUScheduler weight 10).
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

func (s *filterSimulator) Close() {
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

// withPodRemovedFromSnapshot temporarily swaps s.sharedSnap to a fresh Snapshot built without pod
// so NodeInfos, affinity lists, and usedPVCSet (VolumeRestrictions RWOP) all reflect post-eviction state.
func (s *filterSimulator) withPodRemovedFromSnapshot(pod *v1.Pod, fn func()) {
	prev := s.sharedSnap.snap
	s.sharedSnap.snap = schedcache.NewSnapshot(podsWithout(s.scheduledPods, pod), s.nodes)
	defer func() {
		s.sharedSnap.snap = prev
	}()
	fn()
}

func (s *filterSimulator) prepareCycle(pod *v1.Pod) (*v1.Pod, *framework.CycleState, *framework.PreFilterResult, bool) {
	podToSchedule := pod.DeepCopy()
	podToSchedule.Spec.NodeName = ""

	state := framework.NewCycleState()
	preRes, st, _ := s.fwk.RunPreFilterPlugins(s.ctx, state, podToSchedule)
	if !st.IsSuccess() {
		return nil, nil, nil, false
	}
	return podToSchedule, state, preRes, true
}

// scoreFeasibleNodes evaluates the full PreFilter -> Filter -> PreScore -> Score pipeline for pod
// against allowedNodes (including currentNodeName) with pod removed from the scratch snapshot.
// It returns combined scores for feasible target nodes, the combined score for currentNodeName,
// and whether currentNodeName itself passed Filter.
func (s *filterSimulator) scoreFeasibleNodes(
	pod *v1.Pod,
	currentNodeName string,
	allowedNodes map[string]*gpuNodeState,
) (targetScores map[string]int64, currentScore int64, currentFeasible bool) {
	s.withPodRemovedFromSnapshot(pod, func() {
		podToSchedule, state, preRes, ok := s.prepareCycle(pod)
		if !ok {
			return
		}

		names := make([]string, 0, len(allowedNodes))
		for name := range allowedNodes {
			names = append(names, name)
		}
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
			if !s.fwk.RunFilterPlugins(s.ctx, state, podToSchedule, ni).IsSuccess() {
				continue
			}
			feasible = append(feasible, ni)
			if name == currentNodeName {
				currentFeasible = true
			} else {
				hasTarget = true
			}
		}
		if !hasTarget {
			return
		}

		targetScores = make(map[string]int64, len(feasible))
		if len(feasible) == 1 {
			// Matches kube-scheduler's 1-node shortcut when only one feasible target exists.
			targetScores[feasible[0].Node().Name] = 1
			return
		}

		if st := s.fwk.RunPreScorePlugins(s.ctx, state, podToSchedule, feasible); !st.IsSuccess() {
			targetScores = nil
			return
		}
		pluginScores, st := s.fwk.RunScorePlugins(s.ctx, state, podToSchedule, feasible)
		if !st.IsSuccess() {
			targetScores = nil
			return
		}

		for _, nps := range pluginScores {
			if nps.Name == currentNodeName {
				currentScore = nps.TotalScore
			} else {
				targetScores[nps.Name] = nps.TotalScore
			}
		}
	})
	return targetScores, currentScore, currentFeasible
}

// reservePod moves pod virtually from its current node to targetNodeName in the scratch snapshot
// so subsequent candidates in the same cycle see accurate resources, affinity, spread, and PVCs.
func (s *filterSimulator) reservePod(pod *v1.Pod, targetNodeName string) {
	reserved := pod.DeepCopy()
	reserved.Spec.NodeName = targetNodeName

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
