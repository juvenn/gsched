package rebalancer

import (
	"context"
	"fmt"
	"sync"

	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedcache "k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/interpodaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodename"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeunschedulable"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodevolumelimits"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/tainttoleration"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumerestrictions"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumezone"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
	"k8s.io/klog/v2"

	"gsched/pkg/plugin"
)

var registerMetricsOnce sync.Once

// filterSimulator runs the real kube-scheduler Filter plugins (taints, nodeAffinity,
// resources, hostPorts, inter-pod affinity, podTopologySpread, volume binding/restrictions/
// zones/CSI attachment limits, and GPUScheduler) against a private point-in-time cluster
// snapshot so the rebalancer never drifts from the scheduler's feasibility decisions.
type filterSimulator struct {
	ctx               context.Context
	cancel            context.CancelFunc
	nodes             []*v1.Node
	scheduledPods     []*v1.Pod
	namespaces        []*v1.Namespace
	pvcs              []*v1.PersistentVolumeClaim
	pvs               []*v1.PersistentVolume
	storageClass      []*storagev1.StorageClass
	csiNodes          []*storagev1.CSINode
	csiDrivers        []*storagev1.CSIDriver
	csiCapacities     []*storagev1.CSIStorageCapacity
	volumeAttachments []*storagev1.VolumeAttachment
	snap              *schedcache.Snapshot
	fwk               framework.Framework
}

func newFilterSimulator(cluster ClusterSnapshot) (*filterSimulator, error) {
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

	sim := &filterSimulator{
		nodes:             cluster.Nodes,
		scheduledPods:     scheduledPods,
		namespaces:        namespaces,
		pvcs:              cluster.PVCs,
		pvs:               cluster.PVs,
		storageClass:      cluster.StorageClasses,
		csiNodes:          cluster.CSINodes,
		csiDrivers:        cluster.CSIDrivers,
		csiCapacities:     cluster.CSIStorageCapacities,
		volumeAttachments: cluster.VolumeAttachments,
	}
	if err := sim.rebuild(); err != nil {
		return nil, err
	}
	return sim, nil
}

func (s *filterSimulator) rebuild() error {
	if s.cancel != nil {
		s.cancel()
	}

	snap := schedcache.NewSnapshot(s.scheduledPods, s.nodes)

	// Seed an in-memory fake Clientset + SharedInformerFactory with the point-in-time snapshot
	// objects so informer-backed plugins (InterPodAffinity, VolumeBinding, VolumeRestrictions,
	// VolumeZone, NodeVolumeLimits) populate their listers and AssumeCaches cleanly.
	var objects []runtime.Object
	for _, ns := range s.namespaces {
		if ns != nil {
			objects = append(objects, ns)
		}
	}
	for _, pvc := range s.pvcs {
		if pvc != nil {
			objects = append(objects, pvc)
		}
	}
	for _, pv := range s.pvs {
		if pv != nil {
			objects = append(objects, pv)
		}
	}
	for _, sc := range s.storageClass {
		if sc != nil {
			objects = append(objects, sc)
		}
	}
	for _, cn := range s.csiNodes {
		if cn != nil {
			objects = append(objects, cn)
		}
	}
	for _, cd := range s.csiDrivers {
		if cd != nil {
			objects = append(objects, cd)
		}
	}
	for _, cap := range s.csiCapacities {
		if cap != nil {
			objects = append(objects, cap)
		}
	}
	for _, va := range s.volumeAttachments {
		if va != nil {
			objects = append(objects, va)
		}
	}

	fakeClient := fake.NewSimpleClientset(objects...)
	informerFactory := informers.NewSharedInformerFactory(fakeClient, 0)

	reg := plugins.NewInTreeRegistry()
	reg[plugin.Name] = plugin.New

	ctx, cancel := context.WithCancel(context.Background())
	fwk, err := schedruntime.NewFramework(
		ctx,
		reg,
		newFilterSimulationProfile(),
		schedruntime.WithClientSet(fakeClient),
		schedruntime.WithSnapshotSharedLister(snap),
		schedruntime.WithInformerFactory(informerFactory),
	)
	if err != nil {
		cancel()
		return fmt.Errorf("creating filter simulation framework: %w", err)
	}

	informerFactory.Start(ctx.Done())
	informerFactory.WaitForCacheSync(ctx.Done())

	s.ctx = ctx
	s.cancel = cancel
	s.snap = snap
	s.fwk = fwk
	return nil
}

// newFilterSimulationProfile builds an allow-listed KubeSchedulerProfile containing the
// core scheduling and storage PreFilter/Filter plugins used to verify node feasibility.
func newFilterSimulationProfile() *config.KubeSchedulerProfile {
	preFilterPlugins := []config.Plugin{
		{Name: nodeaffinity.Name},
		{Name: noderesources.Name},
		{Name: nodeports.Name},
		{Name: interpodaffinity.Name},
		{Name: podtopologyspread.Name},
		{Name: volumerestrictions.Name},
		{Name: volumezone.Name},
		{Name: nodevolumelimits.CSIName},
		{Name: volumebinding.Name},
		{Name: plugin.Name},
	}
	filterPlugins := []config.Plugin{
		{Name: nodeunschedulable.Name},
		{Name: nodename.Name},
		{Name: tainttoleration.Name},
		{Name: nodeaffinity.Name},
		{Name: noderesources.Name},
		{Name: nodeports.Name},
		{Name: interpodaffinity.Name},
		{Name: podtopologyspread.Name},
		{Name: volumerestrictions.Name},
		{Name: volumezone.Name},
		{Name: nodevolumelimits.CSIName},
		{Name: volumebinding.Name},
		{Name: plugin.Name},
	}

	return &config.KubeSchedulerProfile{
		SchedulerName: "gsched-filters",
		Plugins: &config.Plugins{
			QueueSort: config.PluginSet{
				Enabled: []config.Plugin{{Name: queuesort.Name}},
			},
			Bind: config.PluginSet{
				Enabled: []config.Plugin{{Name: defaultbinder.Name}},
			},
			PreFilter: config.PluginSet{
				Enabled: preFilterPlugins,
			},
			Filter: config.PluginSet{
				Enabled: filterPlugins,
			},
		},
		PluginConfig: []config.PluginConfig{
			{
				Name: noderesources.Name,
				Args: &config.NodeResourcesFitArgs{
					ScoringStrategy: &config.ScoringStrategy{
						Type: config.LeastAllocated,
						Resources: []config.ResourceSpec{
							{Name: string(v1.ResourceCPU), Weight: 1},
							{Name: string(v1.ResourceMemory), Weight: 1},
						},
					},
				},
			},
			{
				Name: nodeaffinity.Name,
				Args: &config.NodeAffinityArgs{},
			},
			{
				Name: interpodaffinity.Name,
				Args: &config.InterPodAffinityArgs{},
			},
			{
				Name: podtopologyspread.Name,
				Args: &config.PodTopologySpreadArgs{
					DefaultingType: config.ListDefaulting,
				},
			},
			{
				Name: volumebinding.Name,
				Args: &config.VolumeBindingArgs{
					BindTimeoutSeconds: 600,
				},
			},
		},
	}
}

func (s *filterSimulator) Close() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

// prepareCycle clones pod with an empty NodeName, runs PreFilter plugins, and informs
// PreFilterExtensions (such as PodTopologySpread and InterPodAffinity) that pod is
// being removed from currentNodeName.
func (s *filterSimulator) prepareCycle(pod *v1.Pod, currentNodeName string) (*v1.Pod, *framework.CycleState, *framework.PreFilterResult, bool) {
	podToSchedule := pod.DeepCopy()
	podToSchedule.Spec.NodeName = ""

	state := framework.NewCycleState()
	preRes, st, _ := s.fwk.RunPreFilterPlugins(s.ctx, state, podToSchedule)
	if !st.IsSuccess() {
		return nil, nil, nil, false
	}

	if currentNI, err := s.snap.NodeInfos().Get(currentNodeName); err == nil {
		if podInfo, err := framework.NewPodInfo(pod); err == nil {
			_ = s.fwk.RunPreFilterExtensionRemovePod(s.ctx, state, podToSchedule, podInfo, currentNI)
		}
	}

	return podToSchedule, state, preRes, true
}

// feasibleNodes returns the names of all candidate GPU nodes (other than currentNodeName)
// that pass every configured kube-scheduler Filter plugin for pod.
func (s *filterSimulator) feasibleNodes(pod *v1.Pod, currentNodeName string, allowedNodes map[string]*gpuNodeState) map[string]bool {
	podToSchedule, state, preRes, ok := s.prepareCycle(pod, currentNodeName)
	if !ok {
		return nil
	}

	feasible := make(map[string]bool, len(allowedNodes))
	for name := range allowedNodes {
		if name == currentNodeName {
			continue
		}
		if preRes != nil && !preRes.AllNodes() && !preRes.NodeNames.Has(name) {
			continue
		}
		ni, err := s.snap.NodeInfos().Get(name)
		if err != nil || ni == nil || ni.Node() == nil {
			continue
		}
		if s.fwk.RunFilterPlugins(s.ctx, state, podToSchedule, ni).IsSuccess() {
			feasible[name] = true
		}
	}
	return feasible
}

// canFitOnNode re-checks whether pod still passes all Filter plugins on targetNodeName
// against the current (possibly mutated by earlier reservations) snapshot.
func (s *filterSimulator) canFitOnNode(pod *v1.Pod, currentNodeName, targetNodeName string) bool {
	podToSchedule, state, preRes, ok := s.prepareCycle(pod, currentNodeName)
	if !ok {
		return false
	}
	if preRes != nil && !preRes.AllNodes() && !preRes.NodeNames.Has(targetNodeName) {
		return false
	}
	targetNI, err := s.snap.NodeInfos().Get(targetNodeName)
	if err != nil || targetNI == nil {
		return false
	}
	return s.fwk.RunFilterPlugins(s.ctx, state, podToSchedule, targetNI).IsSuccess()
}

// reservePod moves pod virtually from fromNodeName to targetNodeName in the scratch snapshot so
// subsequent candidates in the same cycle see accurate GPUs, CPU, memory, pod count,
// hostPorts, topology spread counts, and inter-pod affinity/anti-affinity without phantom duplicates.
func (s *filterSimulator) reservePod(pod *v1.Pod, fromNodeName, targetNodeName string) {
	reserved := pod.DeepCopy()
	reserved.Spec.NodeName = targetNodeName

	// Replace the existing entry in s.scheduledPods rather than appending a duplicate.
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

	// If the reserved pod carries PodAffinity/PodAntiAffinity, rebuild the Snapshot so
	// Snapshot.HavePodsWithRequiredAntiAffinityList() stays accurate even for initially empty nodes.
	if reserved.Spec.Affinity != nil &&
		(reserved.Spec.Affinity.PodAffinity != nil || reserved.Spec.Affinity.PodAntiAffinity != nil) {
		_ = s.rebuild()
		return
	}

	if fromNI, err := s.snap.NodeInfos().Get(fromNodeName); err == nil && fromNI != nil {
		if err := fromNI.RemovePod(klog.Background(), pod); err != nil {
			// Fall back to full snapshot rebuild if pod lacked a UID in a synthetic test.
			_ = s.rebuild()
			return
		}
	}

	targetNI, err := s.snap.NodeInfos().Get(targetNodeName)
	if err != nil || targetNI == nil {
		return
	}
	targetNI.AddPod(reserved)
}
