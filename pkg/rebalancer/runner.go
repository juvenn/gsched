package rebalancer

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelisters "k8s.io/client-go/listers/storage/v1"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
)

const (
	stateConfigMapSuffix   = "-state"
	stateKeyLastRebalanced = "lastRebalanced"
)

// startOnce guards against spawning duplicate rebalancer goroutines in a single process
// when kube-scheduler instantiates GPUScheduler across multiple scheduling profiles.
var (
	startOnce       sync.Once
	startRunnerFunc = startRunner
)

// Runner executes periodic GPU rebalancing cycles using shared client-go Informer caches
// and the policy/v1 Eviction API.
type Runner struct {
	cfg               Config
	client            kubernetes.Interface
	leaseClient       kubernetes.Interface
	podLister         corelisters.PodLister
	nodeLister        corelisters.NodeLister
	rsLister          appslisters.ReplicaSetLister
	svcLister         corelisters.ServiceLister
	rcLister          corelisters.ReplicationControllerLister
	stsLister         appslisters.StatefulSetLister
	nsLister          corelisters.NamespaceLister
	pvcLister         corelisters.PersistentVolumeClaimLister
	pvLister          corelisters.PersistentVolumeLister
	scLister          storagelisters.StorageClassLister
	csiNodeLister     storagelisters.CSINodeLister
	csiDriverLister   storagelisters.CSIDriverLister
	csiCapacityLister storagelisters.CSIStorageCapacityLister
	vaLister          storagelisters.VolumeAttachmentLister
	recorder          events.EventRecorder
	synced            []cache.InformerSynced
	now               func() time.Time

	mu             sync.Mutex
	lastRebalanced time.Time
}

// StartFromEnv loads GSCHED_* configuration and, if enabled, starts the background rebalancer
// sharing kube-scheduler's InformerFactory, ClientSet, and EventRecorder.
// When schedulerProfile is non-nil, the rebalancer simulator uses that exact kube-scheduler profile.
// When leader election is enabled and kubeConfig is non-nil, a dedicated low-QPS client with a
// bounded request timeout is created lazily once to isolate Lease renewals from scheduler traffic.
func StartFromEnv(
	ctx context.Context,
	client kubernetes.Interface,
	kubeConfig *restclient.Config,
	informerFactory informers.SharedInformerFactory,
	recorder events.EventRecorder,
	schedulerProfile *schedconfig.KubeSchedulerProfile,
) error {
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		return fmt.Errorf("loading rebalancer config: %w", err)
	}
	if !cfg.Enabled {
		klog.V(2).InfoS("GPU rebalancer disabled (set GSCHED_REBALANCE_ENABLED=true to enable)")
		return nil
	}
	if client == nil || informerFactory == nil {
		return fmt.Errorf("rebalancer requires non-nil client and informerFactory")
	}
	cfg.SchedulerProfile = schedulerProfile

	var startErr error
	started := false
	startOnce.Do(func() {
		started = true
		leaseClient := client
		if cfg.LeaderElect && kubeConfig != nil {
			lcCfg := restclient.AddUserAgent(restclient.CopyConfig(kubeConfig), "gsched-rebalancer-leader-election")
			lcCfg.QPS = 5
			lcCfg.Burst = 10
			lcCfg.Timeout = cfg.RenewDeadline / 2
			dedicated, err := kubernetes.NewForConfig(lcCfg)
			if err != nil {
				startErr = fmt.Errorf("creating rebalancer leader-election client: %w", err)
				return
			}
			leaseClient = dedicated
		}
		startRunnerFunc(ctx, cfg, client, leaseClient, informerFactory, recorder)
	})
	if startErr != nil {
		return startErr
	}
	if !started {
		klog.V(2).InfoS("Embedded GPU rebalancer already started in this process; skipping duplicate initialization")
	}
	return nil
}

func startRunner(
	ctx context.Context,
	cfg Config,
	client kubernetes.Interface,
	leaseClient kubernetes.Interface,
	informerFactory informers.SharedInformerFactory,
	recorder events.EventRecorder,
) *Runner {
	// Register informers before kube-scheduler starts the shared factory.
	podInformer := informerFactory.Core().V1().Pods()
	nodeInformer := informerFactory.Core().V1().Nodes()
	rsInformer := informerFactory.Apps().V1().ReplicaSets()
	svcInformer := informerFactory.Core().V1().Services()
	rcInformer := informerFactory.Core().V1().ReplicationControllers()
	stsInformer := informerFactory.Apps().V1().StatefulSets()
	nsInformer := informerFactory.Core().V1().Namespaces()
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	csiNodeInformer := informerFactory.Storage().V1().CSINodes()
	csiDriverInformer := informerFactory.Storage().V1().CSIDrivers()
	csiCapacityInformer := informerFactory.Storage().V1().CSIStorageCapacities()
	vaInformer := informerFactory.Storage().V1().VolumeAttachments()

	if cfg.LeaderElect {
		cfg.LeaderIdentity = uniqueLeaderIdentity(cfg.LeaderIdentity)
	}

	runner := &Runner{
		cfg:               cfg,
		client:            client,
		leaseClient:       leaseClient,
		podLister:         podInformer.Lister(),
		nodeLister:        nodeInformer.Lister(),
		rsLister:          rsInformer.Lister(),
		svcLister:         svcInformer.Lister(),
		rcLister:          rcInformer.Lister(),
		stsLister:         stsInformer.Lister(),
		nsLister:          nsInformer.Lister(),
		pvcLister:         pvcInformer.Lister(),
		pvLister:          pvInformer.Lister(),
		scLister:          scInformer.Lister(),
		csiNodeLister:     csiNodeInformer.Lister(),
		csiDriverLister:   csiDriverInformer.Lister(),
		csiCapacityLister: csiCapacityInformer.Lister(),
		vaLister:          vaInformer.Lister(),
		recorder:          recorder,
		synced: []cache.InformerSynced{
			podInformer.Informer().HasSynced,
			nodeInformer.Informer().HasSynced,
			rsInformer.Informer().HasSynced,
			svcInformer.Informer().HasSynced,
			rcInformer.Informer().HasSynced,
			stsInformer.Informer().HasSynced,
			nsInformer.Informer().HasSynced,
			pvcInformer.Informer().HasSynced,
			pvInformer.Informer().HasSynced,
			scInformer.Informer().HasSynced,
			csiNodeInformer.Informer().HasSynced,
			csiDriverInformer.Informer().HasSynced,
			csiCapacityInformer.Informer().HasSynced,
			vaInformer.Informer().HasSynced,
		},
		now: time.Now,
	}

	klog.InfoS("Starting embedded GPU rebalancer",
		"interval", cfg.Interval,
		"minSavingsPercent", cfg.MinSavingsPercent,
		"minPodAge", cfg.MinPodAge,
		"maxEvictionsPercent", cfg.MaxEvictionsPercent,
		"cooldown", cfg.Cooldown,
		"pendingGracePeriod", cfg.PendingGracePeriod,
		"defragmentSingleGPU", cfg.DefragmentSingleGPU,
		"dryRun", cfg.DryRun,
		"leaderElect", cfg.LeaderElect,
		"leaseNamespace", cfg.LeaseNamespace,
		"leaseName", cfg.LeaseName,
		"identity", cfg.LeaderIdentity,
	)

	go runner.Run(ctx)
	return runner
}

// uniqueLeaderIdentity builds a per-process unique Lease holder identity (<base>_<uuid>)
// so two processes sharing a hostname (e.g. hostNetwork: true) or env never collide on leadership.
func uniqueLeaderIdentity(base string) string {
	base = strings.TrimSpace(base)
	if base == "" {
		if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
			base = strings.TrimSpace(host)
		} else {
			base = "gsched-rebalancer"
		}
	}
	return fmt.Sprintf("%s_%s", base, uuid.NewUUID())
}

// Run blocks until ctx is canceled, executing RunOnce on a jittered periodic interval.
// When LeaderElect is enabled, only the holder of the coordination.k8s.io/v1 Lease runs the loop.
func (r *Runner) Run(ctx context.Context) {
	if len(r.synced) > 0 {
		if !cache.WaitForCacheSync(ctx.Done(), r.synced...) {
			klog.InfoS("GPU rebalancer stopped before informer caches synced")
			return
		}
	}

	if r.cfg.LeaderElect {
		r.runWithLeaderElection(ctx)
		return
	}

	r.runLoop(ctx)
}

func (r *Runner) runWithLeaderElection(ctx context.Context) {
	identity := r.cfg.LeaderIdentity
	if identity == "" {
		identity = uniqueLeaderIdentity("")
	}
	leaseDuration := r.cfg.LeaseDuration
	if leaseDuration <= 0 {
		leaseDuration = 15 * time.Second
	}
	renewDeadline := r.cfg.RenewDeadline
	if renewDeadline <= 0 {
		renewDeadline = 10 * time.Second
	}
	retryPeriod := r.cfg.RetryPeriod
	if retryPeriod <= 0 {
		retryPeriod = 2 * time.Second
	}

	leaseClient := r.leaseClient
	if leaseClient == nil {
		leaseClient = r.client
	}

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      r.cfg.LeaseName,
			Namespace: r.cfg.LeaseNamespace,
		},
		Client: leaseClient.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}

	for ctx.Err() == nil {
		elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   leaseDuration,
			RenewDeadline:   renewDeadline,
			RetryPeriod:     retryPeriod,
			Name:            r.cfg.LeaseName,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(leaderCtx context.Context) {
					klog.InfoS("Acquired GPU rebalancer leader lease",
						"identity", identity,
						"lease", r.cfg.LeaseNamespace+"/"+r.cfg.LeaseName,
					)
					r.runLoop(leaderCtx)
				},
				OnStoppedLeading: func() {
					if ctx.Err() != nil {
						klog.InfoS("Stopped GPU rebalancer leader loop on context cancellation",
							"identity", identity,
							"lease", r.cfg.LeaseNamespace+"/"+r.cfg.LeaseName,
						)
						return
					}
					klog.InfoS("Lost GPU rebalancer leader lease",
						"identity", identity,
						"lease", r.cfg.LeaseNamespace+"/"+r.cfg.LeaseName,
					)
				},
				OnNewLeader: func(current string) {
					if current == identity {
						return
					}
					klog.InfoS("GPU rebalancer observing leader",
						"identity", identity,
						"leader", current,
						"lease", r.cfg.LeaseNamespace+"/"+r.cfg.LeaseName,
					)
				},
			},
		})
		if err != nil {
			klog.ErrorS(err, "Failed to initialize GPU rebalancer leader elector")
			return
		}

		// Blocks until leadership is lost or ctx is canceled; if ctx is still active, rejoin as standby.
		elector.Run(ctx)
	}
}

func (r *Runner) runLoop(ctx context.Context) {
	for {
		delay := jitteredInterval(r.cfg.Interval)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			klog.InfoS("GPU rebalancer stopped")
			return
		case <-timer.C:
			if err := r.RunOnce(ctx); err != nil {
				klog.ErrorS(err, "GPU rebalance cycle failed")
			}
		}
	}
}

// RunOnce runs a single level-triggered rebalance evaluation and executes planned evictions.
func (r *Runner) RunOnce(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return nil
	}

	now := r.now()
	if r.cfg.Cooldown > 0 {
		last, err := r.loadLastRebalanced(ctx)
		if err != nil {
			// Fail closed: if we cannot read state from apiserver/etcd, skip rebalancing.
			return err
		}
		if !last.IsZero() && now.Sub(last) < r.cfg.Cooldown {
			klog.InfoS("Skipping GPU rebalance cycle: cluster cooldown active",
				"lastRebalanced", last.UTC().Format(time.RFC3339),
				"cooldown", r.cfg.Cooldown,
				"remaining", (r.cfg.Cooldown - now.Sub(last)).Round(time.Second),
			)
			return nil
		}
	}

	nodes, err := r.nodeLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("listing nodes: %w", err)
	}
	pods, err := r.podLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("listing pods: %w", err)
	}
	replicaSets, err := r.rsLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("listing replicasets: %w", err)
	}
	var services []*v1.Service
	if r.svcLister != nil {
		services, err = r.svcLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing services: %w", err)
		}
	}
	var replicationControllers []*v1.ReplicationController
	if r.rcLister != nil {
		replicationControllers, err = r.rcLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing replicationcontrollers: %w", err)
		}
	}
	var statefulSets []*appsv1.StatefulSet
	if r.stsLister != nil {
		statefulSets, err = r.stsLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing statefulsets: %w", err)
		}
	}
	var namespaces []*v1.Namespace
	if r.nsLister != nil {
		namespaces, err = r.nsLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing namespaces: %w", err)
		}
	}
	var pvcs []*v1.PersistentVolumeClaim
	if r.pvcLister != nil {
		pvcs, err = r.pvcLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing persistentvolumeclaims: %w", err)
		}
	}
	var pvs []*v1.PersistentVolume
	if r.pvLister != nil {
		pvs, err = r.pvLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing persistentvolumes: %w", err)
		}
	}
	var storageClasses []*storagev1.StorageClass
	if r.scLister != nil {
		storageClasses, err = r.scLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing storageclasses: %w", err)
		}
	}
	var csiNodes []*storagev1.CSINode
	if r.csiNodeLister != nil {
		csiNodes, err = r.csiNodeLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing csinodes: %w", err)
		}
	}
	var csiDrivers []*storagev1.CSIDriver
	if r.csiDriverLister != nil {
		csiDrivers, err = r.csiDriverLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing csidrivers: %w", err)
		}
	}
	var csiCapacities []*storagev1.CSIStorageCapacity
	if r.csiCapacityLister != nil {
		csiCapacities, err = r.csiCapacityLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing csistoragecapacities: %w", err)
		}
	}
	var volumeAttachments []*storagev1.VolumeAttachment
	if r.vaLister != nil {
		volumeAttachments, err = r.vaLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing volumeattachments: %w", err)
		}
	}

	plan := Plan(now, r.cfg, ClusterSnapshot{
		Nodes:                  nodes,
		Pods:                   pods,
		ReplicaSets:            replicaSets,
		Services:               services,
		ReplicationControllers: replicationControllers,
		StatefulSets:           statefulSets,
		Namespaces:             namespaces,
		PVCs:                   pvcs,
		PVs:                    pvs,
		StorageClasses:         storageClasses,
		CSINodes:               csiNodes,
		CSIDrivers:             csiDrivers,
		CSIStorageCapacities:   csiCapacities,
		VolumeAttachments:      volumeAttachments,
	})

	if len(plan) == 0 {
		klog.V(3).InfoS("GPU rebalance cycle completed with no evictions")
		return nil
	}

	evictedCount := 0
	for _, cand := range plan {
		if err := ctx.Err(); err != nil {
			klog.InfoS("Stopping GPU rebalance eviction loop due to context cancellation", "reason", err)
			break
		}

		msg := fmt.Sprintf("rebalancing pod %s/%s from %s to %s (%s, est. saves $%.2f/hr)",
			cand.Pod.Namespace, cand.Pod.Name, cand.FromNode, cand.ToNode, cand.Reason, cand.HourlySavingsUSD)

		if r.cfg.DryRun {
			klog.InfoS("Dry-run rebalance candidate",
				"pod", klog.KObj(cand.Pod),
				"fromNode", cand.FromNode,
				"toNode", cand.ToNode,
				"reason", cand.Reason,
				"hourlySavingsUSD", fmt.Sprintf("%.2f", cand.HourlySavingsUSD),
			)
			r.emitEvent(cand.Pod, "RebalanceDryRun", msg)
			continue
		}

		eviction := &policyv1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cand.Pod.Name,
				Namespace: cand.Pod.Namespace,
			},
		}
		if err := r.client.PolicyV1().Evictions(cand.Pod.Namespace).Evict(ctx, eviction); err != nil {
			if apierrors.IsTooManyRequests(err) {
				klog.InfoS("Eviction deferred by PodDisruptionBudget",
					"pod", klog.KObj(cand.Pod),
					"fromNode", cand.FromNode,
					"toNode", cand.ToNode,
				)
				continue
			}
			if apierrors.IsNotFound(err) {
				continue
			}
			klog.ErrorS(err, "Failed to evict pod for rebalancing", "pod", klog.KObj(cand.Pod))
			continue
		}

		evictedCount++
		klog.InfoS("Evicted pod for GPU rebalancing",
			"pod", klog.KObj(cand.Pod),
			"fromNode", cand.FromNode,
			"toNode", cand.ToNode,
			"reason", cand.Reason,
			"hourlySavingsUSD", fmt.Sprintf("%.2f", cand.HourlySavingsUSD),
		)
		r.emitEvent(cand.Pod, "RebalanceEvicted", msg)
	}

	if evictedCount > 0 {
		saveCtx := ctx
		if ctx.Err() != nil {
			var cancel context.CancelFunc
			saveCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
		}
		if err := r.saveLastRebalanced(saveCtx, now); err != nil {
			return err
		}
	}

	return nil
}

func (r *Runner) emitEvent(pod *v1.Pod, reason, message string) {
	if r.recorder == nil {
		return
	}
	r.recorder.Eventf(pod, nil, v1.EventTypeNormal, reason, "Rebalance", message)
}

func (r *Runner) stateConfigMapRef() (namespace, name string) {
	namespace = strings.TrimSpace(r.cfg.LeaseNamespace)
	if namespace == "" {
		namespace = "kube-system"
	}
	leaseName := strings.TrimSpace(r.cfg.LeaseName)
	if leaseName == "" {
		leaseName = "gsched-rebalancer"
	}
	return namespace, leaseName + stateConfigMapSuffix
}

func (r *Runner) getLastRebalanced() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastRebalanced
}

func (r *Runner) setLastRebalanced(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if at.After(r.lastRebalanced) {
		r.lastRebalanced = at
	}
}

func (r *Runner) loadLastRebalanced(ctx context.Context) (time.Time, error) {
	effective := r.getLastRebalanced()
	ns, name := r.stateConfigMapRef()

	cm, err := r.client.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return effective, nil
		}
		return time.Time{}, fmt.Errorf("reading rebalancer state configmap %s/%s: %w", ns, name, err)
	}

	if raw := strings.TrimSpace(cm.Data[stateKeyLastRebalanced]); raw != "" {
		parsed, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			klog.ErrorS(err, "Ignoring malformed lastRebalanced timestamp in state ConfigMap",
				"configmap", ns+"/"+name,
				"value", raw,
			)
		} else if parsed.After(effective) {
			effective = parsed
		}
	}
	return effective, nil
}

func (r *Runner) saveLastRebalanced(ctx context.Context, at time.Time) error {
	r.setLastRebalanced(at)

	ns, name := r.stateConfigMapRef()
	ts := at.UTC().Format(time.RFC3339)

	patchBytes, err := json.Marshal(map[string]any{
		"data": map[string]string{
			stateKeyLastRebalanced: ts,
		},
	})
	if err != nil {
		return fmt.Errorf("marshaling rebalancer state patch: %w", err)
	}

	_, err = r.client.CoreV1().ConfigMaps(ns).Patch(ctx, name, types.MergePatchType, patchBytes, metav1.PatchOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("patching rebalancer state configmap %s/%s: %w", ns, name, err)
	}

	cm := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Data: map[string]string{
			stateKeyLastRebalanced: ts,
		},
	}
	if _, createErr := r.client.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{}); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			if _, retryErr := r.client.CoreV1().ConfigMaps(ns).Patch(ctx, name, types.MergePatchType, patchBytes, metav1.PatchOptions{}); retryErr != nil {
				return fmt.Errorf("patching rebalancer state configmap %s/%s after create race: %w", ns, name, retryErr)
			}
			return nil
		}
		return fmt.Errorf("creating rebalancer state configmap %s/%s: %w", ns, name, createErr)
	}
	return nil
}

// jitteredInterval adds ±10% random jitter around base to avoid synchronized spikes.
func jitteredInterval(base time.Duration) time.Duration {
	if base <= 0 {
		return time.Second
	}
	// factor in [0.9, 1.1]
	factor := 0.9 + rand.Float64()*0.2
	return time.Duration(float64(base) * factor)
}
