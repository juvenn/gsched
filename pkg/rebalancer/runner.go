package rebalancer

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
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
	cfg         Config
	client      kubernetes.Interface
	leaseClient kubernetes.Interface
	podLister   corelisters.PodLister
	nodeLister  corelisters.NodeLister
	rsLister    appslisters.ReplicaSetLister
	nsLister    corelisters.NamespaceLister
	recorder    events.EventRecorder
	synced      []cache.InformerSynced
	now         func() time.Time

	mu          sync.Mutex
	lastEvicted map[string]time.Time
}

// StartFromEnv loads GSCHED_* configuration and, if enabled, starts the background rebalancer
// sharing kube-scheduler's InformerFactory, ClientSet, and EventRecorder.
// When leader election is enabled and kubeConfig is non-nil, a dedicated low-QPS client with a
// bounded request timeout is created lazily once to isolate Lease renewals from scheduler traffic.
func StartFromEnv(
	ctx context.Context,
	client kubernetes.Interface,
	kubeConfig *restclient.Config,
	informerFactory informers.SharedInformerFactory,
	recorder events.EventRecorder,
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
	nsInformer := informerFactory.Core().V1().Namespaces()

	if cfg.LeaderElect {
		cfg.LeaderIdentity = uniqueLeaderIdentity(cfg.LeaderIdentity)
	}

	runner := &Runner{
		cfg:         cfg,
		client:      client,
		leaseClient: leaseClient,
		podLister:   podInformer.Lister(),
		nodeLister:  nodeInformer.Lister(),
		rsLister:    rsInformer.Lister(),
		nsLister:    nsInformer.Lister(),
		recorder:    recorder,
		synced: []cache.InformerSynced{
			podInformer.Informer().HasSynced,
			nodeInformer.Informer().HasSynced,
			rsInformer.Informer().HasSynced,
			nsInformer.Informer().HasSynced,
		},
		now:         time.Now,
		lastEvicted: make(map[string]time.Time),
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
	var namespaces []*v1.Namespace
	if r.nsLister != nil {
		namespaces, err = r.nsLister.List(labels.Everything())
		if err != nil {
			return fmt.Errorf("listing namespaces: %w", err)
		}
	}

	now := r.now()
	plan := Plan(now, r.cfg, ClusterSnapshot{
		Nodes:       nodes,
		Pods:        pods,
		ReplicaSets: replicaSets,
		Namespaces:  namespaces,
	}, r.snapshotLastEvicted())

	if len(plan) == 0 {
		klog.V(3).InfoS("GPU rebalance cycle completed with no evictions")
		return nil
	}

	for _, cand := range plan {
		if err := ctx.Err(); err != nil {
			klog.InfoS("Stopping GPU rebalance eviction loop due to context cancellation", "reason", err)
			return nil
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

		r.recordEviction(cand.ReplicaSetKey, now)
		klog.InfoS("Evicted pod for GPU rebalancing",
			"pod", klog.KObj(cand.Pod),
			"fromNode", cand.FromNode,
			"toNode", cand.ToNode,
			"reason", cand.Reason,
			"hourlySavingsUSD", fmt.Sprintf("%.2f", cand.HourlySavingsUSD),
		)
		r.emitEvent(cand.Pod, "RebalanceEvicted", msg)
	}

	return nil
}

func (r *Runner) emitEvent(pod *v1.Pod, reason, message string) {
	if r.recorder == nil {
		return
	}
	r.recorder.Eventf(pod, nil, v1.EventTypeNormal, reason, "Rebalance", message)
}

func (r *Runner) snapshotLastEvicted() map[string]time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make(map[string]time.Time, len(r.lastEvicted))
	for k, v := range r.lastEvicted {
		copied[k] = v
	}
	return copied
}

func (r *Runner) recordEviction(rsKey string, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastEvicted[rsKey] = at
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
