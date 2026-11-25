package rebalancer

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
)

// Runner executes periodic GPU rebalancing cycles using shared client-go Informer caches
// and the policy/v1 Eviction API.
type Runner struct {
	cfg        Config
	client     kubernetes.Interface
	podLister  corelisters.PodLister
	nodeLister corelisters.NodeLister
	rsLister   appslisters.ReplicaSetLister
	recorder   events.EventRecorder
	synced     []cache.InformerSynced
	now        func() time.Time

	mu          sync.Mutex
	lastEvicted map[string]time.Time
}

// StartFromEnv loads GSCHED_* configuration and, if enabled, starts the background rebalancer
// sharing kube-scheduler's InformerFactory, ClientSet, and EventRecorder.
func StartFromEnv(
	ctx context.Context,
	client kubernetes.Interface,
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

	// Register informers before kube-scheduler starts the shared factory.
	podInformer := informerFactory.Core().V1().Pods()
	nodeInformer := informerFactory.Core().V1().Nodes()
	rsInformer := informerFactory.Apps().V1().ReplicaSets()

	runner := &Runner{
		cfg:        cfg,
		client:     client,
		podLister:  podInformer.Lister(),
		nodeLister: nodeInformer.Lister(),
		rsLister:   rsInformer.Lister(),
		recorder:   recorder,
		synced: []cache.InformerSynced{
			podInformer.Informer().HasSynced,
			nodeInformer.Informer().HasSynced,
			rsInformer.Informer().HasSynced,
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
		"defragmentSingleGPU", cfg.DefragmentSingleGPU,
		"dryRun", cfg.DryRun,
	)

	go runner.Run(ctx)
	return nil
}

// Run blocks until ctx is canceled, executing RunOnce on a jittered periodic interval.
func (r *Runner) Run(ctx context.Context) {
	if len(r.synced) > 0 {
		if !cache.WaitForCacheSync(ctx.Done(), r.synced...) {
			klog.InfoS("GPU rebalancer stopped before informer caches synced")
			return
		}
	}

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

	now := r.now()
	plan := Plan(now, r.cfg, ClusterSnapshot{
		Nodes:       nodes,
		Pods:        pods,
		ReplicaSets: replicaSets,
	}, r.snapshotLastEvicted())

	if len(plan) == 0 {
		klog.V(3).InfoS("GPU rebalance cycle completed with no evictions")
		return nil
	}

	for _, cand := range plan {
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
