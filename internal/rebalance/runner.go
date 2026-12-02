package rebalance

import (
	"context"
	"encoding/json"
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

const (
	stateConfigMapSuffix   = "-state"
	stateKeyLastRebalanced = "lastRebalanced"
)

// RunnerDeps holds the runtime dependencies required to construct a Runner.
type RunnerDeps struct {
	Client      kubernetes.Interface
	LeaseClient kubernetes.Interface
	Observer    SnapshotProvider
	Recorder    events.EventRecorder
}

// Runner executes periodic GPU rebalancing cycles using shared cluster observations
// and the policy/v1 Eviction API.
type Runner struct {
	cfg         Config
	client      kubernetes.Interface
	leaseClient kubernetes.Interface
	observer    SnapshotProvider
	recorder    events.EventRecorder
	now         func() time.Time

	mu             sync.Mutex
	lastRebalanced time.Time
}

// NewLeaseClient builds a dedicated low-QPS client with a bounded request timeout
// to isolate leader-election Lease renewals from scheduler/controller traffic.
func NewLeaseClient(kubeConfig *restclient.Config, renewDeadline time.Duration) (kubernetes.Interface, error) {
	if kubeConfig == nil {
		return nil, fmt.Errorf("kubeConfig must be non-nil to build leader-election client")
	}
	lcCfg := restclient.AddUserAgent(restclient.CopyConfig(kubeConfig), "gsched-rebalancer-leader-election")
	lcCfg.QPS = 5
	lcCfg.Burst = 10
	if renewDeadline > 0 {
		lcCfg.Timeout = renewDeadline / 2
	}
	client, err := kubernetes.NewForConfig(lcCfg)
	if err != nil {
		return nil, fmt.Errorf("creating rebalancer leader-election client: %w", err)
	}
	return client, nil
}

// NewRunner validates cfg and deps and constructs a Runner without starting background goroutines.
// The caller owns starting and canceling Run(ctx).
func NewRunner(cfg Config, deps RunnerDeps) (*Runner, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid rebalancer config: %w", err)
	}
	if deps.Client == nil {
		return nil, fmt.Errorf("rebalancer requires a non-nil Kubernetes client")
	}
	if deps.Observer == nil {
		return nil, fmt.Errorf("rebalancer requires a non-nil cluster snapshot observer")
	}

	leaseClient := deps.LeaseClient
	if leaseClient == nil {
		leaseClient = deps.Client
	}
	if cfg.LeaderElect {
		cfg.LeaderIdentity = uniqueLeaderIdentity(cfg.LeaderIdentity)
	}

	return &Runner{
		cfg:         cfg,
		client:      deps.Client,
		leaseClient: leaseClient,
		observer:    deps.Observer,
		recorder:    deps.Recorder,
		now:         time.Now,
	}, nil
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
	klog.InfoS("Starting GPU rebalancer",
		"interval", r.cfg.Interval,
		"minSavingsPercent", r.cfg.MinSavingsPercent,
		"minPodAge", r.cfg.MinPodAge,
		"maxEvictionsPercent", r.cfg.MaxEvictionsPercent,
		"cooldown", r.cfg.Cooldown,
		"pendingGracePeriod", r.cfg.PendingGracePeriod,
		"defragmentSingleGPU", r.cfg.DefragmentSingleGPU,
		"dryRun", r.cfg.DryRun,
		"leaderElect", r.cfg.LeaderElect,
		"leaseNamespace", r.cfg.LeaseNamespace,
		"leaseName", r.cfg.LeaseName,
		"identity", r.cfg.LeaderIdentity,
	)

	if r.observer != nil {
		if synced := r.observer.Synced(); len(synced) > 0 {
			if !cache.WaitForCacheSync(ctx.Done(), synced...) {
				klog.InfoS("GPU rebalancer stopped before informer caches synced")
				return
			}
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

	snap, err := r.observer.Snapshot()
	if err != nil {
		return err
	}

	plan := Plan(ctx, now, r.cfg, snap)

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
				"explanation", cand.Explanation,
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
			"explanation", cand.Explanation,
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
