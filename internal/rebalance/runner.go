package rebalance

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"

	"gsched/internal/kube"
)

// RunnerDeps holds the runtime dependencies required to construct a Runner.
type RunnerDeps struct {
	Client      kubernetes.Interface
	LeaseClient kubernetes.Interface
	Observer    SnapshotProvider
	Recorder    events.EventRecorder
}

// Runner executes periodic GPU rebalancing cycles using shared cluster observations,
// persistent ConfigMap operation state, and the policy/v1 Eviction API.
type Runner struct {
	cfg         Config
	client      kubernetes.Interface
	leaseClient kubernetes.Interface
	observer    SnapshotProvider
	recorder    events.EventRecorder
	now         func() time.Time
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
		"recoveryTimeout", r.cfg.RecoveryTimeout,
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

// RunOnce reconciles any active persistent rebalance operation or, when idle and past cooldown,
// selects one move, persists intent before eviction, evicts with a Pod UID precondition, and
// transitions to WaitingRecovery.
func (r *Runner) RunOnce(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return nil
	}

	now := r.now()
	store := newStateStore(r.client, r.cfg.LeaseNamespace, r.cfg.LeaseName)

	rec, err := store.load(ctx)
	if err != nil {
		// Fail closed: if we cannot read state from apiserver/etcd, skip rebalancing.
		return err
	}

	// 1. If idle and within post-recovery cooldown, skip before snapshotting all informers.
	if rec.state.Active == nil && r.cfg.Cooldown > 0 && rec.state.NextEligibleAt != nil && now.Before(rec.state.NextEligibleAt.Time) {
		klog.InfoS("Skipping GPU rebalance cycle: cluster cooldown active",
			"nextEligibleAt", rec.state.NextEligibleAt.Time.UTC().Format(time.RFC3339),
			"remaining", rec.state.NextEligibleAt.Time.Sub(now).Round(time.Second),
		)
		return nil
	}

	snap, err := r.observer.Snapshot()
	if err != nil {
		return err
	}

	// 2. Always reconcile an active operation before proposing any new disruption.
	if rec.state.Active != nil {
		return r.reconcileActive(ctx, now, store, rec, snap)
	}

	// 3. Evaluate cluster snapshot and pick the top candidate.
	plan := Plan(ctx, now, r.cfg, snap)
	if len(plan) == 0 {
		klog.V(3).InfoS("GPU rebalance cycle completed with no evictions")
		return nil
	}

	cand := plan[0]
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
		r.emitEvent(cand.Pod, v1.EventTypeNormal, "RebalanceDryRun", msg)
		return nil
	}

	wl, ok := kube.ResolveWorkload(cand.Pod, snap)
	if !ok {
		klog.InfoS("Skipping rebalance candidate: unable to resolve owning workload in snapshot",
			"pod", klog.KObj(cand.Pod),
		)
		return nil
	}

	recoveryTimeout := kube.ParseRecoveryTimeout(cand.Pod, r.cfg.RecoveryTimeout)
	if recoveryTimeout <= 0 {
		recoveryTimeout = DefaultConfig().RecoveryTimeout
	}

	op := &RebalanceOperation{
		ID:    "move-" + string(uuid.NewUUID())[:8],
		Phase: PhasePrepared,
		Workload: ObjectIdentity{
			Kind:      wl.Kind,
			Namespace: wl.Namespace,
			Name:      wl.Name,
			UID:       wl.UID,
		},
		Pod: ObjectIdentity{
			Kind:      "Pod",
			Namespace: cand.Pod.Namespace,
			Name:      cand.Pod.Name,
			UID:       cand.Pod.UID,
		},
		SourceNode:         cand.FromNode,
		ExpectedNode:       cand.ToNode,
		Reason:             cand.Reason,
		Explanation:        cand.Explanation,
		HourlySavingsUSD:   cand.HourlySavingsUSD,
		WorkloadGeneration: wl.Generation,
		DesiredReplicas:    wl.DesiredReplicas,
		CreatedAt:          metav1.NewTime(now),
		DeadlineAt:         metav1.NewTime(now.Add(recoveryTimeout)),
	}

	// 4. Persist Prepared intent BEFORE requesting eviction (ResourceVersion-checked).
	rec.state.Active = op
	if err := store.save(ctx, rec); err != nil {
		return err
	}

	// 5. Request eviction with a Pod UID precondition so retries never evict a different Pod.
	eviction := &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cand.Pod.Name,
			Namespace: cand.Pod.Namespace,
		},
	}
	if cand.Pod.UID != "" {
		uid := cand.Pod.UID
		eviction.DeleteOptions = &metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{
				UID: &uid,
			},
		}
	}

	if err := r.client.PolicyV1().Evictions(cand.Pod.Namespace).Evict(ctx, eviction); err != nil {
		if apierrors.IsTooManyRequests(err) || apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			if apierrors.IsTooManyRequests(err) {
				klog.InfoS("Eviction deferred by PodDisruptionBudget",
					"operation", op.ID,
					"pod", klog.KObj(cand.Pod),
					"fromNode", cand.FromNode,
					"toNode", cand.ToNode,
				)
			} else {
				klog.InfoS("Eviction skipped because target pod no longer matches precondition",
					"operation", op.ID,
					"pod", klog.KObj(cand.Pod),
					"reason", err.Error(),
				)
			}
			// Eviction definitely did not happen; clear Active without consuming cooldown.
			rec.state.Active = nil
			return r.saveWithGrace(ctx, store, rec)
		}
		// Ambiguous error (e.g. network timeout): leave Prepared persisted so the next cycle reconciles live state.
		return fmt.Errorf("evicting pod %s/%s for operation %s: %w", cand.Pod.Namespace, cand.Pod.Name, op.ID, err)
	}

	// 6. Eviction accepted: transition to WaitingRecovery.
	acceptedAt := metav1.NewTime(now)
	op.Phase = PhaseWaitingRecovery
	op.EvictionAcceptedAt = &acceptedAt
	if err := r.saveWithGrace(ctx, store, rec); err != nil {
		return err
	}

	klog.InfoS("Evicted pod for GPU rebalancing",
		"operation", op.ID,
		"pod", klog.KObj(cand.Pod),
		"fromNode", cand.FromNode,
		"toNode", cand.ToNode,
		"reason", cand.Reason,
		"explanation", cand.Explanation,
		"hourlySavingsUSD", fmt.Sprintf("%.2f", cand.HourlySavingsUSD),
		"deadlineAt", op.DeadlineAt.Time.UTC().Format(time.RFC3339),
	)
	r.emitEvent(cand.Pod, v1.EventTypeNormal, "RebalanceEvicted", msg)
	return nil
}

func (r *Runner) reconcileActive(
	ctx context.Context,
	now time.Time,
	store *stateStore,
	rec *stateRecord,
	snap ClusterSnapshot,
) error {
	op := rec.state.Active
	obs := kube.ObserveWorkload(snap, op.Workload.Kind, op.Workload.Namespace, op.Workload.Name)

	// If the target workload was deleted or mutated mid-operation, discard Active and apply cooldown.
	if !obs.Found || (op.Workload.UID != "" && obs.UID != op.Workload.UID) || obs.Generation != op.WorkloadGeneration {
		klog.InfoS("Discarding active rebalance operation: target workload changed or deleted",
			"operation", op.ID,
			"workload", op.Workload.Kind+"/"+op.Workload.Namespace+"/"+op.Workload.Name,
			"found", obs.Found,
			"expectedGeneration", op.WorkloadGeneration,
			"observedGeneration", obs.Generation,
		)
		return r.finishOperation(ctx, now, store, rec)
	}

	origPod := kube.FindPodByUID(snap.Pods, op.Pod.UID)
	recovered := isWorkloadRecovered(op, origPod, obs, snap)

	if op.Phase == PhasePrepared {
		if origPod != nil && origPod.DeletionTimestamp == nil && !kube.IsTerminalPod(origPod) {
			// Crash/failover occurred before eviction took effect; clear Active without consuming cooldown.
			klog.InfoS("Clearing unfinished Prepared rebalance operation: original pod still running",
				"operation", op.ID,
				"pod", op.Pod.Namespace+"/"+op.Pod.Name,
			)
			rec.state.Active = nil
			return store.save(ctx, rec)
		}
		if recovered {
			klog.InfoS("Rebalance operation recovered during Prepared reconciliation",
				"operation", op.ID,
				"workload", op.Workload.Kind+"/"+op.Workload.Namespace+"/"+op.Workload.Name,
			)
			r.emitWorkloadEvent(op, snap, v1.EventTypeNormal, "RebalanceRecovered",
				fmt.Sprintf("rebalance operation %s recovered for %s/%s", op.ID, op.Workload.Namespace, op.Workload.Name))
			return r.finishOperation(ctx, now, store, rec)
		}
		if !op.DeadlineAt.IsZero() && now.After(op.DeadlineAt.Time) {
			return r.timeoutOperation(ctx, now, store, rec, snap)
		}

		// Eviction took effect prior to crash/failover; advance to WaitingRecovery.
		op.Phase = PhaseWaitingRecovery
		klog.InfoS("Reconciled Prepared rebalance operation to WaitingRecovery",
			"operation", op.ID,
			"pod", op.Pod.Namespace+"/"+op.Pod.Name,
		)
		return store.save(ctx, rec)
	}

	// PhaseWaitingRecovery
	if recovered {
		klog.InfoS("Rebalance operation recovered",
			"operation", op.ID,
			"workload", op.Workload.Kind+"/"+op.Workload.Namespace+"/"+op.Workload.Name,
			"sourceNode", op.SourceNode,
			"expectedNode", op.ExpectedNode,
		)
		r.emitWorkloadEvent(op, snap, v1.EventTypeNormal, "RebalanceRecovered",
			fmt.Sprintf("rebalance operation %s recovered for %s/%s", op.ID, op.Workload.Namespace, op.Workload.Name))
		return r.finishOperation(ctx, now, store, rec)
	}

	if !op.DeadlineAt.IsZero() && now.After(op.DeadlineAt.Time) {
		return r.timeoutOperation(ctx, now, store, rec, snap)
	}

	klog.V(2).InfoS("Waiting for active rebalance operation to recover",
		"operation", op.ID,
		"workload", op.Workload.Kind+"/"+op.Workload.Namespace+"/"+op.Workload.Name,
		"readyReplicas", obs.ReadyReplicas,
		"availableReplicas", obs.AvailableReplicas,
		"desiredReplicas", op.DesiredReplicas,
		"remaining", op.DeadlineAt.Time.Sub(now).Round(time.Second),
	)
	return nil
}

func isWorkloadRecovered(op *RebalanceOperation, origPod *v1.Pod, obs kube.WorkloadObservation, snap ClusterSnapshot) bool {
	if origPod != nil && !kube.IsTerminalPod(origPod) {
		return false
	}
	if !obs.Found || obs.ObservedGeneration < op.WorkloadGeneration {
		return false
	}
	readyPods := kube.CountReadyWorkloadPods(snap, op.Workload.Kind, op.Workload.Namespace, op.Workload.Name, op.Pod.UID)
	if readyPods < op.DesiredReplicas {
		return false
	}
	if op.Workload.Kind == "Deployment" {
		return obs.UpdatedReplicas >= op.DesiredReplicas &&
			obs.AvailableReplicas >= op.DesiredReplicas &&
			obs.ReadyReplicas >= op.DesiredReplicas
	}
	return obs.ReadyReplicas >= op.DesiredReplicas
}

func (r *Runner) finishOperation(ctx context.Context, now time.Time, store *stateStore, rec *stateRecord) error {
	rec.state.Active = nil
	if r.cfg.Cooldown > 0 {
		next := metav1.NewTime(now.Add(r.cfg.Cooldown))
		rec.state.NextEligibleAt = &next
	}
	return store.save(ctx, rec)
}

func (r *Runner) timeoutOperation(
	ctx context.Context,
	now time.Time,
	store *stateStore,
	rec *stateRecord,
	snap ClusterSnapshot,
) error {
	op := rec.state.Active
	msg := fmt.Sprintf("rebalance operation %s for %s/%s did not recover before deadline %s; discarding and waiting for cooldown",
		op.ID, op.Workload.Namespace, op.Workload.Name, op.DeadlineAt.Time.UTC().Format(time.RFC3339))
	klog.InfoS("Rebalance operation recovery timed out; discarding active operation",
		"operation", op.ID,
		"workload", op.Workload.Kind+"/"+op.Workload.Namespace+"/"+op.Workload.Name,
		"pod", op.Pod.Namespace+"/"+op.Pod.Name,
		"deadlineAt", op.DeadlineAt.Time.UTC().Format(time.RFC3339),
	)
	r.emitWorkloadEvent(op, snap, v1.EventTypeWarning, "RebalanceRecoveryTimeout", msg)
	return r.finishOperation(ctx, now, store, rec)
}

func (r *Runner) saveWithGrace(ctx context.Context, store *stateStore, rec *stateRecord) error {
	saveCtx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		saveCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
	}
	return store.save(saveCtx, rec)
}

func (r *Runner) emitEvent(regarding runtime.Object, eventType, reason, message string) {
	if r.recorder == nil || regarding == nil {
		return
	}
	r.recorder.Eventf(regarding, nil, eventType, reason, "Rebalance", message)
}

func (r *Runner) emitWorkloadEvent(op *RebalanceOperation, snap ClusterSnapshot, eventType, reason, message string) {
	if r.recorder == nil {
		return
	}
	switch op.Workload.Kind {
	case "Deployment":
		for _, d := range snap.Deployments {
			if d != nil && d.Namespace == op.Workload.Namespace && d.Name == op.Workload.Name {
				r.emitEvent(d, eventType, reason, message)
				return
			}
		}
		r.emitEvent(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
			Namespace: op.Workload.Namespace, Name: op.Workload.Name, UID: op.Workload.UID,
		}}, eventType, reason, message)
	default:
		for _, rs := range snap.ReplicaSets {
			if rs != nil && rs.Namespace == op.Workload.Namespace && rs.Name == op.Workload.Name {
				r.emitEvent(rs, eventType, reason, message)
				return
			}
		}
		r.emitEvent(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
			Namespace: op.Workload.Namespace, Name: op.Workload.Name, UID: op.Workload.UID,
		}}, eventType, reason, message)
	}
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
