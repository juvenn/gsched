package rebalance

import (
	"context"
	"fmt"
	"sync"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"

	"gsched/internal/kube"
)

// RuntimeDeps provides the shared Kubernetes client-go dependencies used to run an embedded Runner.
type RuntimeDeps struct {
	Client          kubernetes.Interface
	KubeConfig      *restclient.Config
	InformerFactory informers.SharedInformerFactory
	Recorder        events.EventRecorder
}

// Launcher manages the lifecycle of a single embedded Runner per application instance
// (avoiding package-global state when multiple scheduler profiles invoke the plugin hook).
type Launcher struct {
	mu      sync.Mutex
	cfg     Config
	started bool
	wg      sync.WaitGroup
	runFunc func(ctx context.Context, r *Runner)
}

// NewLauncher creates a new instance-scoped Launcher.
func NewLauncher() *Launcher {
	return &Launcher{}
}

// Configure sets the validated Config to use when Start is invoked.
func (l *Launcher) Configure(cfg Config) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cfg = cfg
}

// Start constructs and launches the Runner at most once for this Launcher instance.
func (l *Launcher) Start(ctx context.Context, deps RuntimeDeps) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.cfg.Enabled {
		if !l.started {
			klog.V(2).InfoS("GPU rebalancer disabled (set GSCHED_REBALANCE_ENABLED=true to enable)")
		}
		return nil
	}
	if l.started {
		klog.V(2).InfoS("Embedded GPU rebalancer already started for this application; skipping duplicate hook")
		return nil
	}
	if deps.Client == nil || deps.InformerFactory == nil {
		return fmt.Errorf("embedded rebalancer requires non-nil client and informerFactory")
	}

	leaseClient := deps.Client
	if l.cfg.LeaderElect && deps.KubeConfig != nil {
		dedicated, err := NewLeaseClient(deps.KubeConfig, l.cfg.RenewDeadline)
		if err != nil {
			return err
		}
		leaseClient = dedicated
	}

	runner, err := NewRunner(l.cfg, RunnerDeps{
		Client:      deps.Client,
		LeaseClient: leaseClient,
		Observer:    kube.NewClusterObserver(deps.InformerFactory),
		Recorder:    deps.Recorder,
	})
	if err != nil {
		return err
	}

	run := l.runFunc
	if run == nil {
		run = func(ctx context.Context, r *Runner) {
			r.Run(ctx)
		}
	}

	l.started = true
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		run(ctx, runner)
	}()
	return nil
}

// Wait blocks until the launched Runner goroutine (if any) has exited.
func (l *Launcher) Wait() {
	l.wg.Wait()
}
