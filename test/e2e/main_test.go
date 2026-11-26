//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/envfuncs"
	"sigs.k8s.io/e2e-framework/support/kwok"
)

const clusterName = "gsched"

var (
	testenv        env.Environment
	repoRoot       string
	schedulerCmds  map[string]*exec.Cmd
	replicaNames   = []string{"gsched-replica-1", "gsched-replica-2"}
	gschedBinPath  string
	runtimeCfgPath string
)

func TestMain(m *testing.M) {
	var err error
	repoRoot, err = filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve repo root: %v\n", err)
		os.Exit(1)
	}

	keepCluster := os.Getenv("KEEP_CLUSTER") == "1"
	testenv = env.New()

	testenv.Setup(
		deleteStaleKWOKCluster(),
		envfuncs.CreateCluster(kwok.NewProvider(), clusterName),
		exportLocalKubeconfig(),
		applySimulatedNodes(),
		buildAndStartGSched(),
	)

	if keepCluster {
		testenv.Finish(printKeepClusterHint())
	} else {
		testenv.Finish(
			stopGSched(),
			envfuncs.DestroyCluster(clusterName),
		)
	}

	os.Exit(testenv.Run(m))
}

func deleteStaleKWOKCluster() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		_ = exec.CommandContext(ctx, "kwokctl", "delete", "cluster", "--name", clusterName).Run()
		return ctx, nil
	}
}

func exportLocalKubeconfig() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		localDir := filepath.Join(repoRoot, ".local")
		if err := os.MkdirAll(localDir, 0o755); err != nil {
			return ctx, err
		}
		data, err := os.ReadFile(cfg.KubeconfigFile())
		if err != nil {
			return ctx, fmt.Errorf("reading kwok kubeconfig: %w", err)
		}
		dst := filepath.Join(localDir, clusterName+".kubeconfig")
		if err := os.WriteFile(dst, data, 0o600); err != nil {
			return ctx, fmt.Errorf("writing %s: %w", dst, err)
		}
		return ctx, nil
	}
}

func applySimulatedNodes() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		r, err := cfg.NewClient()
		if err != nil {
			return ctx, err
		}
		nodesFile := filepath.Join(repoRoot, "manifests", "kwok", "nodes.yaml")
		if err := decoder.DecodeEachFile(ctx, os.DirFS(filepath.Dir(nodesFile)), filepath.Base(nodesFile),
			decoder.CreateHandler(r.Resources()),
		); err != nil {
			return ctx, fmt.Errorf("applying simulated nodes: %w", err)
		}

		// Wait until all 7 simulated nodes report Ready=True.
		err = wait.For(func(ctx context.Context) (bool, error) {
			var list v1.NodeList
			if err := r.Resources().List(ctx, &list); err != nil {
				return false, err
			}
			if len(list.Items) < 7 {
				return false, nil
			}
			for _, n := range list.Items {
				if !isNodeReady(&n) {
					return false, nil
				}
			}
			return true, nil
		}, wait.WithTimeout(30*time.Second), wait.WithInterval(500*time.Millisecond))
		return ctx, err
	}
}

func buildAndStartGSched() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		gschedBinPath = filepath.Join(repoRoot, "bin", "gsched")
		if err := os.MkdirAll(filepath.Dir(gschedBinPath), 0o755); err != nil {
			return ctx, err
		}
		build := exec.CommandContext(ctx, "go", "build", "-o", gschedBinPath, "./cmd/gsched")
		build.Dir = repoRoot
		if out, err := build.CombinedOutput(); err != nil {
			return ctx, fmt.Errorf("go build gsched failed: %w\n%s", err, string(out))
		}

		localDir := filepath.Join(repoRoot, ".local")
		kubeconfigDst := filepath.Join(localDir, clusterName+".kubeconfig")
		baseCfg, err := os.ReadFile(filepath.Join(repoRoot, "config", "scheduler-config.yaml"))
		if err != nil {
			return ctx, err
		}
		runtimeCfgPath = filepath.Join(localDir, clusterName+"-scheduler-config.yaml")
		// Flip leaderElect to true while reusing resourceNamespace/resourceName from config/scheduler-config.yaml.
		haCfg := strings.Replace(string(baseCfg), "leaderElect: false", "leaderElect: true", 1)
		runtimeCfg := haCfg + fmt.Sprintf("\nclientConnection:\n  kubeconfig: %s\n", kubeconfigDst)
		if err := os.WriteFile(runtimeCfgPath, []byte(runtimeCfg), 0o600); err != nil {
			return ctx, err
		}

		schedulerCmds = make(map[string]*exec.Cmd, len(replicaNames))
		for _, replica := range replicaNames {
			if err := startGSchedReplica(replica); err != nil {
				return ctx, err
			}
		}

		// Wait until both kube-scheduler and rebalancer Leases are held instead of sleeping blindly.
		r, err := cfg.NewClient()
		if err != nil {
			return ctx, err
		}
		err = wait.For(func(ctx context.Context) (bool, error) {
			for _, leaseName := range []string{"gsched-scheduler", "gsched-rebalancer"} {
				var lease coordinationv1.Lease
				if err := r.Resources().Get(ctx, leaseName, "kube-system", &lease); err != nil {
					return false, nil
				}
				if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
					return false, nil
				}
			}
			return true, nil
		}, wait.WithTimeout(20*time.Second), wait.WithInterval(300*time.Millisecond))
		if err != nil {
			return ctx, fmt.Errorf("waiting for gsched HA leases to be acquired: %w", err)
		}
		return ctx, nil
	}
}

func startGSchedReplica(replica string) error {
	localDir := filepath.Join(repoRoot, ".local")
	logPath := filepath.Join(localDir, replica+".log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	cmd := exec.Command(gschedBinPath,
		"--config="+runtimeCfgPath,
		"--secure-port=0",
		"--v=3",
	)
	cmd.Dir = repoRoot
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = append(os.Environ(),
		"POD_NAME="+replica,
		"GSCHED_LEASE_NAMESPACE=kube-system",
		"GSCHED_LEASE_NAME=gsched-rebalancer",
		"GSCHED_REBALANCE_ENABLED=true",
		"GSCHED_REBALANCE_INTERVAL=2s",
		"GSCHED_MIN_POD_AGE=0s",
		"GSCHED_COOLDOWN=0s",
	)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting %s: %w", replica, err)
	}
	schedulerCmds[replica] = cmd
	return nil
}

func stopGSched() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		for _, cmd := range schedulerCmds {
			if cmd != nil && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
		return ctx, nil
	}
}

func printKeepClusterHint() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		var pids []string
		for _, name := range replicaNames {
			if cmd := schedulerCmds[name]; cmd != nil && cmd.Process != nil {
				pids = append(pids, fmt.Sprintf("%d", cmd.Process.Pid))
			}
		}
		kubeconfigDst := filepath.Join(repoRoot, ".local", clusterName+".kubeconfig")
		fmt.Printf("\n==> KEEP_CLUSTER=1 set; leaving KWOK cluster %q and gsched replicas (PIDs %s) running.\n", clusterName, strings.Join(pids, ", "))
		fmt.Printf("    Play with:  export KUBECONFIG=%s\n", kubeconfigDst)
		fmt.Printf("                kubectl get pods -o wide\n")
		fmt.Printf("    Teardown:   kill %s && kwokctl delete cluster --name %s\n\n", strings.Join(pids, " "), clusterName)
		return ctx, nil
	}
}

func isNodeReady(n *v1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == v1.NodeReady && c.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}

func applyManifest(ctx context.Context, r k8s.Object, cfg *envconf.Config) error {
	return cfg.Client().Resources().Create(ctx, r)
}
