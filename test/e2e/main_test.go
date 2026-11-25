//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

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
	testenv      env.Environment
	repoRoot     string
	schedulerCmd *exec.Cmd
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
		binPath := filepath.Join(repoRoot, "bin", "gsched")
		if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
			return ctx, err
		}
		build := exec.CommandContext(ctx, "go", "build", "-o", binPath, "./cmd/gsched")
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
		runtimeCfgPath := filepath.Join(localDir, clusterName+"-scheduler-config.yaml")
		runtimeCfg := string(baseCfg) + fmt.Sprintf("\nclientConnection:\n  kubeconfig: %s\n", kubeconfigDst)
		if err := os.WriteFile(runtimeCfgPath, []byte(runtimeCfg), 0o600); err != nil {
			return ctx, err
		}

		logPath := filepath.Join(localDir, clusterName+"-scheduler.log")
		logFile, err := os.Create(logPath)
		if err != nil {
			return ctx, err
		}

		cmd := exec.Command(binPath,
			"--config="+runtimeCfgPath,
			"--secure-port=0",
			"--v=3",
		)
		cmd.Dir = repoRoot
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		cmd.Env = append(os.Environ(),
			"GSCHED_REBALANCE_ENABLED=true",
			"GSCHED_REBALANCE_INTERVAL=2s",
			"GSCHED_MIN_POD_AGE=0s",
			"GSCHED_COOLDOWN=0s",
		)
		if err := cmd.Start(); err != nil {
			return ctx, fmt.Errorf("starting gsched: %w", err)
		}
		schedulerCmd = cmd
		time.Sleep(2 * time.Second)
		return ctx, nil
	}
}

func stopGSched() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		if schedulerCmd != nil && schedulerCmd.Process != nil {
			_ = schedulerCmd.Process.Kill()
			_, _ = schedulerCmd.Process.Wait()
		}
		return ctx, nil
	}
}

func printKeepClusterHint() env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		pid := 0
		if schedulerCmd != nil && schedulerCmd.Process != nil {
			pid = schedulerCmd.Process.Pid
		}
		kubeconfigDst := filepath.Join(repoRoot, ".local", clusterName+".kubeconfig")
		fmt.Printf("\n==> KEEP_CLUSTER=1 set; leaving KWOK cluster %q and gsched (PID %d) running.\n", clusterName, pid)
		fmt.Printf("    Play with:  export KUBECONFIG=%s\n", kubeconfigDst)
		fmt.Printf("                kubectl get pods -o wide\n")
		fmt.Printf("    Teardown:   kill %d && kwokctl delete cluster --name %s\n\n", pid, clusterName)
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
