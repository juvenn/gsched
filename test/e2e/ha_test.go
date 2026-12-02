//go:build e2e

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"gsched/internal/kube"
)

func TestHALeaderElection(t *testing.T) {
	haFailover := features.New("Multi-Replica HA Leader Election, RBAC & Failover").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			// Verify the shipped HA RBAC manifest applies cleanly against the API server.
			rbacFile := filepath.Join(repoRoot, "manifests", "rbac", "gsched-rbac.yaml")
			if err := decoder.DecodeEachFile(ctx, os.DirFS(filepath.Dir(rbacFile)), filepath.Base(rbacFile),
				decoder.CreateHandler(cfg.Client().Resources()),
			); err != nil {
				t.Fatalf("applying manifests/rbac/gsched-rbac.yaml: %v", err)
			}
			return ctx
		}).
		Assess("only one replica holds the rebalancer Lease, both rebalancer and scheduler failover work, and scheduling survives", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			var rebalLeader, standby string
			var initialSchedHolder string

			err := wait.For(func(ctx context.Context) (bool, error) {
				var rebalLease, schedLease coordinationv1.Lease
				if err := r.Get(ctx, "gsched-rebalancer", "kube-system", &rebalLease); err != nil {
					return false, nil
				}
				if err := r.Get(ctx, "gsched-scheduler", "kube-system", &schedLease); err != nil {
					return false, nil
				}
				if rebalLease.Spec.HolderIdentity == nil || schedLease.Spec.HolderIdentity == nil || *schedLease.Spec.HolderIdentity == "" {
					return false, nil
				}
				initialSchedHolder = *schedLease.Spec.HolderIdentity
				holder := *rebalLease.Spec.HolderIdentity
				if strings.HasPrefix(holder, replicaNames[0]+"_") {
					rebalLeader, standby = replicaNames[0], replicaNames[1]
					return true, nil
				}
				if strings.HasPrefix(holder, replicaNames[1]+"_") {
					rebalLeader, standby = replicaNames[1], replicaNames[0]
					return true, nil
				}
				return false, nil
			}, wait.WithTimeout(15*time.Second), wait.WithInterval(300*time.Millisecond))
			if err != nil {
				t.Fatalf("expected one gsched replica to hold kube-system/gsched-rebalancer Lease: %v", err)
			}

			standbyLog, err := os.ReadFile(filepath.Join(repoRoot, ".local", standby+".log"))
			if err != nil {
				t.Fatalf("reading standby log: %v", err)
			}
			if strings.Contains(string(standbyLog), "Acquired GPU rebalancer leader lease") {
				t.Fatalf("standby %s should not have acquired leader lease while %s was active", standby, rebalLeader)
			}

			// Check before terminating whether rebalLeader also held gsched-scheduler so we avoid
			// racing against gsched-scheduler failover timing.
			rebalLeaderLog, err := os.ReadFile(filepath.Join(repoRoot, ".local", rebalLeader+".log"))
			if err != nil {
				t.Fatalf("reading rebalancer leader log: %v", err)
			}
			sameLeaderForBoth := strings.Contains(string(rebalLeaderLog), "successfully acquired lease kube-system/gsched-scheduler")

			// Terminate the active rebalancer leader. ReleaseOnCancel is best-effort (~2s when it
			// completes before kube-scheduler's os.Exit(0), worst-case ~15s Lease expiry).
			leaderCmd := schedulerCmds[rebalLeader]
			if leaderCmd == nil || leaderCmd.Process == nil {
				t.Fatalf("missing process handle for leader %s", rebalLeader)
			}
			if err := leaderCmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("sending SIGTERM to leader %s: %v", rebalLeader, err)
			}
			_, _ = leaderCmd.Process.Wait()
			schedulerCmds[rebalLeader] = nil

			// Verify standby acquires the rebalancer Lease.
			err = wait.For(func(ctx context.Context) (bool, error) {
				var lease coordinationv1.Lease
				if err := r.Get(ctx, "gsched-rebalancer", "kube-system", &lease); err != nil {
					return false, nil
				}
				return lease.Spec.HolderIdentity != nil && strings.HasPrefix(*lease.Spec.HolderIdentity, standby+"_"), nil
			}, wait.WithTimeout(25*time.Second), wait.WithInterval(300*time.Millisecond))
			if err != nil {
				t.Fatalf("expected standby %s to take over kube-system/gsched-rebalancer Lease after %s stopped: %v", standby, rebalLeader, err)
			}

			// Ensure kube-scheduler failover is also deterministically verified.
			if !sameLeaderForBoth {
				// gsched-scheduler was held by standby; restart rebalLeader, then terminate standby to force scheduler failover.
				if err := startGSchedReplica(rebalLeader); err != nil {
					t.Fatalf("restarting %s for scheduler failover check: %v", rebalLeader, err)
				}
				standbyCmd := schedulerCmds[standby]
				if standbyCmd == nil || standbyCmd.Process == nil {
					t.Fatalf("missing process handle for %s", standby)
				}
				if err := standbyCmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Fatalf("sending SIGTERM to scheduler leader %s: %v", standby, err)
				}
				_, _ = standbyCmd.Process.Wait()
				schedulerCmds[standby] = nil
			}

			err = wait.For(func(ctx context.Context) (bool, error) {
				var lease coordinationv1.Lease
				if err := r.Get(ctx, "gsched-scheduler", "kube-system", &lease); err != nil {
					return false, nil
				}
				return lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != "" && *lease.Spec.HolderIdentity != initialSchedHolder, nil
			}, wait.WithTimeout(25*time.Second), wait.WithInterval(300*time.Millisecond))
			if err != nil {
				t.Fatalf("expected gsched-scheduler Lease to fail over from %s: %v", initialSchedHolder, err)
			}

			// Verify GPU scheduling succeeds after failover.
			pod := makeGPUPod("failover-sched-test", "failover-sched-test", 1, map[string]string{
				kube.AnnotationMinVRAMGB:   "16",
				kube.AnnotationCostProfile: "cheapest",
			})
			if err := applyManifest(ctx, pod, cfg); err != nil {
				t.Fatalf("creating failover-sched-test pod: %v", err)
			}
			if _, err := waitForScheduledPods(ctx, r, "app=failover-sched-test", 1); err != nil {
				t.Fatalf("expected failover-sched-test to be scheduled after failover: %v", err)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources()
			if err := deleteIfExists(ctx, r, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "failover-sched-test", Namespace: "default"}}); err != nil {
				t.Fatalf("deleting failover-sched-test: %v", err)
			}
			if err := waitForNoPods(ctx, r, "app=failover-sched-test"); err != nil {
				t.Fatalf("waiting for failover-sched-test cleanup: %v", err)
			}
			// Restore 2-replica HA state so subsequent tests (e.g. TestRebalancing) also run under HA.
			for _, name := range replicaNames {
				if schedulerCmds[name] == nil {
					if err := startGSchedReplica(name); err != nil {
						t.Fatalf("restoring %s after failover test: %v", name, err)
					}
				}
			}
			return ctx
		}).
		Feature()

	testenv.Test(t, haFailover)
}
