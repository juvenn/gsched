# gsched — Audit Risks & Remediation Tracker

This document tracks the top risks identified during the code & E2E audit of Phase 1 + Phase 2, ranked by severity, along with their agreed remediation designs and verification plans. We will address them one by one.

---

## Status Overview

| # | Severity | Issue | Status |
| :---: | :--- | :--- | :--- |
| 1 | Critical | Multi-replica `gsched` runs duplicate rebalancers (not leader-gated) | [x] Done |
| 2 | High | Single-replica services suffer full downtime on eviction | [x] Done |
| 3 | High | Planner ignores Taints, NodeAffinity, and CPU/Memory/Pod limits (ping-pong risk) | [x] Done |
| 4 | Medium-High | Permanently stuck `Pending` or crash-looping Pod freezes rebalancing silently | [x] Done |
| 5 | Medium | Cooldown is in-memory and keyed by `ReplicaSet` (lost on restart / bypassed on rollout) | [x] Done |

---

## 1. Critical — Multi-Replica `gsched` Runs Duplicate Rebalancers

- **Where:** [cmd/gsched/main.go](../cmd/gsched/main.go) starts `rebalancer.StartFromEnv(...)` inside the plugin factory (`New`), which runs on every replica *before* `kube-scheduler` acquires leader election (and once per profile if multiple profiles enable `GPUScheduler`).
- **Impact:** In HA deployments (2–3 replicas), every replica runs its own planner with independent budgets and cooldowns, causing N× evictions (thundering herd).
- **Why E2E missed it:** [config/scheduler-config.yaml](../config/scheduler-config.yaml) sets `leaderElect: false` and E2E starts only 1 process.
- **Remediation Plan:**
  1. Guard startup with `sync.Once` per process so multiple scheduler profiles cannot spawn duplicate rebalancers.
  2. Add Lease-based leader election via `k8s.io/client-go/tools/leaderelection` (`coordination.k8s.io/v1` Lease):
     - `GSCHED_LEADER_ELECT` (default **`true`** so multi-replica deployments are safe by default)
     - `GSCHED_LEASE_NAMESPACE` (default `kube-system`), `GSCHED_LEASE_NAME` (default `gsched-rebalancer`)
     - Unique per-process identity `<POD_NAME or hostname>_<uuid>` to prevent collisions (e.g. `hostNetwork: true`)
     - Dedicated low-QPS `leaseClient` isolated from scheduler `Bind`/eviction traffic, plus `ctx.Err()` check inside the eviction loop and RBAC manifest ([manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml)).
  3. Only the Lease holder executes `runner.Run(ctx)`; losing the Lease cancels its context cleanly (note: upstream `kube-scheduler` calls `os.Exit(0)` on `SIGTERM`, so failover occurs after ~15s Lease expiry).
- **Verification:** Unit tests for `sync.Once`, unique identity, canceled-context eviction guard, and dedicated `leaseClient` failover + 2-replica E2E Scenario 7 verifying Lease exclusivity, failover, and continued GPU scheduling after leader termination.

---

## 2. High — Single-Replica Services Suffer Full Downtime on Eviction

- **Where:** [pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go) (`isReplicaSetFullyReady`) allows `spec.replicas == 1`.
- **Impact:** Eviction deletes the lone Pod before the ReplicaSet creates a replacement (no surge). Without a PDB, a single-replica LLM service is completely offline during multi-minute weight cold-starts.
- **Why E2E missed it:** Scenario 6 uses 5 replicas and KWOK pods become Ready instantly.
- **Remediation Plan:**
  1. Hardcode `minReplicasForEviction = 2` in [pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go) (no extra env knob needed; services that require zero-downtime rebalancing should run >= 2 replicas).
  2. Require `desired >= minReplicasForEviction && rs.Status.ReadyReplicas >= desired` in `isReplicaSetFullyReady`.
- **Verification:** Unit tests for `replicas: 1` vs `replicas: 2`, plus E2E assertion in Scenario 6 that a 1-replica spillover Deployment (`solo-spillover`) is **not** evicted.

---

## 3. High — Planner Ignores Taints, NodeAffinity, and CPU/Memory/Pod Limits

- **Where:** [pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go) only runs `plugin.MatchNode` and `plugin.ScoreNodes`.
- **Impact:** The planner may evict a Pod targeting a cheaper node that the real scheduler rejects due to untolerated taints, `nodeSelector`/`nodeAffinity`, or insufficient CPU/memory/pod capacity—causing eviction ping-pong or `Pending` Pods.
- **Why E2E missed it:** KWOK nodes have no taints, oversized CPU/RAM, and workloads set no affinity.
- **Remediation Plan:** Run real upstream `kube-scheduler` Filter plugins against a private scratch `cache.NewSnapshot` ([pkg/rebalancer/simulator.go](../pkg/rebalancer/simulator.go)) using `runtime.NewFramework` + `plugins.NewInTreeRegistry()` + `GPUScheduler`:
  1. **Filters evaluated:** `NodeUnschedulable`, `NodeName`, `TaintToleration`, `NodeAffinity` (incl. `nodeSelector`), `NodeResourcesFit` (CPU/Memory/Pods/GPUs), `NodePorts`, `InterPodAffinity`, `PodTopologySpread`, and `GPUScheduler`.
  2. **Multi-eviction reservation:** Reserve selected candidates directly on the scratch snapshot (`targetNI.AddPod`) and re-verify `canFitOnNode` for subsequent candidates in the same cycle.
- **Verification:** Unit tests for taints/tolerations, `nodeSelector`/`nodeAffinity`, memory exhaustion, and `PodTopologySpread` (`maxSkew: 1`) + E2E test in [test/e2e/rebalancing_test.go](../test/e2e/rebalancing_test.go) with a tainted cheaper Spot node (`dedicated=batch:NoSchedule`) verifying no eviction/ping-pong.

---

## 4. Medium-High — Stuck `Pending` or Crash-Looping Pod Freezes Rebalancing Silently

- **Where:** [pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go) pauses the entire cycle if *any* `gsched` GPU Pod is `Pending`, and counts *any* unready Pod against `inFlightUnready` (which zeroes out `budget == 1` in `< 50`-pod clusters). Only logged at `V(3)`.
- **Impact:** A single typo (e.g. `min-vram-gb: 160`) or crash-looping Pod silently disables cost rebalancing across the entire cluster indefinitely.
- **Why E2E missed it:** [test/e2e/gsched_test.go](../test/e2e/gsched_test.go) manually deletes `impossible-vram` before Scenario 6.
- **Remediation Plan:**
  1. Add `GSCHED_PENDING_GRACE_PERIOD` (default `10m`): only pause the cycle for *freshly* `Pending` GPU Pods (`age < PendingGracePeriod`).
  2. Exclude chronically failing Pods (`CrashLoopBackOff` / `ImagePullBackOff` or older than `PendingGracePeriod`) from `inFlightUnready`.
  3. Log paused / budget-exhausted cycles at default verbosity (`klog.InfoS`) with the blocking Pod name and reason.
- **Verification:** Unit tests for fresh vs. stale `Pending` Pods and `CrashLoopBackOff` Pods + E2E test confirming rebalancing works while a stale unschedulable Pod exists.

---

## 5. Medium — In-Memory, ReplicaSet-Keyed Cooldown

- **Where:** [pkg/rebalancer/runner.go](../pkg/rebalancer/runner.go) (`lastEvicted map[string]time.Time`) and [pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go).
- **Impact:**
  - Restarts / leader failovers wipe cooldown state.
  - Deployment rollouts create a new `ReplicaSet`, bypassing cooldown.
  - Map entries are never pruned (unbounded growth over time).
- **Why E2E missed it:** E2E sets `GSCHED_COOLDOWN=0s`, `GSCHED_MIN_POD_AGE=0s`, and never restarts `gsched`.
- **Remediation Plan:**
  - Aligned with the project's core principle (**steady progress and zero end-user impact over fast convergence**), replace the per-ReplicaSet in-memory map with a single **cluster-wide `lastRebalanced` timestamp** persisted in etcd via a dedicated `ConfigMap` (`<GSCHED_LEASE_NAMESPACE>/<GSCHED_LEASE_NAME>-state`, default `kube-system/gsched-rebalancer-state`):
    1. Remove `lastEvicted` from `Plan()` and key per-cycle wave deduplication by owning `Deployment` (from `ReplicaSet.OwnerReferences`, falling back to `ReplicaSet`).
    2. Before planning (when `Cooldown > 0`), `GET` the state `ConfigMap` and **fail closed** on any error other than `NotFound` (never evict when apiserver/etcd or RBAC is unhealthy).
    3. After a successful live eviction wave (excluding dry-run and PDB `429`), update `lastRebalanced` in memory and `Patch`/`Create` the state `ConfigMap`.
    4. Grant least-privilege `configmaps` (`create`, `get`/`patch` on `gsched-rebalancer-state`) in the `kube-system` `Role` ([manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml)) — zero write permissions in user namespaces and zero new Informers.
- **Verification:** Unit tests for restart/failover persistence across `Runner` instances, fail-closed `GET` error handling, dry-run/PDB `429` non-update, and per-cycle Deployment dedup + live E2E assertions for `kube-system/gsched-rebalancer-state` and `PodDisruptionBudget` (`429`) against KWOK's apiserver.

---

## Additional E2E Hygiene Backlog

- [x] **Independent E2E scenarios:** Split monolithic `test/e2e/gsched_test.go` into independent functional suites (`scheduling_test.go`, `rebalancing_test.go`, `ha_test.go`) with per-feature `Teardown` cleanup.
- [x] **Live PDB E2E test:** Verify a `PodDisruptionBudget` (`minAvailable: 100%`) actually blocks eviction with `429` against KWOK's apiserver.
- [ ] **Stronger Scenario 5 assertion:** Taint GPU nodes in a dedicated test or assert non-GPU placement behavior explicitly.
- [ ] **Startup RBAC / Lease acquisition warning:** Log a clear warning (or `SelfSubjectAccessReview` check) if a replica cannot acquire/observe the `gsched-rebalancer` Lease due to missing RBAC.
