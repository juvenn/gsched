# gsched — Cost & Defragmentation Rebalancer

Initial scheduling only runs when a Pod is unbound (`spec.nodeName == ""`). In a dynamic cluster, placement drifts away from optimal over time:

- **Spillover lock-in:** A replica spills onto an expensive On-Demand node when Spot is full and stays there permanently even after Spot capacity returns.
- **Fragmentation lock-in:** A 1-GPU Pod lands on an 8-GPU `NVSwitch` host during a burst and remains parked there after `PCIe` capacity frees up, blocking 8-GPU Tensor Parallel workloads.
- **Pricing & capacity shifts:** Spot prices drop or Reserved capacity opens up after another team scales down.

`gsched` includes an **opt-in embedded Rebalancer** (`GSCHED_REBALANCE_ENABLED=true`) that selects **one** high-value move at a time, persists operation intent before evicting via the Kubernetes Eviction API, observes workload recovery, and then enters cooldown.

---

## 1. Core Principle & Safety Contract

> **Steady, observed progress and bounded disruption take strict priority over fast or absolute balance.**

- The placement simulator **predicts** a beneficial placement against a point-in-time snapshot; it does **not** reserve destination capacity in the live scheduler.
- The controller **bounds disruption** to at most **one outstanding rebalance operation cluster-wide**, **verifies observed workload recovery**, and **fails closed** whenever control-plane state cannot be read or updated safely.

---

## 2. How Rebalancing Works

```text
[Periodic timer fires (default: every 10m ±10% jitter) on the Lease holder]
       │
       ▼
1. Load state.json from etcd ConfigMap (kube-system/gsched-rebalancer-state)
   └─ On GET error (other than NotFound): fail closed, log error, skip cycle
       │
       ├── If an active operation exists (Prepared or WaitingRecovery):
       │   • Reconcile against live cluster snapshot (no new evictions proposed)
       │   • Prepared + original Pod still running -> clear Active (no cooldown)
       │   • Prepared + original Pod terminating/gone -> advance to WaitingRecovery
       │   • WaitingRecovery + workload recovered (original Pod gone, controller
       │     ObservedGeneration caught up, Ready/Available replicas met, and live
       │     Ready workload Pods >= DesiredReplicas) -> clear Active, set cooldown
       │   • Recovery timeout or workload mutated/deleted -> discard Active, set cooldown
       │
       └── If idle (no active operation):
           2. Check NextEligibleAt cooldown (skip if still active)
           3. Evaluate cluster snapshot (Nodes, Pods, Deployments, ReplicaSets, storage)
              • Pause if any fresh Pending GPU pod exists (< PendingGracePeriod)
              • Simulate full kube-scheduler Filters + Storage + Score plugins
              • Select the single highest-value candidate (savings -> defrag -> pod key)
           4. Persist Active operation in phase Prepared (ResourceVersion-checked)
           5. Evict via policy/v1 Eviction API with Pod UID precondition
              • 429 PDB / 404 / 409 UID mismatch -> clear Active (no cooldown)
           6. Transition Active operation to WaitingRecovery
```

---

## 3. Safety Guardrails

| Guardrail | Behavior | Why It Matters |
| :--- | :--- | :--- |
| **One outstanding operation** | Evaluates eligible candidates, picks **one** move, waits for observed recovery, and re-evaluates actual cluster state before picking the next move. | Eliminates speculative multi-move wave reservations and bounds concurrent disruption across the fleet. |
| **Pre-eviction state persistence** | Persists operation intent (`Prepared`) with Pod/workload UID, generation, desired replicas, and deadline in `kube-system/gsched-rebalancer-state` (`state.json`) via `ResourceVersion`-checked updates **before** calling `Evict`. | Makes crashes and leader failovers between eviction and status recording recoverable without blindly retrying eviction. |
| **Observed workload recovery** | Tracks `WaitingRecovery` until the original Pod UID is gone/terminal, controller `ObservedGeneration >= WorkloadGeneration`, Deployment/ReplicaSet readiness & availability meet `DesiredReplicas`, **and** live `PodReady=True` workload Pods meet `DesiredReplicas`. | Distinguishes scheduling feasibility from actual PVC detach/attach/mount and LLM weight cold-start completion, and prevents false positives from stale controller status. |
| **Configurable recovery deadline** | Bounds `WaitingRecovery` by `GSCHED_RECOVERY_TIMEOUT` (default `15m`) or per-Pod `gsched.io/recovery-timeout`. On timeout (or if the target workload is deleted/updated mid-operation), emits a `Warning` event (`RebalanceRecoveryTimeout`), discards the active operation, and applies cooldown. | Supports long PVC-backed inference cold starts without leaving the rebalancer permanently stuck if one workload fails. |
| **Calm periodic loop & cooldown** | Runs on a jittered interval (`GSCHED_REBALANCE_INTERVAL`, default `10m`, ±10% jitter). After recovery (or discard), sets `NextEligibleAt = now + GSCHED_COOLDOWN` (default `15m`) in etcd. | Survives restarts, upgrades, and HA failovers with zero write RBAC in user namespaces. |
| **Time-bounded Pending gate** | Pauses candidate selection if any `gsched` GPU Pod has been `Pending` for less than `GSCHED_PENDING_GRACE_PERIOD` (default `10m`). Chronically stuck or `CrashLoopBackOff`/`ImagePullBackOff` Pods are ignored. | Avoids stealing slots during active rollouts/scale-ups without letting a single broken Pod freeze cluster rebalancing indefinitely. |
| **Multi-replica, Ready & storage-safe only** | Only evicts Pods owned by a `ReplicaSet` with **`spec.replicas >= 2`** and `readyReplicas >= replicas`. Skips standalone Pods, single-replica services, `hostPath`, generic `ephemeral` volumes, and `ReadWriteOnce` PVCs shared by multiple active Pods. | Eviction has no surge; single-replica services would suffer full downtime, node-local `hostPath`/generic `ephemeral` volumes cannot be verified across nodes, and moving one replica off a shared RWO PVC causes Multi-Attach failures. |
| **Full Filter, Storage & Score simulation** | Evaluates real `kube-scheduler` Filter + Storage + Score plugins (`TaintToleration`, `NodeAffinity`/`nodeSelector`, `NodeResourcesFit`, `NodeResourcesBalancedAllocation`, `NodePorts`, `InterPodAffinity`, `PodTopologySpread`, `ImageLocality`, `VolumeBinding`, `VolumeRestrictions`, `VolumeZone`, `NodeVolumeLimits`, and `GPUScheduler` with its configured profile weight) against a point-in-time snapshot with the candidate Pod removed. | Reduces eviction ping-pong when default scorers or storage/topology constraints would cause the replacement Pod to return to its original node. |
| **Minimum improvement threshold** | Evicts only when the target node scores strictly higher **and** either: (a) saves `>= GSCHED_MIN_SAVINGS_PERCENT` (default `20%`) per GPU-hr, or (b) moves a 1-GPU Pod off `nvlink`/`nvswitch` onto `pcie` at `<=` current cost. | Prevents churning Pods for trivial savings or oscillating between equal nodes. |
| **PDB enforcement, UID precondition & opt-out** | Always uses `policy/v1` Eviction with `DeleteOptions.Preconditions.UID` (never raw `DELETE`); `429 TooManyRequests` clears `Active` without bumping cooldown. Pods with `gsched.io/rebalance: "false"` are always skipped. | Respects application disruption budgets, prevents retries from evicting a different Pod reusing the same name, and lets teams opt out sensitive workloads. |
| **Minimum Pod age & Dry-run** | Skips Pods younger than `GSCHED_MIN_POD_AGE` (default `5m`). Supports `GSCHED_DRY_RUN=true` and emits `RebalanceDryRun` Events without writing state or calling `Evict`. | Prevents rapid churn and allows safe observation before enabling live evictions. |

---

## 4. Configuration Reference

Configure the embedded rebalancer via environment variables on the `gsched` Deployment:

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `GSCHED_REBALANCE_ENABLED` | `false` | Opt-in toggle for the embedded rebalancer. |
| `GSCHED_SCHEDULER_NAME` | `gsched` | Only Pods targeting this `schedulerName` are managed (must match a profile in `--config` when provided). |
| `GSCHED_REBALANCE_INTERVAL` | `10m` | Base interval between rebalance evaluations (±10% jitter). |
| `GSCHED_MIN_SAVINGS_PERCENT` | `20` | Minimum per-GPU hourly cost reduction (%) required for cost-savings eviction. |
| `GSCHED_MIN_POD_AGE` | `5m` | Minimum running age before a Pod is eligible for eviction. |
| `GSCHED_COOLDOWN` | `15m` | Cluster-wide pause after an operation recovers or is discarded (persisted in etcd). |
| `GSCHED_RECOVERY_TIMEOUT` | `15m` | Default deadline to observe workload recovery after eviction (overridable per Pod via `gsched.io/recovery-timeout`). |
| `GSCHED_PENDING_GRACE_PERIOD` | `10m` | Age window during which fresh `Pending` GPU Pods pause new rebalance selections. |
| `GSCHED_DEFRAGMENT_SINGLE_GPU` | `true` | Allow evicting 1-GPU Pods stranded on `nvlink`/`nvswitch` onto `pcie` at `<=` cost. |
| `GSCHED_DRY_RUN` | `false` | Log and emit `RebalanceDryRun` Events without persisting state or calling the Eviction API. |
| `GSCHED_LEADER_ELECT` | `true` | Gate rebalancing behind a `coordination.k8s.io/v1` Lease (required for HA). |
| `GSCHED_LEASE_NAMESPACE` | `kube-system` | Namespace for the rebalancer Lease and state `ConfigMap`. |
| `GSCHED_LEASE_NAME` | `gsched-rebalancer` | Lease name; state `ConfigMap` is named `<GSCHED_LEASE_NAME>-state`. |
| `POD_NAME` | *(hostname)* | Downward API Pod name used as the base for the unique Lease holder identity. |

### RBAC & Observability

- **RBAC:** Apply [manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml). Write permissions are minimal: `pods/eviction` (`create`), `events` (`create`/`patch`/`update`), and namespace-scoped `kube-system` access to the leader-election Leases and `gsched-rebalancer-state` `ConfigMap` (`get`/`patch`/`update`, plus `create` in `kube-system`), with zero write permissions on user Deployments/ReplicaSets.
- **Observability:**
  - `kubectl describe pod <name>` shows `RebalanceEvicted` or `RebalanceDryRun` Events with source node, expected target node, reason, and estimated `$/hr` savings.
  - `kubectl describe deploy <name>` shows `RebalanceRecovered` or `RebalanceRecoveryTimeout` Events.
  - `kubectl -n kube-system get cm gsched-rebalancer-state -o yaml` shows `state.json` (active operation phase, deadline, and `nextEligibleAt`).
  - Fail-closed errors (apiserver/RBAC/conflict failures) are logged at `Error` level (`GPU rebalance cycle failed`).
