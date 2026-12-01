# gsched — Cost & Defragmentation Rebalancer

Initial scheduling only runs when a Pod is unbound (`spec.nodeName == ""`). In a dynamic cluster, placement drifts away from optimal over time:

- **Spillover lock-in:** A replica spills onto an expensive On-Demand node when Spot is full and stays there permanently even after Spot capacity returns.
- **Fragmentation lock-in:** A 1-GPU Pod lands on an 8-GPU `NVSwitch` host during a burst and remains parked there after `PCIe` capacity frees up, blocking 8-GPU Tensor Parallel workloads.
- **Pricing & capacity shifts:** Spot prices drop or Reserved capacity opens up after another team scales down.

`gsched` includes an **opt-in embedded Rebalancer** (`GSCHED_REBALANCE_ENABLED=true`) that safely evicts suboptimal Pods via the Kubernetes Eviction API so their ReplicaSet recreates them and `gsched` places them onto the better node.

---

## 1. Core Principle

> **Steady progress and zero impact on live end-user traffic take strict priority over fast or absolute balance.**

Slow convergence is intentional. The rebalancer favors calm, bounded, cluster-wide waves and **fails closed** whenever control-plane state cannot be verified, rather than aggressively chasing immediate perfection.

---

## 2. How Rebalancing Works

```text
[Periodic timer fires (default: every 10m ±10% jitter) on the Lease holder]
       │
       ▼
1. Check cluster-wide cooldown from etcd (kube-system/gsched-rebalancer-state)
   └─ On GET error (other than NotFound): fail closed, log error, skip cycle
       │
       ▼
2. Evaluate cluster snapshot (Nodes, Pods, ReplicaSets, Namespaces)
   • Pause if any fresh Pending GPU pod exists (< PendingGracePeriod)
   • Compute cluster disruption budget (4% of GPU pods, min 1, minus in-flight unready)
   • Simulate full kube-scheduler Filters + GPUScheduler scoring
   • Select top savings/defrag candidates (max 1 per Deployment, reserving target capacity)
       │
       ▼
3. Evict selected Pods via policy/v1 Eviction API (or log only in DryRun)
   • kube-apiserver atomically enforces PodDisruptionBudget (429 defers safely)
   • ReplicaSet recreates replacement Pod → gsched binds it to the better node
       │
       ▼
4. On ≥1 live eviction: persist lastRebalanced timestamp to etcd ConfigMap
```

---

## 3. Safety Guardrails

| Guardrail | Behavior | Why It Matters |
| :--- | :--- | :--- |
| **Calm periodic loop** | Runs on a jittered interval (`GSCHED_REBALANCE_INTERVAL`, default `10m`, ±10% jitter). | Ignores transient rollout gaps and naturally retries PDB deferrals without thrashing. |
| **Time-bounded Pending gate** | Pauses the cycle if any `gsched` GPU Pod has been `Pending` for less than `GSCHED_PENDING_GRACE_PERIOD` (default `10m`). Chronically stuck or `CrashLoopBackOff`/`ImagePullBackOff` Pods are ignored. | Avoids stealing slots during active rollouts/scale-ups without letting a single broken Pod freeze cluster rebalancing indefinitely. |
| **Multi-replica & Ready only** | Only evicts Pods owned by a `ReplicaSet` with **`spec.replicas >= 2`** and `readyReplicas >= replicas`. Skips standalone Pods, single-replica services, `hostPath`, and generic `ephemeral` volumes. | Eviction has no surge; single-replica services would suffer full downtime, node-local `hostPath` contents cannot be verified across nodes, and generic `ephemeral` volumes require fresh dynamic PVC provisioning for replacement Pods. |
| **Full Filter, Storage & Score simulation** | Evaluates real `kube-scheduler` Filter + Storage + Score plugins (`TaintToleration`, `NodeAffinity`/`nodeSelector`, `NodeResourcesFit`, `NodeResourcesBalancedAllocation`, `NodePorts`, `InterPodAffinity`, `PodTopologySpread`, `ImageLocality`, `VolumeBinding`, `VolumeRestrictions`, `VolumeZone`, `NodeVolumeLimits`, and `GPUScheduler` with its configured weight) against a scratch snapshot, reserving capacity and re-verifying combined scores across candidates. | Prevents eviction ping-pong when default scorers (e.g., `PreferNoSchedule` taints, soft `NodeAffinity`, `ScheduleAnyway` spread, or `LeastAllocated`) or storage constraints would cause the replacement Pod to return to its original node. |
| **Minimum improvement threshold** | Evicts only when the target node scores strictly higher **and** either: (a) saves `>= GSCHED_MIN_SAVINGS_PERCENT` (default `20%`) per GPU-hr, or (b) moves a 1-GPU Pod off `nvlink`/`nvswitch` onto `pcie` at `<=` current cost. | Prevents churning Pods for trivial savings or oscillating between equal nodes. |
| **Cluster-scaled disruption budget** | `budget = max(1, floor(totalGPUPods * maxEvictionsPercent / 100))` (default `4%`), minus currently terminating/unready GPU Pods (`< PendingGracePeriod`), at most 1 eviction per Deployment per wave. | Caps concurrent GPU cold-starts across the fleet. |
| **Cluster-wide etcd cooldown** | After any live eviction wave, persists `lastRebalanced` in `kube-system/gsched-rebalancer-state` (`ConfigMap`) and skips subsequent cycles for `GSCHED_COOLDOWN` (default `15m`). **Fails closed** if the `ConfigMap` `GET` fails. | Survives restarts, upgrades, HA failovers, and Deployment rollouts with zero write RBAC in user namespaces. |
| **PDB enforcement & opt-out** | Always uses `policy/v1` Eviction (never raw `DELETE`); `429 TooManyRequests` defers without bumping cooldown. Pods with `gsched.io/rebalance: "false"` are always skipped. | Guarantees application availability budgets are respected and lets teams pin sensitive or canary workloads. |
| **Minimum Pod age & Dry-run** | Skips Pods younger than `GSCHED_MIN_POD_AGE` (default `5m`). Supports `GSCHED_DRY_RUN=true` and emits `RebalanceEvicted` / `RebalanceDryRun` Events. | Prevents rapid churn and allows safe observation before enabling live evictions. |

---

## 4. Configuration Reference

Configure the embedded rebalancer via environment variables on the `gsched` Deployment:

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `GSCHED_REBALANCE_ENABLED` | `false` | Opt-in toggle for the embedded rebalancer. |
| `GSCHED_SCHEDULER_NAME` | `gsched` | Only Pods targeting this `schedulerName` are managed. |
| `GSCHED_REBALANCE_INTERVAL` | `10m` | Base interval between rebalance evaluations (±10% jitter). |
| `GSCHED_MIN_SAVINGS_PERCENT` | `20` | Minimum per-GPU hourly cost reduction (%) required for cost-savings eviction. |
| `GSCHED_MIN_POD_AGE` | `5m` | Minimum running age before a Pod is eligible for eviction. |
| `GSCHED_MAX_EVICTIONS_PERCENT` | `4` | Max percentage of cluster GPU Pods evicted per wave (min `1`), minus in-flight unready Pods. |
| `GSCHED_COOLDOWN` | `15m` | Cluster-wide pause after any live eviction wave (persisted in etcd). |
| `GSCHED_PENDING_GRACE_PERIOD` | `10m` | Age window during which `Pending` / unready GPU Pods pause or count against the disruption budget. |
| `GSCHED_DEFRAGMENT_SINGLE_GPU` | `true` | Allow evicting 1-GPU Pods stranded on `nvlink`/`nvswitch` onto `pcie` at `<=` cost. |
| `GSCHED_DRY_RUN` | `false` | Log and emit `RebalanceDryRun` Events without calling the Eviction API. |
| `GSCHED_LEADER_ELECT` | `true` | Gate rebalancing behind a `coordination.k8s.io/v1` Lease (required for HA). |
| `GSCHED_LEASE_NAMESPACE` | `kube-system` | Namespace for the rebalancer Lease and state `ConfigMap`. |
| `GSCHED_LEASE_NAME` | `gsched-rebalancer` | Lease name; state `ConfigMap` is named `<GSCHED_LEASE_NAME>-state`. |
| `POD_NAME` | *(hostname)* | Downward API Pod name used as the base for the unique Lease holder identity. |

### RBAC & Observability

- **RBAC:** Apply [manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml). Write permissions are minimal: `pods/eviction` (`create`), `events` (`create`/`patch`/`update`), and namespace-scoped `kube-system` access to the leader-election Leases and `gsched-rebalancer-state` `ConfigMap` (zero write permissions on user Deployments/ReplicaSets).
- **Observability:**
  - `kubectl describe pod <name>` shows `RebalanceEvicted` or `RebalanceDryRun` Events with source node, target node, reason, and estimated `$/hr` savings.
  - `kubectl -n kube-system get cm gsched-rebalancer-state -o yaml` shows the persisted `lastRebalanced` timestamp.
  - Fail-closed errors (apiserver/RBAC failures) are logged at `Error` level (`GPU rebalance cycle failed`).
