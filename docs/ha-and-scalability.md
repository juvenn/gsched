# gsched — High Availability & Scalability Guide

This document sets clear operational expectations for running `gsched` (the `GPUScheduler` plugin + embedded cost/defragmentation rebalancer) in production Kubernetes clusters: how to deploy it for high availability, what cluster sizes a single active instance supports, where bottlenecks appear as you scale, and when to evolve the topology.

---

## 1. Executive Summary

| Dimension | Expectation |
| :--- | :--- |
| **Deployment Model** | **Active-Passive** (2–3 replicas with leader election). Never run Active-Active. |
| **Recommended Sweet Spot** | Up to **1,000–2,000 GPU nodes** (~5,000–10,000 GPU pods) in the embedded single-binary mode. |
| **Failover Time (RTO)** | **~15–20 seconds** with warm standby replicas (vs. 30–60s+ cold-start cache sync for 1 replica). |
| **Horizontal Scaling** | Adding replicas improves **availability**, **not** scheduling or rebalancing throughput. |
| **Beyond ~2,000 GPU Nodes** | Remains Active-Passive, but split the rebalancer into a separate Deployment and apply the optimizations in [Section 5](#5-evolution-path-beyond-2000-gpu-nodes). |

---

## 2. High Availability Architecture

### Why Active-Passive (Not Active-Active)?

Both components in `gsched` make cluster-wide placement decisions against an in-memory Informer cache and **must have exactly one active writer at a time**:

1. **Scheduler Plugin (`GPUScheduler`):** Running two active schedulers against the same Pods causes race conditions where both pick the same free GPU slot, leading to bind conflicts, failed admission, and wasted scheduling cycles. Upstream `kube-scheduler` is designed strictly for Active-Passive leader election.
2. **Embedded Rebalancer (`pkg/rebalancer`):** Computes a cluster-wide disruption budget (`GSCHED_MAX_EVICTIONS_PERCENT`, default `4%`), virtual GPU slot reservations, and per-workload cooldowns. Two active rebalancers would independently compute full budgets and evict $N\times$ Pods simultaneously (thundering herd).

### How Leader Election Works

`gsched` runs as a single binary containing both `kube-scheduler` and the embedded rebalancer:

- **Scheduler Leader Election:** Controlled by `KubeSchedulerConfiguration.leaderElection.leaderElect: true` (standard `coordination.k8s.io/v1` Lease, e.g. `gsched-scheduler`).
- **Rebalancer Leader Election:** Enabled by default (`GSCHED_LEADER_ELECT=true`), using a dedicated `coordination.k8s.io/v1` Lease (`kube-system/gsched-rebalancer`), a dedicated low-QPS API client (isolated from scheduler `Bind` and eviction traffic), a per-process unique identity (`<POD_NAME or hostname>_<uuid>`), and a `sync.Once` guard per process.

> **Status:** Rebalancer Lease leader election is implemented and verified in multi-replica E2E tests (Scenario 7 in [test/e2e/gsched_test.go](../test/e2e/gsched_test.go)). On `SIGTERM`, Lease release is best-effort: failover typically completes in **~2s** when `ReleaseOnCancel` finishes before `kube-scheduler` calls `os.Exit(0)`, and **~15s** worst case (full Lease expiry).

> **RBAC Requirement:** Kubernetes' built-in `system:kube-scheduler` ClusterRole only grants access to the `kube-scheduler` Lease and does not grant `pods/eviction` or volume-binding permissions. Apply [manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml) (which binds `system:kube-scheduler`, `system:volume-scheduler`, `extension-apiserver-authentication-reader`, plus the `gsched-scheduler`/`gsched-rebalancer` Leases and `pods/eviction`).

> **Operational Note:** Because the scheduler and rebalancer hold separate Leases, the scheduler leader may reside on Replica A while the rebalancer leader resides on Replica B. This is safe and intentional—both replicas maintain full, warm Informer caches, and keeping the Leases decoupled allows the rebalancer to be extracted into a standalone Deployment later without changing its election model.

### Failover Behavior

- **With 1 replica (Dev / Test only):** Any crash, OOMKill, or control-plane node drain halts scheduling for all `schedulerName: gsched` Pods until a replacement Pod is scheduled, starts, and finishes a full List/Watch sync.
- **With 2–3 replicas (Production):** Standby replicas already maintain synced Informer caches. If the leader terminates or loses network connectivity, a standby acquires the Lease within `leaseDuration` (~15s) and immediately resumes scheduling and rebalancing.

### Recommended Production Deployment Settings

- **Replicas:** `2` (minimum for HA) or `3` (recommended for zero-downtime maintenance).
- **Spread:** `podAntiAffinity` across control-plane nodes / availability zones.
- **Disruption Protection:** `PodDisruptionBudget` with `minAvailable: 1`.
- **Leader Election:** Set `leaderElection.leaderElect: true` in [config/scheduler-config.yaml](../config/scheduler-config.yaml) (which already pins `resourceNamespace: kube-system` and `resourceName: gsched-scheduler` so it never collides with the default `kube-scheduler` Lease). Rebalancer leader election (`GSCHED_LEADER_ELECT`) is **enabled by default**; inject `POD_NAME` via the Downward API (set `GSCHED_LEADER_ELECT=false` only for single-process local dev).
- **RBAC:** Apply [manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml) and run the Deployment with `serviceAccountName: gsched`.
- **Safe Rollout of Rebalancer:** Start with `GSCHED_DRY_RUN=true` in new clusters to observe planned evictions via Kubernetes Events (`RebalanceDryRun`) before enabling live evictions.

---

## 3. Scalability Envelope & Sizing Guide

Because GPU inference workloads are denser and lower-churn than stateless CPU workloads (typically 1–8 GPUs per Pod, 8 GPUs per node, and multi-minute model load times), a single active `gsched` leader comfortably covers most production GPU fleets.

### Supported Cluster Tiers (Single Active Leader)

| Tier | Cluster Size | Scheduler (`GPUScheduler`) | Embedded Rebalancer (`5m` cycle) | Recommended `gsched` Resources (per replica) |
| :--- | :--- | :--- | :--- | :--- |
| **Small / Medium** | Up to **500 nodes**<br>(~2,000 GPU pods / 20k total pods) | Sub-millisecond plugin overhead; ~100+ pods/sec | `< 20 ms` per cycle; negligible GC impact | `250m–500m` CPU<br>`512 MiB–1 GiB` RAM |
| **Large (Sweet Spot)** | **500 – 2,000 GPU nodes**<br>(~2,000–10,000 GPU pods / 50k total pods) | Comfortable (~50–100 pods/sec; GPU pod churn is typically far lower) | `~100–500 ms` per cycle; modest transient allocations | `1–2` vCPU<br>`2–4 GiB` RAM |
| **Very Large (Limit)** | **2,000 – 5,000 nodes**<br>(10,000–20,000+ GPU pods / 150k total pods) | Approaching upstream `kube-scheduler` single-cluster ceiling; plugin hotspots visible | Multi-second CPU/GC spikes per cycle; API QPS & burst risks | `2–4` vCPU<br>`4–8 GiB` RAM<br>*(See Section 5 to split)* |

> **Memory Note:** Informer caches (Pods, Nodes, ReplicaSets) dominate memory usage and are held by **every** replica (active and standby). Size memory based on **total cluster Pods** (including CPU pods), not just GPU pods.

---

## 4. Known Bottlenecks & Risks at Scale

As clusters grow past ~1,000–2,000 GPU nodes or ~50,000+ total pods, the following concrete bottlenecks in the current implementation become relevant:

### Scheduler Plugin ([pkg/plugin/gpuscheduler.go](../pkg/plugin/gpuscheduler.go))

1. **Per-Cycle Node Label Parsing:** `api.ParseNodeGPUInfo(node)` parses node labels/floats in both `Filter` and `Score` for every evaluated node on every Pod scheduling cycle. At 5,000 nodes and high scheduling throughput, this creates avoidable CPU and allocation overhead.
2. **`CycleState` Mutex Contention:** `kube-scheduler` runs `Score` concurrently across `parallelism` (default 16) goroutines. All 16 goroutines contend on a single mutex (`cycleState.mu`) to record per-node metrics before `NormalizeScore`.
3. **Informer Cache Memory:** Watching all cluster Pods, Nodes, and ReplicaSets scales linearly with total object count (typically 2–6 GiB at 5,000 nodes / 150k pods).

### Embedded Rebalancer ([pkg/rebalancer/planner.go](../pkg/rebalancer/planner.go) & [pkg/rebalancer/runner.go](../pkg/rebalancer/runner.go))

1. **Quadratic Evaluation Complexity ($O(P_{\text{gpu}} \cdot N_{\text{gpu}} \log N_{\text{gpu}})$):** `bestTargetForPod` builds `scoreInputs`, scores all eligible GPU nodes, and sorts them **once per eligible GPU Pod**, even when dozens of replicas of the same Deployment share identical GPU requirements and sit on identical node types. At 20,000 GPU pods × 5,000 GPU nodes, a single cycle performs ~$10^8$ operations and allocates hundreds of MB of short-lived objects.
2. **Shared Process GC & CPU Contention:** Because the rebalancer shares a Go runtime with `kube-scheduler`, multi-second allocation-heavy rebalance cycles can induce Go GC pauses that increase scheduling tail latency.
3. **Shared `ClientSet` QPS & Large Percentage Bursts:**
   - At 10,000 GPU pods, the default `4%` disruption budget permits **400 evictions in one cycle**, fired sequentially via `kube-scheduler`'s shared `ClientSet` rate limiter.
   - This can temporarily compete with Pod `Bind` calls for API server QPS and trigger a large wave of concurrent model cold-starts.
4. **Global Pending Gate Sensitivity:** Pausing the entire cluster rebalance cycle whenever *any* `gsched` GPU Pod is `Pending` works well in small/medium clusters, but in very large clusters some workload is almost always scaling up or stuck. (Time-bounding this gate is tracked in Risk #4 of [audit-risks.md](audit-risks.md).)

---

## 5. Evolution Path Beyond 2,000 GPU Nodes

If a cluster grows beyond the ~1,000–2,000 GPU node sweet spot, **do not switch to Active-Active**. Instead, apply these targeted architectural upgrades in order:

1. **Split the Rebalancer into a Standalone Deployment:**
   - Run `pkg/rebalancer` as its own binary/Deployment (still 2–3 replicas, Active-Passive via its existing `gsched-rebalancer` Lease).
   - Isolates Go GC, CPU spikes, memory limits, release cadence, and API server `ClientSet` QPS from real-time Pod scheduling.
2. **Cache Parsed Node Metadata in `GPUScheduler`:**
   - Maintain a Node Informer event handler caching `*api.NodeGPUInfo` keyed by `node.Name` (updated only on Node add/update/delete), eliminating repeated label parsing in `Filter`/`Score`.
   - Replace `cycleState.mu` map writes with lock-free or sharded per-cycle storage.
3. **Group & Memoize Rebalancer Evaluations:**
   - Deduplicate `bestTargetForPod` scoring by `(PodGPURequirements signature, currentNodeGPUClass)` instead of re-scoring every identical replica independently (10–100× speedup in large Deployments).
4. **Cap Per-Cycle Evictions & Scope the Pending Gate:**
   - Add an absolute upper bound (`GSCHED_MAX_EVICTIONS_PER_CYCLE`) alongside `GSCHED_MAX_EVICTIONS_PERCENT`.
   - Scope the Pending rollout pause gate by namespace or GPU node pool rather than globally across the entire cluster.

---

## 6. Related Documents

- [audit-risks.md](audit-risks.md) — Current audit findings and remediation tracker (including Risk #1 Lease leader election and Risk #4 Pending grace period).
- [phase2-controller-design.md](phase2-controller-design.md) — Embedded rebalancer architecture, safety gates, and configuration reference.
- [scheduler-lifecycle.md](scheduler-lifecycle.md) — `kube-scheduler` startup sequence, leader election behavior, and plugin execution lifecycle.
