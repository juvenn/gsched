# gsched — High Availability & Scalability Guide

This guide sets operational expectations for running `gsched` in production Kubernetes clusters: high availability topology, failover time, cluster sizing, scaling trade-offs, and when to evolve the deployment architecture.

---

## 1. Executive Summary

| Dimension | Expectation |
| :--- | :--- |
| **Deployment Model** | **Active-Passive** (2–3 replicas with leader election). Never run Active-Active. |
| **Recommended Sweet Spot** | Up to **1,000–2,000 GPU nodes** (~5,000–10,000 GPU pods) in single-binary mode. |
| **Failover Time (RTO)** | **~2–15 seconds** with warm standby replicas (vs. 30–60s+ cold-start cache sync for 1 replica). |
| **Horizontal Scaling** | Adding replicas improves **availability**, **not** scheduling or rebalancing throughput. |
| **Beyond ~2,000 GPU Nodes** | Remains Active-Passive, but split the rebalancer into a separate Deployment (see [Section 5](#5-evolution-path-beyond-2000-gpu-nodes)). |

---

## 2. High Availability Architecture

### Why Active-Passive (Not Active-Active)?

Both components in `gsched` make cluster-wide placement decisions against an in-memory Informer cache and **must have exactly one active writer at a time**:

1. **Scheduler (`GPUScheduler`):** Two active schedulers picking the same free GPU slot cause bind conflicts, failed admission, and wasted cycles.
2. **Embedded Rebalancer:** Two active rebalancers would race on the singleton operation state and risk issuing concurrent evictions across the cluster.

### Decoupled Leader Election

`gsched` runs as a single binary with two independent `coordination.k8s.io/v1` Leases:

- **Scheduler Lease (`kube-system/gsched-scheduler`):** Enabled via `leaderElection.leaderElect: true` in [config/scheduler-config.yaml](../config/scheduler-config.yaml).
- **Rebalancer Lease (`kube-system/gsched-rebalancer`):** Enabled by default (`GSCHED_LEADER_ELECT=true`), using a dedicated low-QPS API client isolated from scheduler `Bind` and eviction traffic, plus a unique per-process holder identity (`<POD_NAME>_<uuid>`).

Because the two Leases are independent, the scheduler leader may run on Replica A while the rebalancer leader runs on Replica B. This is safe and intentional—both replicas hold warm Informer caches, and the rebalancer's active operation and cooldown state (`kube-system/gsched-rebalancer-state`, key `state.json`) persist across failovers in etcd with `ResourceVersion`-checked updates.

### Failover Behavior

- **1 replica (Dev / Test only):** Any crash or node drain halts scheduling until a replacement Pod starts and completes a full List/Watch sync.
- **2–3 replicas (Production):** Standby replicas keep Informer caches warm. On leader termination (`SIGTERM`), best-effort Lease release typically completes failover in **~2s**, and **~15s** worst case (full Lease expiry on abrupt crash or network partition).

### Recommended Production Deployment Settings

- **Replicas:** `2` (minimum for HA) or `3` (recommended for zero-downtime maintenance).
- **Spread:** `podAntiAffinity` across control-plane nodes / availability zones.
- **Disruption Protection:** `PodDisruptionBudget` with `minAvailable: 1` for the `gsched` Deployment itself.
- **Leader Election:** Leave enabled for both components (defaults); inject `POD_NAME` via the Downward API.
- **RBAC:** Apply [manifests/rbac/gsched-rbac.yaml](../manifests/rbac/gsched-rbac.yaml) and run with `serviceAccountName: gsched`.
- **Safe Rebalancer Rollout:** Start with `GSCHED_DRY_RUN=true` to inspect `RebalanceDryRun` Events before enabling live evictions.

---

## 3. Scalability Envelope & Sizing Guide

Because GPU inference workloads are denser and lower-churn than stateless CPU workloads (typically 1–8 GPUs per Pod, 8 GPUs per node, multi-minute weight cold-starts), a single active `gsched` leader comfortably covers most production GPU fleets:

| Tier | Cluster Size | Scheduler (`GPUScheduler`) | Embedded Rebalancer (`10m` cycle) | Recommended Resources (per replica) |
| :--- | :--- | :--- | :--- | :--- |
| **Small / Medium** | Up to **500 nodes**<br>(~2,000 GPU pods / 20k total pods) | Sub-millisecond plugin overhead; ~100+ pods/sec | `< 20 ms` per cycle; negligible GC impact | `250m–500m` CPU<br>`512 MiB–1 GiB` RAM |
| **Large (Sweet Spot)** | **500 – 2,000 GPU nodes**<br>(~2,000–10,000 GPU pods / 50k total pods) | Comfortable (~50–100 pods/sec; GPU pod churn is typically far lower) | `~100–500 ms` per cycle; modest transient allocations | `1–2` vCPU<br>`2–4 GiB` RAM |
| **Very Large (Limit)** | **2,000 – 5,000 nodes**<br>(10,000–20,000+ GPU pods / 150k total pods) | Approaching single-cluster `kube-scheduler` ceiling | Multi-second CPU/GC spikes per cycle; API QPS burst risks | `2–4` vCPU<br>`4–8 GiB` RAM<br>*(See Section 5)* |

> **Memory sizing tip:** Informer caches (Pods, Nodes, ReplicaSets) dominate memory usage and are held by **every** replica (active and standby). Size RAM based on **total cluster Pods** (including CPU pods), not just GPU pods.

---

## 4. Known Trade-Offs at Very Large Scale

Past ~1,000–2,000 GPU nodes or ~50,000+ total pods, the following trade-offs become relevant:

1. **Shared Go runtime & API client QPS:** In single-binary mode, heavy rebalance evaluation cycles share CPU, GC, and API server QPS with real-time Pod scheduling.
2. **Single-operation convergence rate:** Bounding rebalancing to one outstanding operation at a time (plus recovery time and cooldown) keeps blast radius minimal, but means large clusters with hundreds of drifted Pods converge gradually.
3. **Global Pending gate:** A fresh `Pending` GPU Pod pauses cluster-wide rebalancing for up to `GSCHED_PENDING_GRACE_PERIOD` (default `10m`). In very large multi-tenant clusters where some team is frequently scaling up, rebalancing may pause more often (aligned with our conservative, bounded-disruption principle).
4. **Per-Pod rebalance simulation cost:** Simulating full `kube-scheduler` Filters and scoring scales with `(eligible GPU Pods × GPU Nodes)` per cycle.

---

## 5. Evolution Path Beyond 2,000 GPU Nodes

If a cluster grows past the ~1,000–2,000 GPU node sweet spot, **stay Active-Passive** and apply these upgrades in order:

1. **Split the Rebalancer into a Separate Deployment:** Run a dedicated `gsched` Deployment for rebalancing (reusing the `gsched-rebalancer` Lease) to isolate GC, CPU, memory, and API QPS from real-time scheduling.
2. **Cache Parsed Node Metadata:** Cache parsed GPU node metadata on Node Informer updates instead of re-parsing labels per scheduling cycle.
3. **Deduplicate Identical Replica Evaluations:** Group rebalance scoring by `(Requirements, currentNodeGPUClass)` instead of re-scoring every identical replica independently.
4. **Pool-Scoped Concurrency & Pending Gates:** Allow independent single-operation state and Pending pause gates per GPU node pool or namespace when higher convergence throughput is needed.

---

## 6. Related Documents

- [architecture.md](architecture.md) — Core principles, optimization goals, high-level architecture, and design trade-offs.
- [scheduling.md](scheduling.md) — Pod/Node metadata schema, hard filters, scoring model, and examples.
- [rebalancing.md](rebalancing.md) — Embedded rebalancer safety guardrails, etcd-persisted cooldown, and `GSCHED_*` configuration.
