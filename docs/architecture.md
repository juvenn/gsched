# gsched — Architecture, Principles & Trade-Offs

`gsched` is a Kubernetes GPU scheduler and embedded cost/defragmentation rebalancer purpose-built for **online ML/LLM inference services** running on heterogeneous GPU fleets.

---

## 1. Problems Solved

Default `kube-scheduler` treats GPUs as opaque, fungible integers (`nvidia.com/gpu: N`). In a real-world inference cluster with mixed hardware and cloud pricing, this leads to four recurring issues:

1. **Rigid hardware coupling:** Teams hardcode `nodeSelector` to a single GPU model (e.g., `L4`). When L4 nodes fill up, pods stay `Pending` even when suitable fallback GPUs (e.g., `A10G`, `A100`) are idle.
2. **Poor interconnect placement (Topology):** Multi-GPU inference servers (2–8 GPUs using Tensor Parallelism) perform dramatically better over `NVLink`/`NVSwitch` than over `PCIe`, yet default scheduling ignores intra-node GPU topology.
3. **Node fragmentation:** Landing a 1-GPU utility service on an empty 8-GPU `NVSwitch` node fragments it, blocking 4-GPU or 8-GPU models from scheduling without provisioning a new expensive host.
4. **Cost drift & spillover lock-in:** Default scheduling ignores hourly GPU pricing and tiers (`spot`, `reserved`, `on-demand`). Even when initial placement is optimal, pods that spill over onto expensive On-Demand nodes during traffic spikes remain stuck there permanently after cheaper Spot capacity returns.

---

## 2. Core Principles & Optimization Goals

### Core Principles

1. **Zero end-user impact over fast or absolute balance:** Steady, calm progress and uninterrupted live inference traffic take strict priority over aggressive optimization. Slow convergence is an intentional design choice.
2. **Fail closed on uncertainty:** If control-plane state cannot be verified (e.g., apiserver/etcd error reading cooldown state), rebalancing halts rather than risking unsafe evictions.
3. **Coexistence with Kubernetes:** `gsched` runs alongside `default-scheduler` (`schedulerName: gsched`), respects all standard Kubernetes scheduling constraints (taints, affinities, CPU/memory, `PodTopologySpread`), and enforces `PodDisruptionBudget` atomically via the `policy/v1` Eviction API.
4. **Zero-boilerplate workload UX:** Application teams express intent with simple Pod annotations—no CRDs or vendor-specific controllers to learn.

### Optimization Goals

| Workload Archetype | Typical GPU Need | Optimization Priority |
| :--- | :--- | :--- |
| **Small / Utility Models** (embeddings, rerankers, Whisper) | 1 GPU, 8–24 GB VRAM | Lowest `$/GPU-hr`, bin-pack onto partially used PCIe nodes, stay off 8-GPU NVLink/NVSwitch nodes. |
| **Mid-size LLMs** (7B–14B) | 1 GPU, 24–48 GB VRAM | Minimum VRAM floor + cost-aware fallback (Spot → Reserved → On-Demand) without getting stuck `Pending`. |
| **Large LLMs (Tensor Parallel)** (70B+) | 2, 4, or 8 GPUs on 1 node | High-bandwidth intra-node interconnect (`nvswitch` / `nvlink`), unfragmented hosts, predictable availability. |
| **Async / Staging / Canary** | 1–4 GPUs | Maximize Spot/Preemptible usage; automatically reclaim Spot capacity when it becomes available. |

---

## 3. High-Level Architecture

`gsched` ships as a **single binary** combining two tightly aligned components:

1. **Scheduler Plugin (`GPUScheduler`):** Compiles into the upstream `kube-scheduler` framework to handle initial placement (`schedulerName: gsched`) alongside all built-in Kubernetes filters and scorers.
2. **Embedded Rebalancer (optional, opt-in):** A calm, periodic background loop inside `gsched` that detects suboptimal running placements (spillover lock-in, single-GPU fragmentation on NVLink/NVSwitch nodes) and safely evicts eligible Pods so the ReplicaSet controller recreates them and `gsched` places them on the better node.

```text
┌─────────────────── gsched (Single Binary, Active-Passive HA) ───────────────────┐
│                                                                                 │
│  ┌────────────────────────────────────┐   ┌──────────────────────────────────┐  │
│  │  Scheduler Plugin (GPUScheduler)   │   │  Embedded Rebalancer (Periodic)  │  │
│  │  • Real-time Pod placement         │   │  • Level-triggered (def: 10m)    │  │
│  │  • Hard filters + weighted scoring │   │  • Simulates K8s + GPU filters   │  │
│  │  • Lease: gsched-scheduler         │   │  • Evicts via policy/v1 Eviction │  │
│  └─────────────────┬──────────────────┘   │  • Lease: gsched-rebalancer      │  │
│                    │                      └────────────────┬─────────────────┘  │
│                    └──────────────┬────────────────────────┘                    │
│                                   ▼                                             │
│             Shared Decision Engine & In-Memory Informer Caches                  │
└───────────────────────────────────┬─────────────────────────────────────────────┘
                                    │
                                    ▼
                             kube-apiserver
```

### Why Single Binary + Shared Decision Engine?

- **No eviction ping-pong:** The rebalancer evaluates the exact same GPU scoring model and full `kube-scheduler` Filter plugins (taints, node affinity, CPU/memory, topology spread) before evicting a Pod—guaranteeing the replacement Pod will actually land on the target node.
- **No duplicate cluster watches:** Both components share `kube-scheduler`'s existing Informer caches (Nodes, Pods, ReplicaSets, Namespaces), cutting cluster-wide API/memory overhead in half.
- **Decoupled HA Leases:** Scheduling and rebalancing use separate `coordination.k8s.io/v1` Leases (`gsched-scheduler` and `gsched-rebalancer`), so the rebalancer can be extracted into a standalone Deployment later without changing its election model.

---

## 4. Key Design Trade-Offs

| Decision | Trade-Off Chosen | Rationale |
| :--- | :--- | :--- |
| **Active-Passive HA** (not Active-Active) | Replicas improve availability, not throughput. | Prevents concurrent GPU bind races and N× eviction thundering herds. A single active leader comfortably covers 1,000–2,000 GPU nodes. |
| **Cluster-wide cooldown persisted in `ConfigMap`** | Slower convergence in multi-tenant small clusters (1 wave per cooldown window). | Prioritizes calm, predictable fleet behavior and zero end-user disruption; survives restarts/failovers with zero write RBAC in user namespaces. |
| **Calm periodic loop** (not event-driven descheduling) | Cost reclamation waits up to `GSCHED_REBALANCE_INTERVAL` (default `10m`). | Avoids reacting to transient rollout gaps, naturally handles PDB retries, and keeps CPU/API overhead near zero. |
| **Annotations + Env Vars** (not CRDs) | Policy is centralized on the `gsched` Deployment; per-workload control is via Pod annotations. | Eliminates CRD sprawl and onboarding friction for ML teams while keeping cluster-wide safety guardrails under platform control. |
| **Multi-replica workloads only (`>= 2` replicas)** | Single-replica services are never automatically rebalanced. | Eviction deletes a Pod before creating a replacement (no surge); evicting a 1-replica LLM service causes minutes of full downtime during weight cold-start. |

---

## 5. Scope Boundaries

### In Scope
- **Single-node inference Pods** (1–8 GPUs per Pod, including multi-GPU Tensor Parallelism on a single host). Deployments can scale to any number of replicas across nodes; each replica is placed independently.
- **Heterogeneous GPU capability, topology, and cost optimization** (initial scheduling + safe background rebalancing).
- **Multi-replica Active-Passive HA** with Lease-based leader election and etcd-persisted cooldown state.

### Intentionally Out of Scope
- **Multi-node single-model training / gang scheduling** (e.g., a single job spanning multiple nodes over InfiniBand/RoCE).
- **Fractional GPU sharing** (MPS, MIG dynamic slicing, time-slicing).
- **Hardware discovery DaemonSet** (node labels/annotations are consumed from whatever node agent or cloud controller populates them).
- **Cluster Autoscaler node provisioning** (`gsched` works with standard Cluster Autoscaler / Karpenter, which react to `Pending` Pods and empty nodes created by bin-packing).

---

## 6. Documentation Map

- [scheduling.md](scheduling.md) — Pod annotations, Node metadata schema, hard filters, scoring model, weight presets, and workload examples.
- [rebalancing.md](rebalancing.md) — Embedded rebalancer guardrails, etcd-persisted cooldown, `GSCHED_*` configuration, and RBAC.
- [ha-and-scalability.md](ha-and-scalability.md) — Production HA deployment, failover expectations, cluster sizing guide, and evolution path beyond 2,000 GPU nodes.
