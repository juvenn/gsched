# gsched — Problem Domain & Scope

`gsched` is a Kubernetes scheduling project focused on **GPU-aware, topology-aware, and cost-effective placement for ML/LLM inference services**.

This document defines the problem space, concrete scenarios, and evolving project boundaries.

---

## 1. Problem Statement

Default `kube-scheduler` treats GPUs as opaque, fungible integers (`nvidia.com/gpu: N`). In a real-world inference cluster with mixed hardware and cloud pricing, this causes four recurring issues:

1. **Rigid hardware coupling:** Teams hardcode `nodeSelector` to a specific GPU model (e.g., `gpu=l4`). If L4 nodes are full, pods stay `Pending` even when suitable fallback GPUs (e.g., A10G or A100) are idle.
2. **Poor interconnect placement (Topology):** Multi-GPU inference servers (e.g., 2–4 GPUs using Tensor Parallelism) perform drastically better over NVLink/NVSwitch than over cross-NUMA PCIe, yet default scheduling does not consider GPU interconnect topology.
3. **Node fragmentation:** Landing a 1-GPU lightweight service on a clean 8-GPU NVLink node fragments that node, preventing an 8-GPU or 4-GPU service from scheduling without provisioning a new expensive node.
4. **Cost inefficiency:** Default scheduling does not account for hourly node cost, GPU price-to-VRAM ratio, or pricing tiers (Reserved vs. On-Demand vs. Spot/Preemptible).

---

## 2. Target Workload Focus: Online Inference

We are focusing first on **online inference services** (typically `Deployment` / `ReplicaSet` pods serving HTTP/gRPC traffic):

| Inference Archetype | Typical GPU Need | Key Scheduling Priorities |
| :--- | :--- | :--- |
| **Small / Utility Models** (embeddings, rerankers, Whisper, classifiers) | 1 GPU, 8–16 GB VRAM | Cheapest eligible GPU, bin-pack onto partially used nodes, avoid touching 8-GPU NVLink nodes |
| **Mid-size LLMs** (e.g., 7B–14B quantized/FP16) | 1 GPU, 24–48 GB VRAM | Capability match (min VRAM, compute arch), cost-aware fallback if preferred tier is full |
| **Large LLMs (Tensor Parallel)** (e.g., 70B+) | 2, 4, or 8 GPUs on a single node | High-bandwidth intra-node interconnect (NVLink/NVSwitch preferred over PCIe), avoid fragmented nodes |
| **Best-effort / Async Inference** (batch APIs, staging, canary) | 1–4 GPUs | Prefer Spot/Preemptible nodes for maximum cost savings |

### Why Inference Has Distinct Requirements
- **Single-node placement** covers the vast majority of inference workloads (even 70B–405B models usually run on 4–8 GPUs within one node).
- **Scale-out is independent per replica:** Replicas of a `Deployment` can land on heterogeneous nodes (e.g., 2 replicas on L4, 1 burst replica on A10G) as long as each replica meets its latency/VRAM floor.
- **Availability vs. Cost trade-off:** Production replicas often prefer On-Demand/Reserved (or a Spot/On-Demand mix), while dev/staging or async workers prefer Spot.

---

## 3. Core Scheduling Dimensions

### 3.1 GPU Model & Capability Matching
Instead of binding to a single static GPU model name, a workload expresses **requirements and preferences**:
- Minimum VRAM per GPU (e.g., `>= 24Gi`)
- Allowed or preferred GPU models / architectures (e.g., Ampere+, Hopper, FP8 support)
- Exact GPU count requested (via standard `nvidia.com/gpu` resource requests)

### 3.2 Intra-Node Topology & Anti-Fragmentation
- **Interconnect tier:** Distinguish nodes with `NVSwitch` / `NVLink` vs. `PCIe` (and optionally PCIe switch / NUMA locality).
- **Workload-to-topology matching:**
  - Multi-GPU inference pods (`>= 2` GPUs) strongly prefer NVLink/NVSwitch nodes.
  - Single-GPU pods are penalized for landing on high-end multi-GPU NVLink nodes when non-NVLink or smaller nodes are available.

### 3.3 Cost-Effective Scheduling
- **Node cost awareness:** Each node exposes its pricing tier (`reserved`, `on-demand`, `spot`) and hourly cost (or $/GPU-hour).
- **Right-sizing:** Among feasible nodes, prefer the lowest-cost GPU that satisfies the pod's requirements.
- **Bin-packing:** Prefer packing small GPU pods onto already-partially-allocated nodes (within the same cost tier) to keep full multi-GPU nodes free and allow the cluster autoscaler to scale down empty nodes.
- **Spot policy:** Respect workload spot tolerance (`forbidden`, `preferred`, `required`).

---

## 4. Scope Boundaries (Living Section)

### In Scope (Phase 1)
- **Single-node inference pods** (1 to 8 GPUs per pod): each model replica runs inside a single Kubernetes Pod on one node (e.g., 1 GPU for a 7B model, or 4–8 GPUs on one node via Tensor Parallelism for a 70B model). A `Deployment` can still scale to many replicas across multiple nodes—each replica is scheduled independently.
- **Scheduler Framework Plugin** in Go (custom `kube-scheduler` with `Filter` and `Score` plugins).
- Heterogeneous GPU cluster modeling (simulated locally with `kind` / `KWOK`—no physical GPUs required).
- Hard filtering (VRAM, GPU model/capability, spot eligibility, minimum topology) + soft scoring (cost, topology fit, bin-packing / anti-fragmentation).

### Out of Scope for Now (Future Candidates)
- **Multi-node single-model inference & distributed training** (where *one* model instance spans 2+ nodes over InfiniBand/RoCE and requires gang scheduling / inter-node rack topology).
- **Controller / Operator** (Phase 2: e.g., cost-driven descheduling/rebalancing, CRD-based policies, or node metadata sync).
- **GPU sharing / fractional GPUs** (MPS, MIG slicing, time-slicing).
- **Real NVIDIA DCGM / NVML hardware discovery DaemonSet** (we will start with simulated node metadata and keep the interface pluggable).
- **Cluster Autoscaler integration** (provisioning new cloud instances when no node fits).

---

## 5. Architecture Decisions (Phase 1)

- [x] **Extension point:** Kubernetes Scheduler Framework Plugin in Go first; revisit Controller in Phase 2.
- [x] **Workload API:** Pod annotations (e.g., `gsched.io/min-vram-gb`, `gsched.io/topology`, `gsched.io/spot-policy`)—zero CRD boilerplate in Phase 1; CRD layer optional in Phase 2.
- [x] **Node metadata source:** Node labels/annotations (e.g., `gsched.io/gpu-model`, `gsched.io/gpu-vram-gb`, `gsched.io/interconnect`, `gsched.io/cost-per-gpu-hour`, `gsched.io/pricing-tier`), leveraging `kube-scheduler`'s existing `NodeInfo` cache.
- [x] **Local testbed:** `KWOK` (Kubernetes WithOut Kubelet) to simulate a heterogeneous multi-node GPU cluster locally without physical GPUs.

---

## 6. Usage Example (Target UX)

### 6.1 Cluster Nodes (Simulated Heterogeneous Fleet)

Each GPU node exposes its hardware, topology, and pricing metadata via labels/annotations (in production populated by a node agent/cloud controller; in Phase 1 configured on KWOK nodes):

```yaml
# Node A: Cheap 4x L4 Spot node (PCIe)
apiVersion: v1
kind: Node
metadata:
  name: gpu-l4-spot-1
  labels:
    gsched.io/gpu-model: "L4"
    gsched.io/gpu-vram-gb: "24"
    gsched.io/interconnect: "pcie"       # pcie | nvlink | nvswitch
    gsched.io/pricing-tier: "spot"       # spot | on-demand | reserved
  annotations:
    gsched.io/cost-per-gpu-hour: "0.28"
status:
  allocatable:
    nvidia.com/gpu: "4"
---
# Node B: Reliable 4x L4 On-Demand node (PCIe)
apiVersion: v1
kind: Node
metadata:
  name: gpu-l4-od-1
  labels:
    gsched.io/gpu-model: "L4"
    gsched.io/gpu-vram-gb: "24"
    gsched.io/interconnect: "pcie"
    gsched.io/pricing-tier: "on-demand"
  annotations:
    gsched.io/cost-per-gpu-hour: "0.70"
status:
  allocatable:
    nvidia.com/gpu: "4"
---
# Node C: High-end 8x H100 On-Demand node (NVSwitch)
apiVersion: v1
kind: Node
metadata:
  name: gpu-h100-od-1
  labels:
    gsched.io/gpu-model: "H100"
    gsched.io/gpu-vram-gb: "80"
    gsched.io/interconnect: "nvswitch"
    gsched.io/pricing-tier: "on-demand"
  annotations:
    gsched.io/cost-per-gpu-hour: "3.90"
status:
  allocatable:
    nvidia.com/gpu: "8"
```

### 6.2 Inference Workloads

#### Example 1: 1-GPU 8B LLM Inference (Cost-Sensitive, Spot-Tolerant)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: llama-8b-api
spec:
  replicas: 2
  selector:
    matchLabels:
      app: llama-8b-api
  template:
    metadata:
      labels:
        app: llama-8b-api
      annotations:
        gsched.io/min-vram-gb: "24"
        gsched.io/topology: "any"          # any | pcie | nvlink
        gsched.io/spot-policy: "preferred" # forbidden | preferred | required
        gsched.io/cost-profile: "cheapest" # cheapest | balanced | performance
    spec:
      schedulerName: gsched
      containers:
        - name: vllm
          image: vllm/vllm-openai:latest
          resources:
            limits:
              nvidia.com/gpu: "1"
```

**Expected `gsched` decision:**
1. **Filter:** All 3 nodes pass (`VRAM >= 24GB`, `>= 1` free GPU, topology `any`).
2. **Score:**
   - `gpu-l4-spot-1` wins: lowest `$/GPU-hr` (`$0.28`), matches `spot-policy: preferred`, and bin-packs both replicas onto the L4 Spot node.
   - `gpu-h100-od-1` scores lowest: expensive (`$3.90/GPU-hr`) + anti-fragmentation penalty for putting a 1-GPU pod on an 8-GPU NVSwitch node.
   - If `gpu-l4-spot-1` fills up, additional replicas gracefully fall back to `gpu-l4-od-1` (without staying `Pending`).

#### Example 2: 4-GPU 70B LLM Inference (Tensor Parallel, Production On-Demand)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: llama-70b-prod
spec:
  replicas: 1
  selector:
    matchLabels:
      app: llama-70b-prod
  template:
    metadata:
      labels:
        app: llama-70b-prod
      annotations:
        gsched.io/min-vram-gb: "80"
        gsched.io/topology: "nvlink"       # requires nvlink or nvswitch
        gsched.io/spot-policy: "forbidden"
        gsched.io/cost-profile: "balanced"
    spec:
      schedulerName: gsched
      containers:
        - name: vllm
          image: vllm/vllm-openai:latest
          resources:
            limits:
              nvidia.com/gpu: "4"
```

**Expected `gsched` decision:**
1. **Filter:**
   - `gpu-l4-spot-1`: rejected (VRAM `24 < 80`, interconnect `pcie`, spot `forbidden`).
   - `gpu-l4-od-1`: rejected (VRAM `24 < 80`, interconnect `pcie`).
   - `gpu-h100-od-1`: passes (`80GB`, `nvswitch` satisfies `nvlink`, `on-demand`, 8 free GPUs—kept unfragmented because `llama-8b-api` avoided it).
2. **Score & Bind:** Lands cleanly on `gpu-h100-od-1`.
