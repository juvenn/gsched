# gsched — GPU Scheduling Reference

This document describes how `gsched` (`schedulerName: gsched`) filters and scores GPU nodes for online ML/LLM inference workloads, including the Pod/Node metadata contract and worked examples.

---

## 1. Metadata Contract

### 1.1 Pod Annotations (Workload Intent)

Add `schedulerName: gsched` to `pod.spec` and express GPU requirements via Pod annotations:

| Annotation | Type | Allowed Values | Default | Behavior |
| :--- | :--- | :--- | :--- | :--- |
| `gsched.io/min-vram-gb` | `int` | `>= 0` | `0` | **Hard filter:** Node GPU VRAM must be `>= min-vram-gb`. |
| `gsched.io/gpu-models` | `string` (CSV) | e.g., `L4,A10G,A100` (case-insensitive) | `""` (any) | **Hard filter:** Node's `gpu-model` must be in the list. |
| `gsched.io/topology` | `enum` | `any`, `pcie`, `nvlink`, `nvswitch` | `any` | **Hard filter:** Minimum interconnect tier (`pcie < nvlink < nvswitch`). |
| `gsched.io/spot-policy` | `enum` | `forbidden`, `preferred`, `required` | `forbidden` | `forbidden`: rejects `spot` nodes. `required`: rejects non-`spot` nodes. `preferred`: allows all and boosts `spot` in scoring. |
| `gsched.io/cost-profile` | `enum` | `cheapest`, `balanced`, `performance` | `balanced` | Selects the placement priority order. |
| `gsched.io/rebalance` | `bool` | `"true"`, `"false"` | `"true"` | Set `"false"` to opt a workload out of automated rebalancing. |
| `gsched.io/recovery-timeout` | `duration` | positive Go duration (e.g. `"20m"`) | `GSCHED_RECOVERY_TIMEOUT` (`15m`) | Optional per-workload deadline for the rebalancer to observe recovery after eviction (useful for slow PVC-backed model cold starts). |

> **Why `spot-policy` defaults to `forbidden`:** Production inference services are typically availability-sensitive; opting *into* spot preemption explicitly is safer than landing production traffic on spot instances by accident.

### 1.2 Node Labels & Annotations (Cluster Metadata)

Every GPU node eligible for `gsched` must expose these five metadata fields (typically populated by a node agent, cloud controller, or node pool template):

| Key | Location | Values | Example |
| :--- | :--- | :--- | :--- |
| `gsched.io/gpu-model` | Label | `string` | `L4`, `A10G`, `A100`, `H100` |
| `gsched.io/gpu-vram-gb` | Label | `int` (`> 0`) | `24`, `40`, `80` |
| `gsched.io/interconnect` | Label | `pcie` \| `nvlink` \| `nvswitch` | `nvswitch` |
| `gsched.io/pricing-tier` | Label | `spot` \| `on-demand` \| `reserved` | `spot` |
| `gsched.io/cost-per-gpu-hour` | Annotation | `float64` (`>= 0`) | `0.28`, `0.70`, `3.90` |

> `gsched` runs alongside all standard `kube-scheduler` plugins (`NodeResourcesFit`, `TaintToleration`, `NodeAffinity`, `PodTopologySpread`, etc.), which continue to enforce GPU count (`nvidia.com/gpu`), CPU, memory, taints, and spread constraints.

---

## 2. Hard Filters

Before scoring, a candidate node is rejected if it fails any of the following checks:

1. **Metadata completeness:** All five `gsched.io/*` node keys must be present and valid.
2. **Minimum VRAM:** `node.VRAMGB >= pod.MinVRAMGB`.
3. **Model allowlist:** If `gsched.io/gpu-models` is set, `node.GPUModel` must match (case-insensitive).
4. **Interconnect tier:** `rank(node.Interconnect) >= rank(pod.MinTopology)` where `any=0 < pcie=1 < nvlink=2 < nvswitch=3`. For example, `nvlink` accepts both `nvlink` and `nvswitch`, and rejects `pcie`.
5. **Spot policy:**
   - `forbidden` → rejects `spot` nodes.
   - `required` → rejects `on-demand` and `reserved` nodes.
   - `preferred` → allows all pricing tiers.

---

## 3. Scoring Model (Explicit Priorities)

Rather than blending unrelated dimensions with opaque weights (where adding an expensive outlier node can compress cost differences and flip rankings), `gsched` ranks feasible nodes using **explicit lexicographic priorities** in `internal/policy`, then maps the resulting equivalence ranks onto Kubernetes' `[0, 100]` integer score range (`100` for the top equivalence class, `0` for the bottom, `100` when all feasible nodes tie).

### 3.1 Priority Dimensions

1. **Cost (`$/GPU-hr`):** Lower `gsched.io/cost-per-gpu-hour` wins.
2. **Topology Fit & Anti-Fragmentation:**
   - **Multi-GPU Pod (`>= 2` GPUs):** `nvswitch > nvlink > pcie`.
   - **Single-GPU Pod (`1` GPU):** Protects large high-bandwidth hosts from fragmentation: `pcie > nvlink (<8 GPUs) > nvlink (>=8 GPUs) > nvswitch`.
3. **Bin-Packing:** Higher post-placement GPU utilization `(usedGPUs + requestedGPUs) / totalGPUs` wins so partially used nodes fill first and idle nodes can scale down.
4. **Pricing Tier Fit (tie-breaker):**
   - `spot-policy: preferred` → `spot > reserved > on-demand`
   - `spot-policy: forbidden` → `reserved > on-demand`
   - `spot-policy: required` → `spot`

### 3.2 Priority Order by `gsched.io/cost-profile`

| `cost-profile` | Priority Order (after hard constraints) | Best For |
| :--- | :--- | :--- |
| **`cheapest`** | **Cost** → Topology fit → Bin-packing → Pricing tier | Dev, staging, embeddings, best-effort APIs |
| **`balanced`** *(default)* | **1-GPU:** Topology fit (protect `nvlink`/`nvswitch`) → **Cost** → Bin-packing → Pricing tier<br>**Multi-GPU (`>= 2`):** **Cost** → Topology fit → Bin-packing → Pricing tier | General production LLM inference |
| **`performance`** | **Topology fit** (`nvswitch > nvlink > pcie` for multi-GPU; protects high-end hosts for 1-GPU) → **Cost** → Bin-packing → Pricing tier | Latency-critical multi-GPU Tensor Parallel LLMs |

> **Interaction with built-in Kubernetes scorers:** Because rank scores span the full `[0, 100]` range, [config/scheduler-config.yaml](../config/scheduler-config.yaml) configures `GPUScheduler` with `weight: 4` (max `400` pts). This cleanly overrides default resource-spreading scorers (`LeastAllocated` `100` + `BalancedAllocation` `100` + `ImageLocality` `100`) while still allowing strong combined soft constraints (e.g., `PreferNoSchedule` `300` + soft `NodeAffinity` `200`) to take precedence. Operators can raise or lower `weight` in the scheduler profile as needed.

---

## 4. Worked Example & Usage Manifests

Suppose a cluster has three empty GPU nodes:
- `gpu-l4-spot-1`: 4× L4, 24 GB, `pcie`, `spot`, `$0.28/GPU-hr`
- `gpu-l4-od-1`: 4× L4, 24 GB, `pcie`, `on-demand`, `$0.70/GPU-hr`
- `gpu-h100-od-1`: 8× H100, 80 GB, `nvswitch`, `on-demand`, `$3.90/GPU-hr`

### Example A: 1-GPU 8B LLM (Cost-Sensitive, Spot-Tolerant)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: llama-8b-api
spec:
  replicas: 5
  selector:
    matchLabels:
      app: llama-8b-api
  template:
    metadata:
      labels:
        app: llama-8b-api
      annotations:
        gsched.io/min-vram-gb: "24"
        gsched.io/topology: "any"
        gsched.io/spot-policy: "preferred"
        gsched.io/cost-profile: "cheapest"
    spec:
      schedulerName: gsched
      containers:
        - name: vllm
          image: vllm/vllm-openai:latest
          resources:
            limits:
              nvidia.com/gpu: "1"
```

| Node | `$/GPU-hr` | Interconnect | Bin-Pack | Tier | **Rank Score (`cheapest`)** |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `gpu-l4-spot-1` | `$0.28` | `pcie` | `25%` | `spot` | **100** (Winner — lowest cost) |
| `gpu-l4-od-1` | `$0.70` | `pcie` | `25%` | `on-demand` | **50** |
| `gpu-h100-od-1` | `$3.90` | `nvswitch` | `12%` | `on-demand` | **0** |

- Replicas 1–4 pack onto `gpu-l4-spot-1` (when another empty L4 Spot node exists at the same `$0.28/GPU-hr` and `pcie`, bin-packing breaks the tie in favor of the partially used node).
- Replica 5 gracefully spills over to `gpu-l4-od-1` instead of staying `Pending`—and stays off `gpu-h100-od-1`.

### Example B: 4-GPU 70B LLM (Tensor Parallel, Production On-Demand)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: llama-70b-prod
spec:
  replicas: 2
  selector:
    matchLabels:
      app: llama-70b-prod
  template:
    metadata:
      labels:
        app: llama-70b-prod
      annotations:
        gsched.io/min-vram-gb: "80"
        gsched.io/topology: "nvlink"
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

- `gpu-l4-spot-1` and `gpu-l4-od-1` are filtered out (VRAM `24 < 80`, `pcie < nvlink`, spot forbidden).
- `gpu-h100-od-1` (`80 GB`, `nvswitch`, `on-demand`, unfragmented) wins cleanly.

---

## 5. Edge Cases & Behavior Guarantees

- **Non-GPU Pods:** Pods requesting `0` GPUs are skipped cleanly with zero interference and do not require `gsched.io/*` node labels.
- **Invalid Pod Annotations:** Fail fast with a clear `FailedScheduling` event (visible via `kubectl describe pod`).
- **Multi-Container & InitContainer Pods:** Effective GPU request follows standard Kubernetes accounting: `max(sum(containers), max(initContainers))`, falling back to `requests` if `limits` is unset.
- **Nodes Without `gsched.io/*` Metadata:** Ignored for GPU pods; unaffected for non-GPU pods.
