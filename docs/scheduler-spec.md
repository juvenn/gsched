# gsched — Scheduler Plugin Specification (Phase 1)

This document specifies the exact contract, filtering rules, scoring model, edge cases, and Go project layout for the `gsched` Kubernetes Scheduler Framework plugin.

---

## 1. Plugin Overview

- **Scheduler Name:** `gsched`
- **Plugin Name:** `GPUScheduler`
- **Framework Extension Points:**
  1. `PreFilter` — Parse & validate Pod annotations once per scheduling cycle; skip non-GPU pods.
  2. `Filter` — Eliminate nodes that violate hard GPU, topology, or pricing constraints.
  3. `Score` — Compute per-node raw sub-scores (topology fit, bin-packing, pricing tier) and record node cost.
  4. `NormalizeScore` — Relative-normalize cost across feasible nodes, combine weighted sub-scores by `cost-profile`, and scale to `[0, 100]`.

> **Delegation to built-in plugins:** `gsched` runs alongside default `kube-scheduler` plugins (`NodeResourcesFit`, `TaintToleration`, `NodeAffinity`, `PodTopologySpread`, etc.). `NodeResourcesFit` already guarantees that a candidate node has enough free `nvidia.com/gpu`, CPU, and memory—`GPUScheduler` focuses strictly on GPU capabilities, topology, and cost.

---

## 2. Metadata Schema

### 2.1 Pod Annotations (Workload Intent)

| Annotation | Type | Allowed Values | Default | Behavior |
| :--- | :--- | :--- | :--- | :--- |
| `gsched.io/min-vram-gb` | `int` | `>= 0` | `0` | Hard filter: node GPU VRAM must be `>= min-vram-gb`. |
| `gsched.io/gpu-models` | `string` (CSV) | e.g. `L4,A10G,A100` (case-insensitive) | `""` (any) | Hard filter: node's `gpu-model` must be in the list. |
| `gsched.io/topology` | `enum` | `any`, `pcie`, `nvlink`, `nvswitch` | `any` | Hard filter: minimum interconnect tier (`pcie < nvlink < nvswitch`). |
| `gsched.io/spot-policy` | `enum` | `forbidden`, `preferred`, `required` | `forbidden` | `forbidden`: rejects `spot` nodes. `required`: rejects non-`spot` nodes. `preferred`: allows all, boosts `spot` in `Score`. |
| `gsched.io/cost-profile` | `enum` | `cheapest`, `balanced`, `performance` | `balanced` | Selects the weight preset used in `NormalizeScore`. |

> **Why `spot-policy` defaults to `forbidden`:** Online inference services are typically latency/availability sensitive; opting *into* spot preemption explicitly is safer than accidentally landing production traffic on spot instances.

### 2.2 Node Labels & Annotations (Cluster Metadata)

| Key | Location | Type / Values | Example |
| :--- | :--- | :--- | :--- |
| `gsched.io/gpu-model` | Label | `string` | `L4`, `A10G`, `A100`, `H100` |
| `gsched.io/gpu-vram-gb` | Label | `int` (`> 0`) | `24`, `40`, `80` |
| `gsched.io/interconnect` | Label | `pcie` \| `nvlink` \| `nvswitch` | `nvswitch` |
| `gsched.io/pricing-tier` | Label | `spot` \| `on-demand` \| `reserved` | `spot` |
| `gsched.io/cost-per-gpu-hour` | Annotation | `float64` (`>= 0`) | `0.28`, `0.70`, `3.90` |

> **Why `cost-per-gpu-hour` is an annotation:** Kubernetes label values allow dots, but prices are operational metadata not meant for label selectors; keeping it as an annotation is idiomatic.

---

## 3. Scheduling Lifecycle

### 3.1 `PreFilter`

1. Compute effective GPU request for the Pod:
   ```text
   requestedGPUs = max(
       sum(container.Resources.Limits["nvidia.com/gpu"] for container in pod.Spec.Containers),
       max(initContainer.Resources.Limits["nvidia.com/gpu"] for initContainer in pod.Spec.InitContainers)
   )
   ```
   *(Falls back to `Requests` if `Limits` is unset, matching standard K8s extended resource conventions.)*
2. If `requestedGPUs == 0`:
   - Return `framework.NewStatus(framework.Skip)` so non-GPU pods bypass `Filter`/`Score`/`NormalizeScore`.
3. Parse and validate all `gsched.io/*` annotations on the Pod.
   - On invalid syntax or unknown enum value: return `framework.UnschedulableAndUnresolvable` with a clear reason (surfaced in `kubectl describe pod`).
4. Write parsed `PodSpec` + a thread-safe map for per-node score state into `framework.CycleState`.

---

### 3.2 `Filter` (Hard Constraints)

For each candidate node:

1. **Metadata completeness:** Parse `gsched.io/*` labels/annotations from `nodeInfo.Node()`.
   - If any required field (`gpu-model`, `gpu-vram-gb`, `interconnect`, `pricing-tier`, `cost-per-gpu-hour`) is missing or unparseable, return `Unschedulable` with a descriptive reason (e.g., `node missing gsched.io/gpu-vram-gb label`).
2. **VRAM check:** Reject if `node.VRAMGB < pod.MinVRAMGB`.
3. **Model allowlist:** If `pod.AllowedModels` is non-empty, reject if `node.GPUModel` is not in the allowlist (case-insensitive).
4. **Topology minimum:** Map tiers to ranks: `any=0, pcie=1, nvlink=2, nvswitch=3`. Reject if `rank(node.Interconnect) < rank(pod.MinTopology)`.
   - Example: `pod.MinTopology = nvlink` accepts both `nvlink` and `nvswitch`, rejects `pcie`.
5. **Spot policy:**
   - `forbidden`: reject if `node.PricingTier == "spot"`.
   - `required`: reject if `node.PricingTier != "spot"`.
   - `preferred`: allow all pricing tiers.

---

### 3.3 `Score` & `NormalizeScore` (Soft Preferences)

Each feasible node is evaluated on **4 sub-scores**, each on a **`[0, 100]`** scale, then combined using the Pod's `cost-profile` weights.

#### Sub-score 1: Cost Efficiency (`costScore`, computed in `NormalizeScore`)
Normalized **relatively across all feasible nodes** in the current scheduling cycle so the cheapest feasible node always gets `100` and the most expensive gets `0`:
- Let `minCost` and `maxCost` be the min and max `cost-per-gpu-hour` among all feasible nodes.
- If `maxCost == minCost`: `costScore = 100`.
- Otherwise:
  ```text
  costScore = 100 * (maxCost - node.CostPerGPUHour) / (maxCost - minCost)
  ```

#### Sub-score 2: Topology Fit & Anti-Fragmentation (`topologyScore`)
Depends on whether the pod is single-GPU or multi-GPU:

- **Multi-GPU pod (`requestedGPUs >= 2`):** Reward high-bandwidth interconnects:
  - `nvswitch`: `100`
  - `nvlink`: `70`
  - `pcie`: `20`
- **Single-GPU pod (`requestedGPUs == 1`):** Protect high-end multi-GPU NVLink/NVSwitch nodes from fragmentation:
  - `pcie`: `100`
  - `nvlink`: `40` (or `20` if node has `>= 8` total GPUs)
  - `nvswitch`: `10`

#### Sub-score 3: Bin-Packing (`binPackScore`)
Prefer packing onto partially-allocated GPU nodes to leave whole nodes free for large multi-GPU pods (and allow autoscaler scale-down of idle nodes):
- From `nodeInfo`:
  - `totalGPUs = nodeInfo.Allocatable.ScalarResources["nvidia.com/gpu"]`
  - `usedGPUs = nodeInfo.Requested.ScalarResources["nvidia.com/gpu"]`
- Utilization after placing this pod:
  ```text
  binPackScore = clamp(0, 100, 100 * (usedGPUs + requestedGPUs) / totalGPUs)
  ```
- Example:
  - Placing a 1-GPU pod on a 4-GPU node with 2 already used → `3/4 = 75`.
  - Placing a 1-GPU pod on an empty 8-GPU node → `1/8 = 12`.
  - Placing an 8-GPU pod on an empty 8-GPU node → `8/8 = 100`.

#### Sub-score 4: Pricing Tier Fit (`pricingTierScore`)
Rewards matching the workload's pricing preference:

| `spot-policy` | `spot` | `reserved` | `on-demand` |
| :--- | :---: | :---: | :---: |
| `preferred` | `100` | `70` | `40` |
| `forbidden` | *(filtered)* | `100` | `60` |
| `required` | `100` | *(filtered)* | *(filtered)* |

*(Reserved instances have already been paid for, so preferring `reserved` over `on-demand` avoids incremental cloud spend.)*

---

### 3.4 Weight Presets (`cost-profile`)

Final node score in `NormalizeScore` (clamped to `[framework.MinNodeScore, framework.MaxNodeScore]` = `[0, 100]`):

```text
finalScore = wCost*costScore + wTopo*topologyScore + wBin*binPackScore + wTier*pricingTierScore
```

| `cost-profile` | `wCost` | `wTopo` | `wBin` | `wTier` | Best for |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `cheapest` | `0.50` | `0.10` | `0.20` | `0.20` | Dev, staging, embeddings, best-effort APIs |
| `balanced` *(default)* | `0.35` | `0.30` | `0.20` | `0.15` | General production LLM inference |
| `performance` | `0.15` | `0.55` | `0.15` | `0.15` | Latency-critical multi-GPU Tensor Parallel LLMs |

> **Concurrency note:** `kube-scheduler` invokes `Score` concurrently across multiple worker goroutines. Any per-node data recorded during `Score` for use in `NormalizeScore` must be stored in a thread-safe structure (e.g., `sync.Map` or mutex-protected map inside `CycleState`).

---

## 4. Worked Scoring Walkthrough

Using the 3 nodes from [problem-domain.md](file:///Users/jv/dev/gsched/docs/problem-domain.md) (all initially empty):
- `gpu-l4-spot-1`: 4x L4, 24GB, `pcie`, `spot`, `$0.28/GPU-hr`
- `gpu-l4-od-1`: 4x L4, 24GB, `pcie`, `on-demand`, `$0.70/GPU-hr`
- `gpu-h100-od-1`: 8x H100, 80GB, `nvswitch`, `on-demand`, `$3.90/GPU-hr`

**Pod:** `llama-8b-api` (`1 GPU`, `min-vram: 24`, `topology: any`, `spot-policy: preferred`, `cost-profile: cheapest`)

| Node | `costScore` | `topologyScore` | `binPackScore` | `pricingTierScore` | **Final (`cheapest`)** |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `gpu-l4-spot-1` | `100` | `100` | `25` | `100` | **85** (Winner) |
| `gpu-l4-od-1` | `88` | `100` | `25` | `40` | **67** |
| `gpu-h100-od-1` | `0` | `10` | `12` | `40` | **11** |

When replica 2 of `llama-8b-api` arrives, `gpu-l4-spot-1` now has `usedGPUs = 1` (`binPackScore = 50`), boosting its score further to **90** so replica 2 packs right onto it.

---

## 5. Edge Cases

1. **Non-GPU pods:** Skipped in `PreFilter` (`framework.Skip`) — zero overhead or interference.
2. **Invalid Pod annotations:** Fail fast in `PreFilter` with `UnschedulableAndUnresolvable` + clear event message.
3. **Nodes without `gsched.io/*` metadata:** Rejected in `Filter` for GPU pods (non-GPU pods are unaffected because `PreFilter` skipped them).
4. **Equal-cost feasible nodes (`minCost == maxCost`):** `costScore` defaults to `100` (no division by zero).
5. **Multi-container / initContainer pods:** Effective GPU request follows Kubernetes Pod resource accounting (`max(sum(containers), max(initContainers))`).
6. **Zero `totalGPUs` safeguard:** Guard against division by zero in `binPackScore` (if `totalGPUs == 0`, score `0`).

---

## 6. Proposed Go Project Layout

```text
gsched/
├── cmd/
│   └── gsched/
│       └── main.go                  # Custom kube-scheduler entrypoint registering GPUScheduler
├── pkg/
│   ├── api/
│   │   ├── types.go                 # Constants, PodSpec, NodeGPUInfo, enums
│   │   ├── parse.go                 # Annotation/label parsers & validation
│   │   └── parse_test.go            # Unit tests for parsing & edge cases
│   └── plugin/
│       ├── gpuscheduler.go          # PreFilter, Filter, Score, NormalizeScore
│       ├── scoring.go               # Pure sub-score & weight functions
│       └── gpuscheduler_test.go     # Table-driven unit tests for Filter & Score
├── config/
│   └── scheduler-config.yaml        # KubeSchedulerConfiguration (schedulerName: gsched)
├── manifests/
│   ├── kwok/
│   │   └── nodes.yaml               # Simulated heterogeneous GPU cluster (T4/L4/A100/H100)
│   └── examples/
│       ├── llama-8b-api.yaml
│       └── llama-70b-prod.yaml
├── docs/
│   ├── problem-domain.md
│   └── scheduler-spec.md
├── go.mod
└── go.sum
```
