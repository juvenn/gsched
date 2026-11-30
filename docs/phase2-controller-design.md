# gsched — Phase 2 Design: Cost & Defragmentation Rebalancer

This document outlines Phase 2 of `gsched`: a calm, periodic **Rebalancer** (`pkg/rebalancer`) embedded inside the `gsched` binary that complements the Phase 1 `GPUScheduler` plugin by continuously optimizing **already-running** GPU inference workloads.

---

## 1. Why Phase 1 Alone Is Not Enough

Phase 1 (`gsched` Scheduler Plugin) only runs when `pod.spec.nodeName == ""`. Once a Pod is bound, `gsched` never touches it again. In a dynamic cluster, placement drifts away from optimal over time:

1. **Spillover lock-in:** A `llama-8b-api` replica spills onto `gpu-l4-od-1` (`$0.70/GPU-hr`) when `gpu-l4-spot-1` (`$0.28/GPU-hr`) is full. Even after a Spot slot opens up (or a new Spot node joins), that replica remains stuck on On-Demand indefinitely.
2. **Fragmentation lock-in:** During a burst, a 1-GPU pod lands on an 8-GPU `H100 NVSwitch` node. Later, `L4` capacity becomes free, yet the 1-GPU pod stays parked on the `H100`—blocking 8-GPU Tensor Parallel workloads and wasting `$3.62/hr`.
3. **Price / tier changes:** Cloud Spot prices fluctuate, or Reserved capacity becomes available after another team scales down.

**Phase 2 goal:** Safely detect suboptimal placements and trigger controlled rescheduling—without disrupting live inference availability or causing eviction ping-pong.

> **Core Project Principle:** **Steady progress and zero impact on live end-user traffic take strict priority over fast or absolute balance.** Slow convergence is an intentional design choice: the rebalancer favors calm, cluster-wide paced waves (and fails closed if control-plane state cannot be verified) rather than aggressively chasing immediate perfection.

---

## 2. How Phase 2 Fits Into the Kubernetes Lifecycle

In Kubernetes, **a Pod's `spec.nodeName` is immutable once bound**—a controller cannot "move" a Pod in place. Instead, `gsched`'s embedded rebalancer works *with* the native ReplicaSet + Scheduler loop via the **Eviction API**:

```text
[Cluster Change: cheaper Spot node joins, or GPU slot frees up]
       │
       ▼
┌──────────────── gsched process (Scheduler + Rebalancer) ──────────────┐
│ 1. Periodic ticker fires (default: every 10m via GSCHED_* env vars)   │
│ 2. Read cluster snapshot from kube-scheduler's Informer caches        │
│    (Nodes, Pods, ReplicaSets — zero duplicate API watches)            │
│ 3. Rollout gate: if any GPU Pod is Pending, pause this cycle          │
│ 4. For each eligible ReplicaSet-owned Pod (whose RS is fully Ready):  │
│    - Reuse pkg/api & pkg/plugin Filter + Scoring logic                │
│    - Check if a candidate node satisfies hard filters, has free GPUs, │
│      and beats current node by >= minSavingsPercent (or defrags       │
│      a 1-GPU pod off an NVLink/NVSwitch node)                         │
│    - Check minPodAge & maxEvictionsPerCycle rate limit                │
│ 5. Emit Eviction (or log only in DryRun mode)                         │
└───────────────────────────────────────────────────────────────────────┘
       │
       │  POST /api/v1/namespaces/<ns>/pods/<pod>/eviction (policy/v1)
       ▼
kube-apiserver
  ├─ Checks PodDisruptionBudget (PDB) → returns 429 if unsafe (retries next tick)
  └─ If allowed → marks old Pod Terminating
       │
       ▼
kube-controller-manager (ReplicaSet controller)
  └─ Sees ready/live replicas < spec.replicas → creates replacement Pending Pod
     (spec.nodeName = "", spec.schedulerName = "gsched")
       │
       ▼
gsched (Phase 1 Scheduler Plugin in the same process!)
  └─ Runs PreFilter → Filter → PreScore → Score → NormalizeScore → Bind
     and places the replacement Pod onto the cheaper / better node!
```

### Key Architectural Synergies
1. **Single Process, Zero Duplicate Watches:** `GPUScheduler`'s `New(ctx, obj, handle)` already receives `kube-scheduler`'s `ClientSet`, `SharedInformerFactory`, and `EventRecorder`. Running `pkg/rebalancer` as a background goroutine inside `gsched` avoids a second Deployment, duplicate Informer memory, and extra `controller-runtime` dependencies—while keeping `pkg/rebalancer` decoupled against standard `client-go` interfaces if ever split out later.
2. **Shared Decision Engine (No Eviction Ping-Pong):** Because the rebalancer directly imports `pkg/api` and `pkg/plugin`, both components share the exact same metadata parsers, hard filters, and scoring model—guaranteeing the rebalancer only evicts when `gsched` will genuinely prefer the target node.

---

## 3. Rebalancing Rules & Safety Guardrails

Because cost optimization is **not time-sensitive** (a 10-minute delay is completely acceptable), `gsched-controller` uses a **calm, level-triggered periodic loop** instead of reacting immediately to noisy Pod/Node watch events. Combined with rollout gates, this avoids eviction thrashing and slot-stealing during slow Deployment rollouts.

| Guardrail | Behavior | Why It Matters |
| :--- | :--- | :--- |
| **Calm periodic loop** | Run rebalancing on a fixed interval (default `10m`, configurable for tests) reading from Informer caches. | Avoids reacting to transient 2-second gaps during rollouts and naturally handles cooldown/PDB retries. |
| **Pause on `Pending` GPU Pods** | If *any* `gsched` GPU Pod in the cluster is `Pending`, skip the entire rebalance cycle. | Never steals a freshly freed GPU slot during an active rollout or scale-up. |
| **Controller-owned & Ready only** | Only consider Pods owned by a `ReplicaSet` where `status.readyReplicas >= spec.replicas`. Skip standalone Pods and mid-rollout/degraded `ReplicaSet`s. | Never kills a standalone Pod permanently, and never piles extra disruption onto an in-progress rollout. |
| **Opt-out annotation** | Skip Pods with `gsched.io/rebalance: "false"`. | Lets teams pin sensitive workloads or canary pods. |
| **PodDisruptionBudget (PDB) via Eviction API** | Always use `policy/v1` Eviction (never raw `DELETE`). | `kube-apiserver` enforces `minAvailable` / `maxUnavailable` atomically. |
| **Minimum improvement threshold** | Evict only if **either**: (a) target node is `>= 20%` cheaper per GPU-hr (configurable), **or** (b) Pod is 1-GPU on `nvlink`/`nvswitch` moving to an eligible `pcie` node with `<=` current cost. | Prevents churning pods for trivial 1–2% differences. |
| **Cluster-scaled anti-thundering-herd budget** | 1) **Percentage-based cluster budget:** `budget = max(1, floor(totalGPUPods * maxEvictionsPercent / 100))` (default **`4%`**, i.e., max 4 per 100 GPU pods / 1 per 25; small clusters `< 50` pods get `1`).<br>2) **In-flight disruption accounting:** subtract currently `Terminating` or unready (`Ready=False`) GPU Pods from `budget` (`remaining = budget - inFlightUnready`). If `remaining <= 0`, evict `0`.<br>3) **Per-ReplicaSet cap & cooldown:** at most 1 eviction per `ReplicaSet` per cycle and no repeat eviction for `GSCHED_COOLDOWN` (default `15m`).<br>4) **Virtual slot reservation:** immediately decrement target node's free GPUs in the planning snapshot so two pods never chase the same slot.<br>5) **Min pod age & ticker jitter:** skip Pods younger than `minPodAge` (default `5m`) and apply ±10% jitter to the reconcile interval. | Scales smoothly from strict 1-at-a-time in small clusters to bounded 4% concurrency in 100+ pod clusters, while ensuring at most 4% of GPU pods are ever cold-starting simultaneously. |
| **Dry-run mode & Events** | Support `GSCHED_DRY_RUN=true` and always emit a `Normal RebalanceEvicted` (or `RebalanceDryRun`) Kubernetes Event on the Pod. | Safe rollout and full observability via `kubectl describe`. |

---

## 4. Configuration & Observability (Single-Process + Env Vars)

**Decision:** Configure the embedded rebalancer via **`GSCHED_*` environment variables** (standard Kubernetes `Deployment` `env:` / `envFrom:`) plus a per-workload opt-out annotation (`gsched.io/rebalance: "false"`).

- **Rationale:**
  - Keeps policy centralized in the platform-managed `gsched` Deployment—avoiding CRD sprawl and cognitive burden on application teams.
  - Plays cleanly with `app.NewSchedulerCommand(...)`, which already owns `kube-scheduler`'s CLI flags.

```yaml
# Example env block on the gsched Deployment
env:
  - name: GSCHED_REBALANCE_ENABLED
    value: "true"          # default: false (opt-in)
  - name: GSCHED_REBALANCE_INTERVAL
    value: "10m"           # default: 10m (e.g. "3s" in KWOK E2E tests)
  - name: GSCHED_MIN_SAVINGS_PERCENT
    value: "20"            # default: 20
  - name: GSCHED_MIN_POD_AGE
    value: "5m"            # default: 5m (e.g. "0s" in KWOK E2E tests)
  - name: GSCHED_MAX_EVICTIONS_PERCENT
    value: "4"             # default: 4% of GPU pods (4 per 100 / min 1), minus in-flight unready pods
  - name: GSCHED_COOLDOWN
    value: "15m"           # default: 15m per-ReplicaSet cooldown (e.g. "0s" in KWOK tests)
  - name: GSCHED_DEFRAGMENT_SINGLE_GPU
    value: "true"          # default: true
  - name: GSCHED_DRY_RUN
    value: "false"         # default: false
```

- **Per-workload override:** `gsched.io/rebalance: "false"` on Pod annotations opts a workload out.
- **Observability:** Emit Kubernetes Events (`RebalanceEvicted` / `RebalanceDryRun`) via `handle.EventRecorder()` and log structured savings (`pod`, `fromNode`, `toNode`, `hourlySavingsUSD`).
- **RBAC note:** The `gsched` ServiceAccount needs `create` on `pods/eviction` and `get/list/watch` on `replicasets`.

*(A `GPURebalancePolicy` CRD is intentionally deferred to avoid premature over-design; it can be layered on later if multi-tenant per-namespace overrides ever become necessary.)*

---

## 5. Proposed Go Layout Additions (Phase 2)

```text
gsched/
├── cmd/
│   └── gsched/
│       └── main.go                  # Single binary: Scheduler Plugin + optional embedded Rebalancer
├── pkg/
│   ├── api/                         # Shared Pod/Node types & parsers (+ AnnotationRebalance)
│   ├── plugin/                      # Phase 1: Scheduler plugin (exports reusable filter/score helpers;
│   │                                #          starts rebalancer goroutine when GSCHED_REBALANCE_ENABLED=true)
│   └── rebalancer/
│       ├── config.go                # Parse & validate GSCHED_* environment variables
│       ├── planner.go               # Pure rebalance planner (cluster snapshot → eviction plan)
│       ├── planner_test.go          # Table-driven unit tests for savings, defrag, rollout gates, guardrails
│       ├── runner.go                # Periodic loop using client-go listers + policy/v1 Eviction + Events
│       └── runner_test.go           # Unit tests with fake clientset & listers
└── scripts/
    └── e2e-kwok.sh                  # Extended with Scenario 6: Spillover → Spot node joins → Rebalanced!
```

---

## 6. Test Plan Preview (Phase 2)

1. **Unit Tests (`pkg/rebalancer/planner_test.go`):**
   - Spillover pod on `gpu-l4-od-1` (`$0.70`) → free slot on `gpu-l4-spot-1` (`$0.28`, 60% savings) → planned for eviction.
   - Savings below threshold (e.g., 10% < 20%) → **no eviction**.
   - **Rollout safety:** any `Pending` GPU Pod pauses the cycle; Pods whose `ReplicaSet` has `readyReplicas < replicas` are skipped.
   - Standalone pod (no ReplicaSet owner), pod younger than `minPodAge`, or `gsched.io/rebalance: "false"` → **skipped**.
   - Multiple eligible replicas in one Deployment with only 1 free Spot GPU → **at most 1 evicted** (rate limit + capacity accounting).
   - 1-GPU pod stranded on `gpu-h100-od-1` (`nvswitch`) when `gpu-l4-od-1` (`pcie`) has free GPU → planned for defragmentation eviction.
2. **Runner Tests (`pkg/rebalancer/runner_test.go`):**
   - Env-var config parsing & validation (`GSCHED_*`).
   - Dry-run mode emits event without calling `Evictions().Evict`.
   - Live mode calls `policy/v1` Eviction and handles `429 Too Many Requests` (PDB block) gracefully.
3. **KWOK Functional Scenario (Scenario 6):**
   - Start `gsched` with `GSCHED_REBALANCE_ENABLED=true`, `GSCHED_REBALANCE_INTERVAL=3s`, `GSCHED_MIN_POD_AGE=0s`.
   - After Phase 1 Scenario 1 (`llama-8b-api` has 4 replicas on `gpu-l4-spot-1` and 1 spillover replica on `gpu-l4-od-1`), dynamically add a new KWOK node `gpu-l4-spot-2` (`$0.28/GPU-hr`, 4 GPUs).
   - Assert the On-Demand spillover replica is evicted, recreated by ReplicaSet, and scheduled by `gsched` onto `gpu-l4-spot-2` (all 5 replicas now on Spot!).
