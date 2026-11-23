# gsched — Test Plan (Phase 1)

This document outlines the testing strategy for `gsched`, comparing test layers by effectiveness and defining the concrete test cases to implement alongside the plugin.

---

## 1. Which Test Layers Are Most Effective Here?

For a Kubernetes Scheduler Framework plugin, **Unit Tests + KWOK Functional Tests** deliver the highest signal-to-effort ratio, with a **lightweight Integration Test** covering scheduler configuration and plugin wiring:

| Layer | Effectiveness for `gsched` | Speed | What It Catches Best | Phase 1 Priority |
| :--- | :--- | :--- | :--- | :--- |
| **Unit Tests** (`go test -race`) | **Very High** (core ROI) | Milliseconds | Parsing bugs, filter logic, scoring math, normalization edge cases (`minCost == maxCost`), `CycleState` concurrency races | **Must-have** |
| **Integration Tests** (Framework wiring) | **Medium-High** | Seconds | `KubeSchedulerConfiguration` decoding, plugin registration, `PreFilter` `Skip` behavior, weight interplay with built-in plugins (e.g., `NodeResourcesFit` vs. `GPUScheduler`) | **Lightweight** (in-process framework tests) |
| **Functional / E2E Tests** (KWOK cluster) | **Very High** (end-to-end confidence) | ~10–30s | Real `apiserver` + `gsched` binary scheduling multi-replica Deployments, spillover, anti-fragmentation, `kubectl describe` failure events | **Must-have** |

### Key Scheduling-Specific Gotcha to Test Early
By default, `kube-scheduler` enables `NodeResourcesFit` with **`LeastAllocated`** scoring (which *spreads* pods across empty nodes). That directly competes with our `binPackScore` unless `scheduler-config.yaml` gives `GPUScheduler` higher weight or configures `NodeResourcesFit` scoring appropriately. Integration and functional tests will explicitly verify this interaction.

---

## 2. Unit Test Plan (`pkg/api` & `pkg/plugin`)

Run via `go test -race ./...` with zero external dependencies.

### 2.1 Parsing & Validation (`pkg/api/parse_test.go`)
- **Defaults:** Pod with no `gsched.io/*` annotations → `MinVRAMGB=0`, `AllowedModels=nil`, `MinTopology=any`, `SpotPolicy=forbidden`, `CostProfile=balanced`.
- **Valid combinations:** Full set of annotations, case-insensitive `gpu-models` (e.g., `l4, A100`), whitespace trimming.
- **Invalid inputs:** Negative/non-numeric `min-vram-gb`, unknown `topology` (`infiniband`), unknown `spot-policy`, unknown `cost-profile`, invalid node `cost-per-gpu-hour` (`-1`, `abc`), missing required node labels.
- **GPU count accounting:**
  - Single container with `limits["nvidia.com/gpu"] = 2` → `2`.
  - Multi-container pod (`1 + 2`) → `3`.
  - InitContainer requesting `4` + regular container requesting `1` → `4` (`max(sum(containers), max(initContainers))`).
  - Fallback to `requests` when `limits` is unset.
  - CPU-only pod → `0`.

### 2.2 `PreFilter` & `Filter` (`pkg/plugin/gpuscheduler_test.go`)
- **Non-GPU pod:** `PreFilter` returns `framework.Skip`.
- **Invalid pod annotation:** `PreFilter` returns `framework.UnschedulableAndUnresolvable` with descriptive error.
- **Missing node metadata:** Rejected in `Filter` with clear reason naming the missing key.
- **VRAM boundary:** `node.VRAMGB == pod.MinVRAMGB` passes; `node.VRAMGB == pod.MinVRAMGB - 1` fails.
- **Model allowlist:** Matching model passes (case-insensitive); non-matching fails; empty allowlist allows any.
- **Topology hierarchy:**
  - `pod=any` accepts `pcie`, `nvlink`, `nvswitch`.
  - `pod=nvlink` accepts `nvlink`, `nvswitch`; rejects `pcie`.
  - `pod=nvswitch` accepts only `nvswitch`.
- **Spot policy:**
  - `forbidden`: rejects `spot`, accepts `on-demand` & `reserved`.
  - `required`: accepts `spot`, rejects `on-demand` & `reserved`.
  - `preferred`: accepts all three.

### 2.3 `Score` & `NormalizeScore` (`pkg/plugin/gpuscheduler_test.go`)
- **Worked example verification:** Reproduce the 3-node walkthrough from [scheduler-spec.md](file:///Users/jv/dev/gsched/docs/scheduler-spec.md#L130-L147) and assert exact expected scores & winner ordering.
- **Cost normalization edge cases:**
  - Single feasible node (`minCost == maxCost`) → `costScore = 100`, no NaN/panic.
  - Multiple equal-cost nodes → all get `costScore = 100`.
- **Anti-fragmentation:** 1-GPU pod scores `pcie` node higher than empty 8-GPU `nvswitch` node.
- **Multi-GPU topology preference:** 4-GPU pod with `cost-profile: performance` prefers `nvswitch` > `nvlink` > `pcie`.
- **Bin-packing progression:** As `usedGPUs` increases on a 4-GPU node (`0 -> 1 -> 2 -> 3`), `binPackScore` increases monotonically (`25 -> 50 -> 75 -> 100`).
- **Concurrency safety (`-race`):** Call `Score` concurrently across 50 goroutines sharing one `CycleState`, then call `NormalizeScore` and verify deterministic output with zero data races.

---

## 3. Integration Test Plan (Framework Wiring)

Lightweight Go tests using `k8s.io/kubernetes/pkg/scheduler/framework/runtime` (no cluster required):

1. **Plugin registration & config loading:** Load `config/scheduler-config.yaml` and verify `GPUScheduler` initializes cleanly under profile `gsched`.
2. **Full `RunPreFilterPlugins` → `RunFilterPlugins` → `RunScorePlugins` cycle:**
   - Verify `PreFilter` returning `Skip` for a non-GPU pod skips `Filter` and `Score`.
   - Verify `GPUScheduler` + `NodeResourcesFit` combined scoring still picks the expected bin-packed, lowest-cost node (confirming our configured plugin weight outweighs default `LeastAllocated` spread).

---

## 4. Functional / E2E Test Plan (KWOK Simulated Cluster)

Run the real compiled `gsched` binary against a local **KWOK** cluster populated with a 6-node heterogeneous GPU fleet (`manifests/kwok/nodes.yaml`):

| Simulated Node | GPUs | Model | VRAM | Interconnect | Tier | $/GPU-hr |
| :--- | :---: | :--- | :---: | :--- | :--- | :---: |
| `gpu-t4-spot-1` | 2 | T4 | 16 GB | `pcie` | `spot` | `$0.15` |
| `gpu-l4-spot-1` | 4 | L4 | 24 GB | `pcie` | `spot` | `$0.28` |
| `gpu-l4-od-1` | 4 | L4 | 24 GB | `pcie` | `on-demand` | `$0.70` |
| `gpu-a100-res-1` | 4 | A100 | 40 GB | `nvlink` | `reserved` | `$1.60` |
| `gpu-a100-od-1` | 8 | A100 | 80 GB | `nvlink` | `on-demand` | `$2.80` |
| `gpu-h100-od-1` | 8 | H100 | 80 GB | `nvswitch` | `on-demand` | `$3.90` |

### Functional Scenarios (Automated Go or Shell Assertions)
1. **Scenario 1 — Cost + Bin-Packing + Graceful Spillover:**
   - Create a 5-replica Deployment (`1 GPU`, `min-vram: 24`, `spot-policy: preferred`, `cost-profile: cheapest`).
   - **Assert:** Replicas 1–4 pack onto `gpu-l4-spot-1` (skipping `gpu-t4-spot-1` due to VRAM); replica 5 spills over to `gpu-l4-od-1` (never landing on A100/H100).
2. **Scenario 2 — Anti-Fragmentation + Multi-GPU Topology:**
   - With Scenario 1 still running, create a 4-GPU Deployment (`min-vram: 80`, `topology: nvlink`, `spot-policy: forbidden`, `cost-profile: performance`).
   - **Assert:** Lands on `gpu-h100-od-1` (`nvswitch` beats `nvlink` under `performance`), whereas the same pod with `cost-profile: cheapest` lands on `gpu-a100-od-1` (`$2.80` vs `$3.90`).
3. **Scenario 3 — Reserved vs. On-Demand Preference:**
   - Create a 1-GPU Deployment (`min-vram: 40`, `spot-policy: forbidden`, `cost-profile: balanced`).
   - **Assert:** Lands on `gpu-a100-res-1` (cheaper + `reserved` tier).
4. **Scenario 4 — Unschedulable Diagnostics:**
   - Create a Pod with `min-vram-gb: "160"` and a Pod with `topology: "invalid"`.
   - **Assert:** Both remain `Pending`, and Pod `FailedScheduling` events contain our clear `gsched` rejection messages.
5. **Scenario 5 — Non-GPU Pod Isolation:**
   - Create a CPU-only Pod with `schedulerName: gsched` and a non-GPU KWOK node (`cpu-node-1`).
   - **Assert:** Schedules normally without failing on missing `gsched.io/*` labels.

---

## 5. Execution Workflow

- **During development:** `go test -race ./...` (Unit + lightweight Integration tests on every edit).
- **Milestone verification:** Spin up KWOK cluster, run `gsched --config=config/scheduler-config.yaml`, execute the 5 functional scenarios, verify pod placements & events, tear down.
