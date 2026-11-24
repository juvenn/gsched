# gsched — Kubernetes Lifecycle & Plugin Execution Notes

This note documents how `gsched` participates in the Kubernetes Pod lifecycle, where its event loop lives, how the Scheduling Framework calls into `GPUScheduler`, and how it interacts with other plugins or third-party schedulers.

---

## 1. Watch-Driven Lifecycle (No Direct RPC)

Nothing in Kubernetes calls `gsched` over HTTP/RPC when a Pod is created. Instead, `gsched` is a long-running client watching `kube-apiserver` via Informers:

```text
kubectl apply (Deployment)
       │
       ▼
kube-apiserver (persists Deployment in etcd)
       │
       ▼
kube-controller-manager (creates Pods: nodeName="", schedulerName="gsched")
       │
       │  Watch stream (Informer ADD event)
       ▼
gsched (in-memory Scheduling Cycle → async Binding Cycle)
       │
       │  POST /api/v1/namespaces/<ns>/pods/<name>/binding
       ▼
kube-apiserver (sets pod.spec.nodeName = "<chosen-node>")
       │
       │  Watch stream (nodeName matches this node)
       ▼
kubelet (or kwok-controller) → starts container, sets status.phase = Running
```

- **Coexistence:** Default `kube-scheduler` watches Pods with `schedulerName: default-scheduler`; `gsched` watches Pods with `schedulerName: gsched` (configured in [scheduler-config.yaml](../config/scheduler-config.yaml)).
- **Boundary of responsibility:** Once `DefaultBinder` writes `pod.spec.nodeName`, `gsched` is done with that Pod. Moving already-running Pods (e.g., for cost rebalancing) belongs to a separate **Controller / Descheduler** (Phase 2).

---

## 2. Where the Event Loop Lives

[cmd/gsched/main.go](../cmd/gsched/main.go) compiles the upstream `kube-scheduler` runtime into `bin/gsched` and registers `GPUScheduler` via `app.WithPlugin(plugin.Name, plugin.New)`. Upstream `kube-scheduler` owns:

1. **Pod & Node Informers** (`pkg/scheduler/eventhandlers.go`):
   - Unscheduled Pod handler filters `!assignedPod(pod) && responsibleForPod(pod, sched.Profiles)` and enqueues matching Pods into `SchedulingQueue`.
   - Node handler keeps the in-memory `NodeInfo` cache synchronized on Node add/update/delete.
2. **Main Scheduling Loop** (`pkg/scheduler/scheduler.go`):
   - Runs `go wait.UntilWithContext(ctx, sched.ScheduleOne, 0)`, popping one Pod at a time from `SchedulingQueue`.

---

## 3. Simplified Call Flow Into `GPUScheduler`

Inside `ScheduleOne` (`pkg/scheduler/schedule_one.go`), the framework invokes our plugin methods in [pkg/plugin/gpuscheduler.go](../pkg/plugin/gpuscheduler.go) as follows:

```go
func (sched *Scheduler) ScheduleOne(ctx context.Context) {
    pod := sched.NextPod().Pod
    state := framework.NewCycleState()
    fwk := sched.Profiles[pod.Spec.SchedulerName]

    // Refresh in-memory snapshot of Nodes and allocated GPUs
    sched.Cache.UpdateSnapshot(ctx, sched.nodeInfoSnapshot)
    allNodes := sched.nodeInfoSnapshot.NodeInfos().List()

    // 1. PreFilter (once per Pod)
    //    → GPUScheduler.PreFilter: Skip if nvidia.com/gpu == 0; parse/validate annotations into state
    _, status, _ := fwk.RunPreFilterPlugins(ctx, state, pod)
    if !status.IsSuccess() {
        sched.FailureHandler(pod, status) // emits FailedScheduling event, parks in unschedulableQ
        return
    }

    // 2. Filter (in parallel across allNodes)
    //    → Built-in filters (NodeResourcesFit, TaintToleration, ...) + GPUScheduler.Filter
    feasibleNodes := runFiltersInParallel(ctx, fwk, state, pod, allNodes)
    if len(feasibleNodes) == 0 {
        sched.FailureHandler(pod, FitError)
        return
    }

    // Shortcut: skip scoring entirely if only 1 node passed Filter
    var chosenNode string
    if len(feasibleNodes) == 1 {
        chosenNode = feasibleNodes[0].Node().Name
    } else {
        // 3. PreScore (once per Pod)
        //    → GPUScheduler.PreScore: Skip if nvidia.com/gpu == 0
        fwk.RunPreScorePlugins(ctx, state, pod, feasibleNodes)

        // 4. Score (in parallel across feasibleNodes) + NormalizeScore (once per Pod)
        //    → GPUScheduler.Score records raw metrics into CycleState
        //    → GPUScheduler.NormalizeScore computes relative costScore & weighted 0..100 score
        //    → Framework multiplies by configured weight (10) and sums with other Score plugins
        priorityList, _ := fwk.RunScorePlugins(ctx, state, pod, feasibleNodes)
        chosenNode = selectHighestScoringHost(priorityList)
    }

    // 5. Optimistic Assume (updates in-memory cache immediately so next Pod sees usedGPUs+1)
    sched.assume(pod, chosenNode)

    // 6. Async Binding Cycle (DefaultBinder posts Pod Binding to kube-apiserver)
    go fwk.RunBindPlugins(ctx, state, pod, chosenNode)
}
```

> **Note on `Skip`:** Returning `framework.Skip` from `PreFilter` only skips `Filter` for that plugin. To also skip `Score` and `NormalizeScore` for non-GPU pods, the plugin must implement `PreScore` returning `framework.Skip`.

---

## 4. Interaction With Other Plugins & Third-Party Schedulers

| Pattern | How It Works | Key Implications |
| :--- | :--- | :--- |
| **In-Process Plugins** (compiled into the same binary via `app.WithPlugin`) | Direct synchronous Go method calls inside `fwk.Run*Plugins`. `Filter` is logical AND (short-circuits on first reject); `Score` is a weighted sum across plugins. | Zero IPC overhead and shared `CycleState` / `NodeInfo` cache. **Never do blocking network/DB I/O** in `Filter`/`Score`, as a slow plugin stalls `ScheduleOne`. |
| **Separate Scheduler Binaries** (e.g. `default-scheduler` + `gsched` + `volcano`) | Independent processes; they **do not** call each other. Each Pod routes to one scheduler via `spec.schedulerName`. | Interact only indirectly via `kube-apiserver` Informer caches. Concurrent binds to the last GPU on a node can race unless node pools are partitioned (e.g. via taints) or plugins are compiled into one binary. |
| **Legacy Scheduler Extenders** (HTTP webhooks) | Synchronous HTTP POST calls (`Filter`, `Prioritize`) from `kube-scheduler` to an external service. | Largely superseded by in-process Framework Plugins due to serialization/network latency and inability to share `CycleState`. |
