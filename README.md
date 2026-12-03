# gsched

**Cost-effective GPU workload scheduler and rebalancer for Kubernetes.**

`gsched` runs alongside `default-scheduler` (`schedulerName: gsched`) to match GPU capabilities, protect high-end `NVLink`/`NVSwitch` hosts from fragmentation, minimize `$/GPU-hr`, and calmly reclaim cheaper Spot/PCIe capacity for multi-replica services — prioritizing **steady, observed progress and bounded disruption** over aggressive optimization.

---

## Suited Scenarios

- **Heterogeneous GPU fleets** (e.g., mixed T4/L4/A10G/A100/H100 across Spot, Reserved, and On-Demand tiers).
- **Single-node GPU workloads (1–8 GPUs per Pod):** Online/batch inference (including single-node Tensor Parallel LLMs), single-node fine-tuning, evaluation jobs, and interactive GPU notebooks.
- **Cost-aware spillover & reclamation:** Pack onto cheap Spot GPUs, spill over to On-Demand during peaks without staying `Pending`, and automatically rebalance multi-replica `Deployment`s back when Spot capacity returns.
- **Anti-fragmentation:** Keep 1-GPU workloads off 8-GPU `NVLink`/`NVSwitch` nodes so large 4–8 GPU workloads always have clean hosts.
- **Clusters up to ~1,000–2,000 GPU nodes** (single binary, Active-Passive HA).

---

## Usage Guide

### 1. Label GPU Nodes

Expose hardware, topology, and pricing metadata on GPU nodes (via your node agent, cloud controller, or node pool template):

```yaml
metadata:
  labels:
    gsched.io/gpu-model: "L4"          # e.g., T4, L4, A100, H100
    gsched.io/gpu-vram-gb: "24"
    gsched.io/interconnect: "pcie"     # pcie | nvlink | nvswitch
    gsched.io/pricing-tier: "spot"     # spot | on-demand | reserved
  annotations:
    gsched.io/cost-per-gpu-hour: "0.28"
```

### 2. Annotate Inference Workloads

Set `schedulerName: gsched` and express requirements with Pod annotations (no CRDs required):

```yaml
spec:
  template:
    metadata:
      annotations:
        gsched.io/min-vram-gb: "24"
        gsched.io/topology: "any"          # any | pcie | nvlink | nvswitch
        gsched.io/spot-policy: "preferred" # forbidden (default) | preferred | required
        gsched.io/cost-profile: "cheapest" # cheapest | balanced (default) | performance
        # gsched.io/rebalance: "false"     # optional: opt out of rebalancing
    spec:
      schedulerName: gsched
      containers:
        - name: vllm
          image: vllm/vllm-openai:latest
          resources:
            limits:
              nvidia.com/gpu: "1"
```

### 3. Deploy & Enable Rebalancing

1. Apply HA RBAC:
   ```bash
   kubectl apply -f manifests/rbac/gsched-rbac.yaml
   ```
2. Build and run `gsched` (2–3 replicas recommended for Active-Passive HA; see [config/scheduler-config.yaml](config/scheduler-config.yaml)):
   ```bash
   go build -o bin/gsched ./cmd/gsched
   ./bin/gsched --config=config/scheduler-config.yaml
   ```
3. To enable the embedded rebalancer, set `GSCHED_REBALANCE_ENABLED=true` on the `gsched` Deployment (start with `GSCHED_DRY_RUN=true` to observe planned evictions via `RebalanceDryRun` Events). Full env reference in [docs/rebalancing.md](docs/rebalancing.md).

### 4. Run Tests

```bash
go test -race ./...                        # Unit tests
go test -tags=e2e -v -count=1 ./test/e2e/  # KWOK E2E suite (requires kwokctl)
```

---

## Trade-Offs & Limitations

- **Active-Passive HA only:** Adding replicas improves availability (~2–15s failover), not scheduling throughput. Clusters beyond ~2,000 GPU nodes should split the rebalancer into a standalone Deployment (see [docs/ha-and-scalability.md](docs/ha-and-scalability.md)).
- **Slow convergence by design:** The rebalancer runs on a calm periodic loop (`10m` default), executes at most **one outstanding rebalance operation cluster-wide** (persisting intent before eviction, waiting for observed workload recovery, then applying a `15m` default etcd-persisted cooldown), and fails closed on control-plane read/write errors.
- **Multi-replica workloads only for rebalancing:** Single-replica (`replicas: 1`), standalone Pods, Pods with `hostPath` or generic `ephemeral` volumes, and Pods sharing a `ReadWriteOnce` PVC with another active Pod are never evicted; eligible PVCs/CSI volumes are validated through `kube-scheduler`'s `VolumeBinding`, `VolumeRestrictions`, `VolumeZone`, and `NodeVolumeLimits` filters before eviction.
- **Single-node workloads only:** Multi-node distributed training / gang scheduling (InfiniBand/RoCE across nodes) and fractional GPU sharing (MIG/MPS/time-slicing) are intentionally out of scope.
- **External node metadata & autoscaling:** `gsched` consumes `gsched.io/*` node labels/annotations and delegates node provisioning to Cluster Autoscaler or Karpenter.

---

## Documentation

- [docs/architecture.md](docs/architecture.md) — Core principles, optimization goals, architecture, and design trade-offs.
- [docs/scheduling.md](docs/scheduling.md) — Full Pod/Node metadata schema, hard filters, scoring model, and worked examples.
- [docs/rebalancing.md](docs/rebalancing.md) — Rebalancer safety guardrails, etcd-persisted cooldown, `GSCHED_*` config, and RBAC.
- [docs/ha-and-scalability.md](docs/ha-and-scalability.md) — HA deployment guide, cluster sizing tiers, and scaling beyond 2,000 GPU nodes.
