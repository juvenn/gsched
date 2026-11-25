#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="gsched"
STATE_DIR=".local"
KUBECONFIG_PATH="${STATE_DIR}/${CLUSTER_NAME}.kubeconfig"
SCHEDULER_LOG="${STATE_DIR}/${CLUSTER_NAME}-scheduler.log"
SCHEDULER_PID=""
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"

cleanup() {
  if [[ "${KEEP_CLUSTER}" == "1" ]]; then
    echo ""
    echo "==> KEEP_CLUSTER=1 set; leaving KWOK cluster and gsched (PID ${SCHEDULER_PID}) running."
    echo "    Play with:  export KUBECONFIG=${PWD}/${KUBECONFIG_PATH}"
    echo "                kubectl get nodes -L gsched.io/gpu-model,gsched.io/gpu-vram-gb,gsched.io/interconnect,gsched.io/pricing-tier"
    echo "                kubectl get pods -o wide"
    echo "    Logs:       ${SCHEDULER_LOG}"
    echo "    Teardown:   kill ${SCHEDULER_PID} && kwokctl delete cluster --name ${CLUSTER_NAME}"
    return 0
  fi
  if [[ -n "${SCHEDULER_PID}" ]]; then
    kill "${SCHEDULER_PID}" 2>/dev/null || true
  fi
  kwokctl delete cluster --name "${CLUSTER_NAME}" >/dev/null 2>&1 || true
  rm -f "${KUBECONFIG_PATH}"
}
trap cleanup EXIT

command -v kwokctl >/dev/null 2>&1 || { echo "ERROR: kwokctl not found (install via: brew install kwok)"; exit 1; }
command -v kubectl >/dev/null 2>&1 || { echo "ERROR: kubectl not found"; exit 1; }

echo "==> Building gsched binary..."
mkdir -p bin "${STATE_DIR}"
go build -o bin/gsched ./cmd/gsched

echo "==> Creating KWOK cluster ${CLUSTER_NAME}..."
kwokctl delete cluster --name "${CLUSTER_NAME}" >/dev/null 2>&1 || true
kwokctl create cluster --name "${CLUSTER_NAME}"
kwokctl get kubeconfig --name "${CLUSTER_NAME}" > "${KUBECONFIG_PATH}"
export KUBECONFIG="${KUBECONFIG_PATH}"

echo "==> Applying simulated heterogeneous GPU nodes..."
kubectl apply -f manifests/kwok/nodes.yaml
kubectl wait --for=condition=Ready node --all --timeout=30s

echo "==> Starting gsched against KWOK cluster..."
RUNTIME_CONFIG="${STATE_DIR}/${CLUSTER_NAME}-scheduler-config.yaml"
{
  cat config/scheduler-config.yaml
  echo "clientConnection:"
  echo "  kubeconfig: ${PWD}/${KUBECONFIG_PATH}"
} > "${RUNTIME_CONFIG}"

GSCHED_REBALANCE_ENABLED=true \
GSCHED_REBALANCE_INTERVAL=2s \
GSCHED_MIN_POD_AGE=0s \
GSCHED_COOLDOWN=0s \
./bin/gsched \
  --config="${RUNTIME_CONFIG}" \
  --secure-port=0 \
  --v=3 >"${SCHEDULER_LOG}" 2>&1 &
SCHEDULER_PID=$!
sleep 2

if ! kill -0 "${SCHEDULER_PID}" 2>/dev/null; then
  echo "ERROR: gsched exited prematurely. Log:"
  cat "${SCHEDULER_LOG}"
  exit 1
fi

wait_for_pod_scheduled() {
  local selector="$1"
  local expected="$2"
  for _ in $(seq 1 30); do
    local count
    count=$(kubectl get pods -l "${selector}" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c '[^[:space:]]' || true)
    if [[ "${count}" -eq "${expected}" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: timed out waiting for ${expected} pods matching ${selector} to schedule"
  kubectl get pods -o wide
  exit 1
}

echo "==> Scenario 1: Cost + Bin-Packing + Graceful Spillover (5x llama-8b-api)"
kubectl apply -f manifests/examples/llama-8b-api.yaml
wait_for_pod_scheduled "app=llama-8b-api" 5
l4_spot_count=$(kubectl get pods -l app=llama-8b-api -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c '^gpu-l4-spot-1$' || true)
l4_od_count=$(kubectl get pods -l app=llama-8b-api -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c '^gpu-l4-od-1$' || true)
if [[ "${l4_spot_count}" -ne 4 || "${l4_od_count}" -ne 1 ]]; then
  echo "FAIL Scenario 1: expected 4 on gpu-l4-spot-1 and 1 on gpu-l4-od-1, got spot=${l4_spot_count}, od=${l4_od_count}"
  kubectl get pods -l app=llama-8b-api -o wide
  exit 1
fi
echo "PASS Scenario 1 (4x gpu-l4-spot-1, 1x gpu-l4-od-1)"

echo "==> Scenario 2: Anti-Fragmentation + Multi-GPU Topology (llama-70b-prod performance)"
kubectl apply -f manifests/examples/llama-70b-prod.yaml
wait_for_pod_scheduled "app=llama-70b-prod" 1
node_70b=$(kubectl get pods -l app=llama-70b-prod -o jsonpath='{.items[0].spec.nodeName}')
if [[ "${node_70b}" != "gpu-h100-od-1" ]]; then
  echo "FAIL Scenario 2: expected gpu-h100-od-1, got ${node_70b}"
  exit 1
fi
echo "PASS Scenario 2 (landed on ${node_70b})"

echo "==> Scenario 3: Reserved vs On-Demand Preference (40GB VRAM, balanced)"
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: reserved-test
  labels:
    app: reserved-test
  annotations:
    gsched.io/min-vram-gb: "40"
    gsched.io/spot-policy: "forbidden"
    gsched.io/cost-profile: "balanced"
spec:
  schedulerName: gsched
  containers:
    - name: vllm
      image: vllm/vllm-openai:latest
      resources:
        limits:
          nvidia.com/gpu: "1"
        requests:
          nvidia.com/gpu: "1"
EOF
wait_for_pod_scheduled "app=reserved-test" 1
node_res=$(kubectl get pod reserved-test -o jsonpath='{.spec.nodeName}')
if [[ "${node_res}" != "gpu-a100-res-1" ]]; then
  echo "FAIL Scenario 3: expected gpu-a100-res-1, got ${node_res}"
  exit 1
fi
echo "PASS Scenario 3 (landed on ${node_res})"

echo "==> Scenario 4: Unschedulable Diagnostics (impossible VRAM)"
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: impossible-vram
  annotations:
    gsched.io/min-vram-gb: "160"
spec:
  schedulerName: gsched
  containers:
    - name: vllm
      image: vllm/vllm-openai:latest
      resources:
        limits:
          nvidia.com/gpu: "1"
        requests:
          nvidia.com/gpu: "1"
EOF
sleep 3
phase_imp=$(kubectl get pod impossible-vram -o jsonpath='{.status.phase}')
event_msg=$(kubectl get events --field-selector involvedObject.name=impossible-vram -o jsonpath='{.items[*].message}')
if [[ "${phase_imp}" != "Pending" ]] || [[ "${event_msg}" != *"VRAM"* ]]; then
  echo "FAIL Scenario 4: phase=${phase_imp}, events=${event_msg}"
  exit 1
fi
echo "PASS Scenario 4 (Pending with VRAM rejection reason)"

echo "==> Scenario 5: Non-GPU Pod Isolation"
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: cpu-only-nginx
  labels:
    app: cpu-only-nginx
spec:
  schedulerName: gsched
  containers:
    - name: nginx
      image: nginx:alpine
EOF
wait_for_pod_scheduled "app=cpu-only-nginx" 1
node_cpu=$(kubectl get pod cpu-only-nginx -o jsonpath='{.spec.nodeName}')
echo "PASS Scenario 5 (non-GPU pod scheduled on ${node_cpu})"

echo "==> Scenario 6: Live Cost Rebalancing (spillover pod moves when new Spot node joins)"
# Delete Pending impossible-vram pod so the rebalancer's Pending-GPU-pod rollout gate clears.
kubectl delete pod impossible-vram --wait=false >/dev/null 2>&1 || true
kubectl wait --for=delete pod/impossible-vram --timeout=15s >/dev/null 2>&1 || true

# Add a new cheap L4 Spot node ($0.28/GPU-hr); the 5th llama-8b-api replica on gpu-l4-od-1 ($0.70)
# should be evicted by gsched's embedded rebalancer and rescheduled by gsched onto gpu-l4-spot-2.
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Node
metadata:
  name: gpu-l4-spot-2
  annotations:
    kwok.x-k8s.io/node: fake
    gsched.io/cost-per-gpu-hour: "0.28"
  labels:
    type: kwok
    gsched.io/gpu-model: "L4"
    gsched.io/gpu-vram-gb: "24"
    gsched.io/interconnect: "pcie"
    gsched.io/pricing-tier: "spot"
status:
  allocatable:
    cpu: "32"
    memory: 128Gi
    pods: "110"
    nvidia.com/gpu: "4"
  capacity:
    cpu: "32"
    memory: 128Gi
    pods: "110"
    nvidia.com/gpu: "4"
  phase: Running
EOF
kubectl wait --for=condition=Ready node/gpu-l4-spot-2 --timeout=30s

rebalanced=0
for _ in $(seq 1 20); do
  od_count=$(kubectl get pods -l app=llama-8b-api -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c '^gpu-l4-od-1$' || true)
  spot2_count=$(kubectl get pods -l app=llama-8b-api -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c '^gpu-l4-spot-2$' || true)
  if [[ "${od_count}" -eq 0 && "${spot2_count}" -eq 1 ]]; then
    rebalanced=1
    break
  fi
  sleep 1
done
if [[ "${rebalanced}" -ne 1 ]]; then
  echo "FAIL Scenario 6: expected spillover llama-8b-api pod to move from gpu-l4-od-1 to gpu-l4-spot-2"
  kubectl get pods -l app=llama-8b-api -o wide
  tail -n 40 "${SCHEDULER_LOG}"
  exit 1
fi
echo "PASS Scenario 6 (spillover pod rebalanced: gpu-l4-od-1 -> gpu-l4-spot-2; all 5 replicas now on Spot!)"

echo ""
echo "All 6 KWOK functional scenarios PASSED!"
kubectl get pods -o wide
