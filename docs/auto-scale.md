# Autoscale reconstruction nodes (KEDA)

Scale reconstruction StatefulSet replicas from the DMS task backlog. Workers still **claim** tasks; KEDA only **reads counts**. GPU machines come from the cloud autoscaler after pods go Pending.

```mermaid
flowchart LR
  Jobs["Jobs in DMS"] --> Metrics["GET /v1/metrics"]
  Metrics --> KEDA["KEDA ScaledObject"]
  KEDA --> Pods["StatefulSet replicas"]
  Pods --> Cloud["GPU node pool"]
```

| Layer | Role |
|-------|------|
| DMS | `GET /v1/metrics` (Prometheus text, `dms_tasks_scale`) |
| KEDA | Scales pod replicas from that metric |
| Cloud | Provisions GPU nodes when pods are Pending (Karpenter / NAP / CAS) |

Helm chart: [`aukilabs/helm-charts` reconstruction-server](https://github.com/aukilabs/helm-charts/tree/main/charts/reconstruction-server) (`keda.enabled`, default **off**).

## How metrics work

Public / community pool (no token):

```http
GET /v1/metrics?mode=public&task_types=/reconstruction/local-refinement/v1&task_types=/reconstruction/global-refinement/v1&status=queued&status=leased&status=running
```

Dedicated / client pool (org from PAT metadata):

```http
GET /v1/metrics?mode=dedicated&task_types=...&status=queued&status=leased&status=running
Authorization: Bearer <org-level Zitadel SA PAT>
```

| Rule | Behavior |
|------|----------|
| `mode` | Required: `public` and/or `dedicated` |
| Public | No auth |
| Dedicated | Bearer org SA PAT; org = introspected `auki-api-organization` |
| Secret | Put the PAT in a Kubernetes Secret as `DMS_TOKEN` (shared by replicas of one release) |
| KEDA trigger | `metrics-api`, `format: prometheus`, `valueLocation: dms_tasks_scale`, `targetValue: "1"` |

Default reconstruction `task_types`: `/reconstruction/local-refinement/v1`, `/reconstruction/global-refinement/v1`.

## Prerequisites (all clouds)

1. Kubernetes cluster with NVIDIA device plugin (or cloud GPU add-on) so pods can request `nvidia.com/gpu: 1`.
2. [KEDA](https://keda.sh/) installed (example):

```bash
helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace
```

3. Helm chart repo:

```bash
helm repo add auki https://charts.aukiverse.com
helm repo update
```

4. Node registration secrets for each ordinal you may scale to (`REG_SECRET`, `SECP256K1_PRIVHEX`) via chart `secretPool` (see [deployment.md](deployment.md) and the chart README). `secretPool.size` must be ≥ `keda.maxReplicaCount`.

5. DMS metrics URL reachable from the cluster (usually `https://dms.auki.network/v1/metrics`). For dedicated mode, mint an org SA PAT and store it as `DMS_TOKEN`.

## Chart values (shared)

| Overlay | Mode |
|---------|------|
| Chart `values.keda-public.yaml` | `mode=public`, no bearer |
| Chart `values.keda-dedicated.yaml` | `mode=dedicated` + Secret `DMS_TOKEN` |

Minimal dedicated example:

```yaml
replicaCount: 0

secretPool:
  enabled: true
  size: 3
  namePrefix: reconstruction-server-std-

extraEnvMap:
  DMS_BASE_URL: https://dms.auki.network/v1
  DDS_BASE_URL: https://dds.auki.network

resources:
  limits:
    nvidia.com/gpu: 1
  requests:
    nvidia.com/gpu: 1

keda:
  enabled: true
  dmsMetricsUrl: https://dms.auki.network/v1/metrics
  modes:
    - dedicated
  minReplicaCount: 0
  maxReplicaCount: 3
  metricsTokenSecret:
    name: reconstruction-server-std-0
    key: DMS_TOKEN
```

Install:

```bash
helm upgrade --install reconstruction-server auki/reconstruction-server \
  -f values.yaml \
  -f values.keda-dedicated.yaml \
  --set keda.dmsMetricsUrl=https://dms.auki.network/v1/metrics \
  --namespace reconstruction --create-namespace
```

Verify:

```bash
kubectl get scaledobject -n reconstruction
kubectl get hpa -n reconstruction
kubectl logs -n keda -l app=keda-operator --tail=50
```

Expect `dms_tasks_scale` > 0 → replicas rise; idle cooldown → scale toward `minReplicaCount`.

---

## AWS (EKS + Karpenter)

### Goal

KEDA scales pods; **Karpenter** launches GPU nodes when those pods are unschedulable.

### 1. Cluster pieces

- EKS cluster with Karpenter installed and a GPU `NodePool` / `EC2NodeClass` (AMI with NVIDIA drivers, or AL2023 + device plugin).
- VPC CNI / network policy: allow KEDA operator API access and egress from recon pods to DMS/DDS.

Example NodePool sketch (adjust instance types and taints to match your account):

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: gpu-recon
spec:
  template:
    spec:
      taints:
        - key: dedicated
          value: karpenterGPU
          effect: NoSchedule
      requirements:
        - key: karpenter.k8s.aws/instance-gpu-count
          operator: Gt
          values: ["0"]
      nodeClassRef:
        group: karpenter.k8s.aws
        kind: EC2NodeClass
        name: gpu
  limits:
    cpu: "100"
```

Chart tolerations must match the taint:

```yaml
tolerations:
  - key: dedicated
    value: karpenterGPU
    effect: NoSchedule
```

### 2. Install KEDA + recon chart

Follow **Prerequisites** and **Chart values** above. Use public or dedicated overlay.

### 3. Prove the path

1. Submit reconstruction jobs so DMS `dms_tasks_scale` > 0.
2. Confirm ScaledObject / HPA desired replicas increase.
3. Confirm Pending GPU pods → Karpenter provisions a node → pods become Running.
4. When backlog drains, KEDA cools down; empty GPU nodes are consolidated by Karpenter per your expiry settings.

### AWS checklist

| Step | Done when |
|------|-----------|
| Karpenter GPU NodePool | GPU pods schedule without manual nodes |
| Device plugin | `nvidia.com/gpu` allocatable on nodes |
| KEDA | `ScaledObject` Ready |
| Helm `keda.enabled` | Replicas track backlog |
| Egress to DMS/DDS | Claims and metrics succeed |

---

## Azure (AKS + Node Auto-Provisioning)

### Goal

KEDA scales pods; **AKS Node Auto-Provisioning (NAP)** (or a GPU node pool + cluster autoscaler) adds GPU VMs.

### 1. Cluster pieces

- AKS with NAP enabled, or a dedicated GPU node pool with autoscaling.
- NVIDIA device plugin / AKS GPU support for your SKU (for example `Standard_NC*` / `Standard_ND*`).
- Optional taint on the GPU pool; mirror it in chart `tolerations` / `nodeSelector`.

Example values for an AKS GPU pool label:

```yaml
nodeSelector:
  agents.azure.com/sku: gpu

tolerations:
  - key: sku
    value: gpu
    effect: NoSchedule

resources:
  limits:
    nvidia.com/gpu: 1
  requests:
    nvidia.com/gpu: 1
```

### 2. Install KEDA + recon chart

Same as the shared section. Prefer Azure Key Vault CSI or sealed secrets for `REG_SECRET` / `SECP256K1_PRIVHEX` / `DMS_TOKEN` instead of plain literals in Git.

### 3. Prove the path

1. Drive DMS backlog (`mode=public` or `dedicated`).
2. Watch `kubectl get scaledobject,hpa,pods -n reconstruction`.
3. Confirm NAP / node pool scales out when pods are Pending on `nvidia.com/gpu`.
4. Confirm scale-in after cooldown when the metric returns to zero.

### Azure checklist

| Step | Done when |
|------|-----------|
| NAP or GPU pool autoscaler | Pending GPU pods get nodes |
| GPU driver / device plugin | `nvidia-smi` works in the pod |
| KEDA | Operator healthy in `keda` |
| Helm overlays | Public or dedicated metrics scrape OK |
| Network | Outbound HTTPS to DMS/DDS |

---

## GCP (GKE + CAS / Node Auto-Provisioning)

### Goal

KEDA scales pods; **GKE Cluster Autoscaler** or **Node Auto-Provisioning** adds GPU node group capacity.

### 1. Cluster pieces

- GKE Standard or Autopilot (GPU rules differ — Standard + GPU node pool is the usual path for this chart).
- GPU node pool (for example NVIDIA L4 / T4) with autoscaling enabled, or NAP with GPU constraints.
- Install the [GKE GPU device plugin](https://cloud.google.com/kubernetes-engine/docs/how-to/gpus) if not already managed.

Example scheduling:

```yaml
nodeSelector:
  cloud.google.com/gke-accelerator: nvidia-l4

tolerations:
  - key: nvidia.com/gpu
    operator: Exists
    effect: NoSchedule

resources:
  limits:
    nvidia.com/gpu: 1
  requests:
    nvidia.com/gpu: 1
```

### 2. Install KEDA + recon chart

Same shared install. Ensure Workload Identity / Secret Manager bindings if you inject node credentials that way.

### 3. Prove the path

1. Create backlog on DMS.
2. Confirm KEDA raises StatefulSet replicas.
3. Confirm CAS/NAP adds GPU nodes for Pending pods.
4. Confirm scale-down path (KEDA → fewer pods → underutilized nodes removed per autoscaler settings).

### GCP checklist

| Step | Done when |
|------|-----------|
| GPU node pool or NAP | GPU Pending pods schedule |
| Accelerator labels / taints match values | Pods land on GPU nodes |
| KEDA | `ScaledObject` Ready |
| Helm `keda.dmsMetricsUrl` | Scrape succeeds from the cluster |
| Firewall / Private Google Access | DMS/DDS HTTPS works |

---

## Public vs dedicated

| Mode | Auth | When to use |
|------|------|-------------|
| `public` | None | Community / Auki-managed shared pool |
| `dedicated` | Bearer `DMS_TOKEN` (org SA PAT) | Customer cluster; only that org’s backlog |

Do not put a shared static token allowlist on DMS for community. Dedicated org scoping comes from Zitadel metadata on the PAT.

## Limits and follow-ups

- Chart default `keda.maxReplicaCount` is **5**; set lower for cost control.
- Scale-from-zero cold start includes image pull + model load — model cache PVC is a separate optimization.
- Splatter can use the same KEDA pattern with `task_types=/splatter/colmap/v1` on a splatter Deployment/StatefulSet.
