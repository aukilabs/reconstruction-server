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

Helm chart: [`auki/reconstruction-server`](https://github.com/aukilabs/helm-charts/tree/main/charts/reconstruction-server) on [charts.aukiverse.com](https://charts.aukiverse.com). Put all settings in **one** `values.yaml`. Autoscaling is off until you set `keda.enabled: true`.

## How metrics work

Your cluster scrapes DMS for **your org’s** dedicated backlog:

```http
GET /v1/metrics?mode=dedicated&include_same_org_public=true&task_types=/reconstruction/local-refinement/v1&task_types=/reconstruction/global-refinement/v1&status=queued&status=leased&status=running
Authorization: Bearer <org-level Zitadel SA PAT>
```

| Rule | Behavior |
|------|----------|
| Mode | `dedicated` for a client cluster |
| Auth | Bearer org SA PAT; org = introspected `auki-api-organization` |
| Secret | Store the PAT in a Kubernetes Secret as `DMS_TOKEN` (same secret can hold node creds) |
| KEDA trigger | Reads Prometheus gauge `dms_tasks_scale` (one replica per runnable task by default) |

Default reconstruction `task_types`: `/reconstruction/local-refinement/v1`, `/reconstruction/global-refinement/v1`.

## Mode alignment (required)

KEDA and job submission still key off `public` vs `dedicated` metrics/pools. Claim rules are **not** a strict 1:1 with worker `node_mode`.

| Piece | Role |
|-------|------|
| Job / estimate / create | Task `mode` (`public` or `dedicated`) |
| ScaledObject | `keda.mode` → DMS `GET /v1/metrics?mode=…` (scales that backlog) |
| Reconstruction pods | DDS access token claim `node_mode` (who may claim what) |

### Claim rules (DMS)

| Worker `node_mode` | Can claim |
|--------------------|-----------|
| `public` | `public` tasks only |
| `dedicated` | Same-org `dedicated` tasks **and** same-org `public` tasks (dedicated preferred in claim order) |

Robots / `require_dedicated_task` paths stay dedicated-only (no public fallback).

### Autoscaling rules

1. **Scale the backlog you care about** → ScaledObject `keda.mode` must match that job’s `mode` (wrong mode → wrong metric; scale-from-zero for that backlog will not work).
2. **Dedicated workers + dedicated jobs** → use dedicated ScaledObject + `node_mode=dedicated` (normal dedicated path).
3. **Dedicated workers may run same-org public tasks** (claim fallback). To **scale from zero** on that backlog too, set Helm `keda.includeSameOrgPublic: true` (DMS `include_same_org_public=true` on the dedicated metrics URL). Without it, a dedicated ScaledObject only sees dedicated tasks.
4. **Public workers cannot claim dedicated tasks.** Dedicated jobs + public-only workers → claims miss; GPUs (if scaled on the wrong pool) waste until DMS unavailable grace (`UNAVAILABLE_TASK_GRACE_SECONDS`).

Example failure: dedicated jobs + dedicated ScaledObject, but pods mint **public** DDS tokens → replicas rise, claims miss, GPUs waste until grace.

Use matching overlays for the pool you scale (`values.keda-public.yaml` / `values.keda-dedicated.yaml`) and register workers with the `node_mode` that matches who should take that backlog (dedicated workers can also absorb same-org public work).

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

4. Node registration secrets for each ordinal you may scale to (`REG_SECRET`, `SECP256K1_PRIVHEX`) via chart `secretPool` (see [deployment.md](deployment.md) and the chart README). Chart defaults: `replicaCount: 0`, `secretPool.size: 0`. Set `keda.maxReplicaCount` to the same value as `secretPool.size`.

5. DMS reachable from the cluster (`https://dms.auki.network/v1/metrics`). Mint an org SA PAT and store it as `DMS_TOKEN` on a Secret KEDA can read.

## Your values.yaml

Use a **single** values file for the release. Example:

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
  mode: dedicated
  includeSameOrgPublic: true
  minReplicaCount: 0
  maxReplicaCount: 3
  metricsTokenSecret:
    name: reconstruction-server-std-0
    key: DMS_TOKEN
```

Create secrets before install (one per ordinal you may scale to). Include `DMS_TOKEN` on the secret named in `keda.metricsTokenSecret.name`:

```bash
kubectl create secret generic reconstruction-server-std-0 \
  --from-literal=REG_SECRET='...' \
  --from-literal=SECP256K1_PRIVHEX='...' \
  --from-literal=DMS_TOKEN='...' \
  --namespace reconstruction
```

Install with that one file:

```bash
helm upgrade --install reconstruction-server auki/reconstruction-server \
  -f values.yaml \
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

Add matching scheduling to the **same** `values.yaml`:

```yaml
tolerations:
  - key: dedicated
    value: karpenterGPU
    effect: NoSchedule
```

### 2. Install KEDA + recon chart

Follow **Prerequisites** and **Your values.yaml** above.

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
- Optional taint on the GPU pool; mirror it in the same `values.yaml` via `tolerations` / `nodeSelector`.

Example additions for an AKS GPU pool:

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

1. Drive your org’s dedicated DMS backlog.
2. Watch `kubectl get scaledobject,hpa,pods -n reconstruction`.
3. Confirm NAP / node pool scales out when pods are Pending on `nvidia.com/gpu`.
4. Confirm scale-in after cooldown when the metric returns to zero.

### Azure checklist

| Step | Done when |
|------|-----------|
| NAP or GPU pool autoscaler | Pending GPU pods get nodes |
| GPU driver / device plugin | `nvidia-smi` works in the pod |
| KEDA | Operator healthy in `keda` |
| Single `values.yaml` | Metrics scrape with `DMS_TOKEN` succeeds |
| Network | Outbound HTTPS to DMS/DDS |

---

## GCP (GKE + CAS / Node Auto-Provisioning)

### Goal

KEDA scales pods; **GKE Cluster Autoscaler** or **Node Auto-Provisioning** adds GPU node group capacity.

### 1. Cluster pieces

- GKE Standard or Autopilot (GPU rules differ — Standard + GPU node pool is the usual path for this chart).
- GPU node pool (for example NVIDIA L4 / T4) with autoscaling enabled, or NAP with GPU constraints.
- Install the [GKE GPU device plugin](https://cloud.google.com/kubernetes-engine/docs/how-to/gpus) if not already managed.

Example scheduling in the same `values.yaml`:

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

1. Create backlog on DMS for your org.
2. Confirm KEDA raises StatefulSet replicas.
3. Confirm CAS/NAP adds GPU nodes for Pending pods.
4. Confirm scale-down path (KEDA → fewer pods → underutilized nodes removed per autoscaler settings).

### GCP checklist

| Step | Done when |
|------|-----------|
| GPU node pool or NAP | GPU Pending pods schedule |
| Accelerator labels / taints match values | Pods land on GPU nodes |
| KEDA | `ScaledObject` Ready |
| `keda.dmsMetricsUrl` + `DMS_TOKEN` | Scrape succeeds from the cluster |
| Firewall / Private Google Access | DMS/DDS HTTPS works |

---

## Limits and follow-ups

- Chart default `secretPool.size` / `keda.maxReplicaCount` are **0**; set both to the same positive size when enabling the pool / KEDA.
- Scale-from-zero cold start includes image pull + model load — model cache PVC is a separate optimization.
