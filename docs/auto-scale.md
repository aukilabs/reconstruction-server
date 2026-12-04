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

Helm chart: [`auki/reconstruction-server`](https://github.com/aukilabs/helm-charts/tree/main/charts/reconstruction-server) **0.5.1+** on [charts.aukiverse.com](https://charts.aukiverse.com). Put KEDA settings in the **same** `values.yaml` as the rest of the release. Autoscaling is off until you set `keda.enabled: true`.

## Who provides what

| You (client DevOps) | Auki |
|---------------------|------|
| Kubernetes cluster, GPU node autoscaler, KEDA, Helm values | Org-level **DMS metrics token** (`DMS_TOKEN`) for dedicated ScaledObjects |
| Node registration secrets (`REG_SECRET`, `SECP256K1_PRIVHEX`) via [Posemesh Console](https://console.auki.network/) — see [deployment.md](deployment.md) | DMS/DDS endpoints already hosted (`dms.auki.network`, `dds.auki.network`) |
| Outbound HTTPS from the cluster to DMS/DDS | Help validating metrics scrape / mode alignment if scale does not move |

**Dedicated recon servers:** do **not** mint the metrics PAT yourself. Ask your Auki Labs contact for an org-level DMS metrics token (Zitadel service-account PAT bound to your org). Store it only in a Kubernetes Secret as `DMS_TOKEN`.

## How metrics work

Your cluster scrapes DMS for **your org’s** dedicated backlog (DMS also includes that org’s **public** tasks in this response):

```http
GET /v1/metrics?mode=dedicated&task_types=/reconstruction/local-refinement/v1&task_types=/reconstruction/global-refinement/v1&status=queued&status=leased&status=running
Authorization: Bearer <DMS_TOKEN from Auki>
```

| Rule | Behavior |
|------|----------|
| Mode | `dedicated` for a client cluster |
| Auth | Bearer org SA PAT from Auki; org = introspected `auki-api-organization` |
| Scope | Org dedicated **and** same-org public tasks (matches dedicated claim fallback) |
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

1. **Dedicated ScaledObject** (`keda.mode: dedicated`) scales on org dedicated **and** same-org public DMS backlog (no chart/query flag).
2. **Public ScaledObject** (`keda.mode: public`) still watches the global public metric only.
3. **Dedicated workers** claim same-org dedicated + public; **public workers** claim public only.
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

3. Helm chart repo and **chart version 0.5.1** (KEDA support):

```bash
helm repo add auki https://charts.aukiverse.com
helm repo update
helm search repo auki/reconstruction-server --versions | head
```

4. Existing release already has `secretPool` sized for the max replicas you want (chart requires `secretPool.enabled` when KEDA is on). Node registration secrets: [deployment.md](deployment.md) and the [chart README](https://github.com/aukilabs/helm-charts/tree/main/charts/reconstruction-server). Leave `replicaCount` / pool defaults alone except raising `secretPool.size` when you need more capacity.

5. DMS reachable from the cluster (`https://dms.auki.network/v1/metrics`). **Ask Auki** for the org DMS metrics token; store it as `DMS_TOKEN` on a Secret KEDA can read (see **Who provides what**).

Do **not** set `extraEnvMap` `DMS_BASE_URL` / `DDS_BASE_URL` for production — the node already defaults to `https://dms.auki.network/v1` and `https://dds.auki.network`. Use `extraEnvMap` only to point at non-prod endpoints.

## Your values.yaml (KEDA delta only)

Assume the release already matches chart **0.5.1** defaults (including `secretPool` for your nodes). Add only the KEDA keys you must change. Do **not** restate chart defaults such as `keda.dmsMetricsUrl`, `keda.metricsTokenSecret.key` (`DMS_TOKEN`), or `minReplicaCount: 0`.

**Dedicated** client pool:

```yaml
keda:
  enabled: true
  mode: dedicated
  # Optional: omit to let the chart use secretPool.size when maxReplicaCount is 0
  maxReplicaCount: 3
  metricsTokenSecret:
    name: reconstruction-server-dms-token
```

**Public** pool (chart default `mode` is already `public`):

```yaml
keda:
  enabled: true
  # maxReplicaCount: N   # optional; 0 → secretPool.size
```

Create the metrics secret before upgrade (dedicated only). Prefer a **separate** Secret from the per-ordinal pool secrets:

```bash
kubectl create secret generic reconstruction-server-dms-token \
  --from-literal=DMS_TOKEN='...' \
  --namespace reconstruction
```

Install / upgrade on chart **0.5.1**:

```bash
helm upgrade --install reconstruction-server auki/reconstruction-server \
  --version 0.5.1 \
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

Prefer one of:

| Path | When to use |
|------|-------------|
| **GPU node pool + cluster autoscaler** | Simplest; you pick SKU and min/max |
| **NAP** | AKS manages SKU choice; still need GPU-capable NAP profile |

**GPU node pool sketch** (adjust RG, cluster, SKU, and region quotas):

```bash
# Confirm GPU quota in the subscription/region first (NC/ND family).
az aks nodepool add \
  --resource-group <rg> \
  --cluster-name <cluster> \
  --name gpurecon \
  --node-count 0 \
  --enable-cluster-autoscaler \
  --min-count 0 \
  --max-count 3 \
  --node-vm-size Standard_NC4as_T4_v3 \
  --node-taints sku=gpu:NoSchedule \
  --labels sku=gpu \
  --mode User
```

Enable the NVIDIA device plugin / AKS GPU support for that SKU
([AKS GPU docs](https://learn.microsoft.com/en-us/azure/aks/gpu-cluster)).

Mirror the pool labels/taints in the **same** `values.yaml`:

```yaml
nodeSelector:
  sku: gpu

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

If you use **NAP** instead of a fixed pool: enable NAP on the cluster, allow GPU SKUs in the NAP profile, and keep the same `resources` / tolerations so Pending GPU pods still land on NAP-provisioned nodes.

Network: allow egress HTTPS from the reconstruction namespace (and KEDA) to `dms.auki.network` and `dds.auki.network`.

### 2. Install KEDA + recon chart

1. Ask Auki for `DMS_TOKEN` (dedicated metrics).
2. Create Console node secrets per ordinal ([deployment.md](deployment.md)).
3. Follow **Prerequisites** and **Your values.yaml** above (`keda.mode: dedicated`).
4. Prefer Azure Key Vault CSI or sealed secrets for `REG_SECRET` / `SECP256K1_PRIVHEX` / `DMS_TOKEN` instead of plain literals in Git.

### 3. Prove the path

```bash
# Metrics scrape (replace TOKEN); expect dms_tasks_scale in the body when backlog exists.
curl -sS -H "Authorization: Bearer $DMS_TOKEN" \
  'https://dms.auki.network/v1/metrics?mode=dedicated&task_types=/reconstruction/local-refinement/v1&task_types=/reconstruction/global-refinement/v1&status=queued&status=leased&status=running'

kubectl get scaledobject,hpa,pods,nodes -n reconstruction -o wide
kubectl describe scaledobject -n reconstruction
kubectl logs -n keda -l app=keda-operator --tail=100
```

1. Submit **dedicated** reconstruction jobs for your org so DMS backlog > 0.
2. Confirm ScaledObject / HPA desired replicas increase, then pods go Pending on `nvidia.com/gpu`.
3. Confirm the GPU pool / NAP adds nodes and pods become Running.
4. Confirm scale-in after KEDA cooldown when the metric returns to zero (nodes drain per autoscaler settings).

### Azure checklist

| Step | Done when |
|------|-----------|
| GPU quota + pool or NAP | `az aks nodepool list` shows autoscaling GPU pool (or NAP ready) |
| Device plugin | `kubectl describe node` shows `nvidia.com/gpu` allocatable |
| `DMS_TOKEN` from Auki | Manual `curl` to `/v1/metrics` returns 200 |
| KEDA + Helm | `ScaledObject` Ready; replicas track backlog |
| Mode alignment | Workers registered `dedicated`; jobs submitted `dedicated` |
| Network | Outbound HTTPS to DMS/DDS |

---

## GCP (GKE + CAS / Node Auto-Provisioning)

### Goal

KEDA scales pods; **GKE Cluster Autoscaler** (or **Node Auto-Provisioning**) adds GPU node group capacity.

Use **GKE Standard + a GPU node pool** for this chart. Autopilot GPU rules differ; treat Autopilot as advanced / ask Auki before relying on it.

### 1. Cluster pieces

1. Ensure GPU quota (for example NVIDIA L4 / T4) in the project/region.
2. Create an autoscaling GPU node pool (min 0):

```bash
gcloud container node-pools create gpu-recon \
  --cluster <cluster> \
  --region <region> \
  --machine-type g2-standard-8 \
  --accelerator type=nvidia-l4,count=1,gpu-driver-version=default \
  --num-nodes 0 \
  --enable-autoscaling \
  --min-nodes 0 \
  --max-nodes 3 \
  --node-taints nvidia.com/gpu=present:NoSchedule \
  --spot
```

Adjust machine type / accelerator to your SKU. Follow [GKE GPU setup](https://cloud.google.com/kubernetes-engine/docs/how-to/gpus) if the driver DaemonSet is not already managed.

Mirror scheduling in the **same** `values.yaml`:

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

If you use **NAP** instead: enable Node Auto-Provisioning with GPU constraints that can satisfy `nvidia.com/gpu: 1`, and keep the same pod `resources` / tolerations.

Firewall / Private Google Access: allow HTTPS from node/pod CIDRs to public DMS/DDS (or your Private Service Connect path if Auki provided one).

### 2. Install KEDA + recon chart

1. Ask Auki for `DMS_TOKEN` (dedicated metrics).
2. Create Console node secrets per ordinal ([deployment.md](deployment.md)).
3. Follow **Prerequisites** and **Your values.yaml** (`keda.mode: dedicated`).
4. Optional: inject secrets via Secret Manager + Workload Identity instead of literal `kubectl create secret`.

### 3. Prove the path

```bash
curl -sS -H "Authorization: Bearer $DMS_TOKEN" \
  'https://dms.auki.network/v1/metrics?mode=dedicated&task_types=/reconstruction/local-refinement/v1&task_types=/reconstruction/global-refinement/v1&status=queued&status=leased&status=running'

kubectl get scaledobject,hpa,pods,nodes -n reconstruction -o wide
kubectl describe scaledobject -n reconstruction
kubectl logs -n keda -l app=keda-operator --tail=100
```

1. Create **dedicated** backlog on DMS for your org.
2. Confirm KEDA raises StatefulSet replicas → Pending GPU pods.
3. Confirm CAS/NAP adds GPU nodes and pods become Running.
4. Confirm scale-down (KEDA → fewer pods → underutilized nodes removed).

### GCP checklist

| Step | Done when |
|------|-----------|
| GPU quota + node pool or NAP | Pool autoscales 0→N; `nvidia.com/gpu` allocatable |
| Accelerator labels / taints match values | Pods land on GPU nodes |
| `DMS_TOKEN` from Auki | Manual `curl` to `/v1/metrics` returns 200 |
| KEDA + Helm | `ScaledObject` Ready; replicas track backlog |
| Mode alignment | Workers `dedicated`; jobs `dedicated` |
| Egress | DMS/DDS HTTPS works from pods |

---

## Limits and follow-ups

- Requires chart **0.5.1+**. Chart default `secretPool.size` / `keda.maxReplicaCount` are **0**; raise pool size for capacity, then enable KEDA (max `0` falls back to `secretPool.size`).
- Scale-from-zero cold start includes image pull + model load — model cache PVC is a separate optimization.
