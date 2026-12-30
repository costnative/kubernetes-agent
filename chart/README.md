# Costnative Kubernetes agent

Installs the Costnative agent, which reports a cluster's resource usage to Costnative so the cost
of its nodes can be allocated to namespaces, workloads and labels. One agent per cluster, one pod
per agent. The full guide is at <https://docs.costnative.com/connect/kubernetes>.

## Prerequisites

- Kubernetes 1.31 or later and Helm 3.14 or later.
- Outbound HTTPS from the cluster to `https://api.costnative.com`, directly or through
  `proxy.url`.
- No metrics-server: the agent reads each kubelet's `/metrics/resource` endpoint itself.

## Install

1. **Add the cluster.** In Costnative, open **Settings**, **Integrations**, **Kubernetes**, and
   choose **Add cluster**. Give it a cluster ID, unique in your organization: 1 to 63 letters,
   digits, `.`, `_` or `-`, starting with a letter or digit. Costnative shows the cluster's token
   once. It reports for that cluster and nothing else, so a leaked token can neither post for
   another cluster nor read anything. **New token** in the cluster's row menu issues another.
2. **Install the chart** with that token, and with the value your cluster needs from the table below.
   Paste the token at the silent prompt and press Enter, so it never sits in a command line or your
   shell history. The agent reads its cluster from the token at start and
   exits with the reason in its log when the token is refused or is not a cluster token. It keeps
   that cluster on its volume, so a later start while Costnative is unreachable reports for it at
   once. A first start that cannot reach Costnative collects usage and holds it until the API
   answers.

   ```bash
   read -rs COSTNATIVE_CLUSTER_TOKEN
   helm upgrade -n costnative costnative-agent oci://ghcr.io/costnative/charts/costnative-agent --install --create-namespace \
     --set clusterToken="${COSTNATIVE_CLUSTER_TOKEN:?run read -rs COSTNATIVE_CLUSTER_TOKEN first}"
   ```

| Where the cluster runs | Value | Why |
|---|---|---|
| **Azure AKS** | `kubelet.addressTypes={InternalIP}` | Its kubelets are often not reachable at their default address. |
| **OpenShift** | `podSecurityContext.runAsUser`, `runAsGroup` and `fsGroup` set to `null` | The chart asks for user and group 1000, which OpenShift refuses. Without them it assigns the namespace's own IDs. |
| **Talos, kubeadm or kind** | `kubelet.insecureSkipVerify=true` | Their kubelets serve self-signed certificates. |
| EKS, GKE, k3s, RKE2 and other clusters | None | Kubelet certificate verification stays on. |

Add each value with a `--set` of its own, such as `--set podSecurityContext.runAsUser=null`.

The first report arrives about two minutes after the pod starts, and the cluster's last report then
shows under **Settings**, **Integrations**, **Kubernetes**.

To keep the token out of Helm values, store it in a Secret and point the chart at it:

```bash
read -rs COSTNATIVE_CLUSTER_TOKEN
kubectl create namespace costnative
kubectl -n costnative create secret generic costnative-token --from-literal=token="${COSTNATIVE_CLUSTER_TOKEN:?run read -rs COSTNATIVE_CLUSTER_TOKEN first}"
helm upgrade -n costnative costnative-agent oci://ghcr.io/costnative/charts/costnative-agent --install --create-namespace \
  --set existingSecret.name=costnative-token
```

Rendering fails when a value is not one the chart knows, such as a misspelt key or a polling
interval the agent does not support (`values.schema.json` lists them), when `proxy.url` carries
credentials or is set beside `proxy.existingSecret`, when that Secret's name or key is set without
the other, when `caBundle` names both a ConfigMap and a Secret, when `serviceAccount.name` is the
kubelet account's name (**What the agent reads and sends**), or when neither `clusterToken` nor
`existingSecret.name` is set.

## Rotate the token

A cluster token does not expire. It stops working when it is revoked, or when the account that
minted it is disabled or deleted; the API then refuses it with 401, the agent keeps its reports
and retries, and after its next restart it exits at start. Replace it whenever it may have leaked, and before the
account that minted it leaves.

1. In Costnative, open **Settings**, **Integrations**, **Kubernetes**, and choose **New token** in
   the cluster's row menu. Earlier tokens keep working until revoked.
2. Give it to the agent, which reads the token from the mounted Secret before each request, so a new
   one reaches a running agent within about two minutes, with no restart. With `clusterToken`, upgrade
   the release with the new value, and the chart rewrites its Secret. Values a newer chart adds take
   their defaults, which needs Helm 3.14 or newer:

   ```bash
   read -rs COSTNATIVE_CLUSTER_TOKEN
   helm upgrade -n costnative costnative-agent oci://ghcr.io/costnative/charts/costnative-agent --reset-then-reuse-values \
     --set clusterToken="${COSTNATIVE_CLUSTER_TOKEN:?run read -rs COSTNATIVE_CLUSTER_TOKEN first}"
   ```

   With `existingSecret.name`, replace the token in that Secret:

   ```bash
   read -rs COSTNATIVE_CLUSTER_TOKEN
   kubectl -n costnative create secret generic costnative-token \
     --from-literal=token="${COSTNATIVE_CLUSTER_TOKEN:?run read -rs COSTNATIVE_CLUSTER_TOKEN first}" --dry-run=client -o yaml | kubectl apply -f -
   ```

3. Check the agent's log for an accepted report after the change, then revoke the old token under **Settings**,
   **API tokens**, with **Revoke token** on its row.

Reports the agent buffered while the token was refused are sent once it runs with the new one.

## Verify the image and the chart

Each release carries a build provenance attestation signed by GitHub, for the image and for the
chart. The GitHub CLI, signed in, checks that the agent's public repository built what you install:

```bash
gh attestation verify oci://ghcr.io/costnative/kubernetes-agent:<version> --repo costnative/kubernetes-agent
gh attestation verify oci://ghcr.io/costnative/charts/costnative-agent:<version> --repo costnative/kubernetes-agent
```

Do it before you mirror the image, because a plain copy leaves the attestation behind.

## Values

Every value up to `extraEnv` configures the agent through one `COSTNATIVE_*` environment variable, and the
[agent README](https://github.com/costnative/kubernetes-agent#configuration) lists them.

| Value | Default | Purpose |
|---|---|---|
| `clusterToken` | `""` | The cluster token. The chart stores it in a Secret it creates. Set it, or `existingSecret.name`. |
| `existingSecret.name`, `existingSecret.key` | `""`, `token` | An existing Secret holding the token, used instead of `clusterToken`. |
| `baseUrl` | `https://api.costnative.com` | Where reports are sent. |
| `pollingInterval` | `60s` | The time between usage samples: `5s`, `10s`, `15s`, `30s` or `60s`. |
| `kubelet.addressTypes` | internal IP, internal DNS, hostname, external IP, external DNS | The node address types tried, in order, to reach each kubelet on port 10250, a list of `InternalIP`, `InternalDNS`, `Hostname`, `ExternalIP` and `ExternalDNS`. |
| `kubelet.insecureSkipVerify` | `false` | Skip verifying kubelet serving certificates, for clusters whose kubelets serve self-signed ones (Talos, kubeadm, kind). |
| `collect.podLabels` | `["*"]` | Pod label keys to send. `*` sends every pod label, and an empty list sends none. |
| `collect.podAnnotations` | `[]` | Pod annotation keys to send, at most 10. An empty list sends none. |
| `collect.namespaceLabels` | `false` | Send each namespace's labels with its pods. Grants `namespaces` `list`. |
| `collect.volumeClaimLabels` | `false` | Send each bound volume's claim labels. Grants `persistentvolumeclaims` `list`. |
| `proxy.url` | `""` | An HTTP proxy for report traffic only, without credentials: rendering fails on a URL with a user or password. |
| `proxy.existingSecret.name`, `proxy.existingSecret.key` | `""`, `""` | An existing Secret and its key holding the proxy's URL, credentials included, used instead of `proxy.url`. Set both or neither. |
| `caBundle.configMap`, `caBundle.secret`, `caBundle.key` | `""`, `""`, `ca.crt` | An existing ConfigMap or Secret, one of the two, and its key holding PEM certificates the agent trusts for report traffic beside the public ones, for a proxy that re-signs TLS. Mounted read-only. |
| `logLevel` | `info` | `debug`, `info`, `warn` or `error`. |
| `extraEnv` | `[]` | Extra environment variables for the agent container. |
| `persistence.enabled` | `true` | Keep the unsent-report buffer, the open window's snapshot, the agent instance ID and the token's cluster on a volume. `false` keeps them in an emptyDir, which loses them when the pod is rescheduled. See **Persistence**. |
| `persistence.size`, `persistence.storageClass` | `1Gi`, `""` | The size and class of the claim the chart creates. An empty class is the cluster's default. |
| `persistence.existingClaim` | `""` | An existing claim in the release's namespace, used instead of one the chart creates. |
| `image.repository`, `image.tag`, `image.digest`, `image.pullPolicy` | `ghcr.io/costnative/kubernetes-agent`, the chart's `appVersion`, the released image's digest, `IfNotPresent` | The agent image. The digest wins over the tag, so what runs is what the release resolved; a mirror that keeps digests keeps it. Setting `image.tag` to another agent, or a mirror that changes digests, also needs `image.digest` set to `""` or to that image's digest. |
| `resources` | requests `50m` CPU and `64Mi`, limit `256Mi` | See **Sizing**. |
| `nodeSelector`, `tolerations`, `affinity`, `priorityClassName` | empty | Scheduling. |
| `podLabels`, `podAnnotations` | `{}` | Added to the agent pod. |
| `dnsConfig` | `{}` | The agent pod's DNS settings, such as nameservers, searches and options, as Kubernetes takes them. |
| `podDisruptionBudget` | `{}` | A PodDisruptionBudget for the agent pod, setting one of `maxUnavailable` and `minAvailable`, a count or a percentage; rendering fails on both. The agent is one pod, so `maxUnavailable: 0`, like `minAvailable: 1`, blocks every drain of its node until the budget is removed. An eviction loses no report while `persistence.enabled` is true. |
| `livenessProbe` | `0`, `30`, `5`, `3` | The timings of the probe on `/healthz`: `initialDelaySeconds`, `periodSeconds`, `timeoutSeconds` and `failureThreshold`, each but the delay 1 or more. Its path and port are fixed. |
| `readinessProbe` | `0`, `10`, `5`, `3` | The same timings for the probe on `/readyz`. |
| `serviceAccount.create`, `serviceAccount.name`, `serviceAccount.annotations` | `true`, the release name, `{}` | The agent's service account. |
| `service.port` | `9010` | Serves `/metrics`, `/healthz` and `/readyz`. |
| `serviceMonitor.enabled`, `serviceMonitor.interval`, `serviceMonitor.labels` | `false`, `60s`, `{}` | A Prometheus Operator ServiceMonitor for `/metrics`. |

[values.yaml](./values.yaml) holds the rest, including the pod and container security contexts.

### Persistence

The chart owns the agent's volume claim. An upgrade that raises `persistence.size` grows it where its
StorageClass allows expansion, and one that sets `persistence.enabled` to `false` deletes it and moves
the agent to an emptyDir. Kubernetes does not let a claim shrink or change its class, so an upgrade
that tries either fails. `helm uninstall` deletes the claim, with any report the agent could not send.
To keep the volume whatever happens to the release, create the claim yourself and name it in
`persistence.existingClaim`: the chart then neither changes nor deletes it.

Before it creates a claim, on an install or on an upgrade that turns persistence on, the chart checks
the cluster's StorageClasses and stops when none would provision it: `persistence.storageClass` names
a class the cluster does not have, or is empty in a cluster with no default class. Such a claim would
stay Pending, and the pod with it, before the agent could log why. Name one of the cluster's classes
(`kubectl get storageclass`), or set `persistence.enabled` to `false`. A render without a cluster,
such as `helm template` or Argo CD, cannot see the classes and is not checked.

An emptyDir survives a container restart but not the pod being rescheduled or deleted. The cluster the
agent kept from its token goes with it, so a rescheduled pod that cannot reach Costnative at start
collects usage and holds it in memory and in the emptyDir until the API answers.

## Sizing

The agent is one pod whatever the size of the cluster; its memory grows with the number of
containers it tracks. Measured in a kind cluster with 61 pods at a 5 second polling interval, the
agent's working set averaged 11.4 MiB with a 12.8 MiB peak, using under 0.001 CPU cores. The
defaults (`64Mi` requested, `256Mi` limit) also hold a cluster at the limits below: the agent's load
test (`make load`), against a fake API server and kubelets with 1,000 nodes, 50,000 realistic
pods and 1,000 persistent volumes, peaks at 165 MiB of Go heap and sends a 53 MiB report, 1.2 MiB
compressed. The chart passes
the container's memory limit to the agent, which keeps its heap under three quarters of it; raise
the limit if the pod is restarted for exceeding it.

Costnative collects clusters of up to 1,000 nodes and 50,000 pods in one hourly report. The 50,000
counts every pod seen on a node during the hour, so short-lived pods such as Job runs count too, and
a pod that moved node counts once per node. The agent does not send a window over these limits: it
logs that the cluster exceeds the size Costnative collects and sets
`costnative_agent_over_supported_size` to 1.

No single pod or volume holds a window back. Of a pod with more than 100 containers in the hour the
agent sends the first 100 by name and counts the rest in `costnative_agent_containers_dropped_total`;
what those use stays in the node's idle cost. Past 50,000 persistent volumes it sends the first by
name and counts the rest in `costnative_agent_volumes_dropped_total`, and a pod mounting more than 32
claims sends its first 32 by name. A pod whose owner's kind or name is longer than 253 characters, or
holds a NUL character, is sent without a controller.

A label or annotation map carries at most 128 entries, with keys of at most 317 characters and
values of at most 1,024 and no NUL character in either. The agent keeps the first 128 entries in key order that fit, drops the
rest, and counts them in `costnative_agent_map_entries_dropped_total`.

## What the agent reads and sends

This runs in your cluster with cluster-wide read access, so you should be able to check what it
does rather than take a claim on trust. The agent source is at
[costnative/kubernetes-agent](https://github.com/costnative/kubernetes-agent), and `api/v1/report.go` there is the
whole wire contract.

**Cluster permissions** (`templates/clusterrole.yaml`, read-only):

| Resource | Verbs | Why |
|---|---|---|
| `nodes`, `pods` | `list`, `watch` | Node shape and the pods running on each node. |
| `persistentvolumes`, `storageclasses` (storage.k8s.io) | `list`, `watch` | Each volume's size, class and cloud disk, to price it and give it to the pods mounting its claim. |
| `persistentvolumeclaims` | `list` | Claim labels, only when `collect.volumeClaimLabels` is true. |
| `namespaces` | `list` | Namespace labels, only when `collect.namespaceLabels` is true. |
| `replicasets` (apps), `jobs` (batch) | `get` | Resolving a pod's ReplicaSet to its Deployment and a Job to its CronJob. |

No write verbs, no `secrets`, no `configmaps`, no `nodes/proxy`.

The agent also reads the API server's version at `/version`, once at start and then hourly. Kubernetes
lets every authenticated client read it, so the role grants nothing for it.

**Kubelet account** (`templates/kubelet-rbac.yaml`): the agent never sends its own token to a
kubelet. The chart creates a second service account, named like the release's resources with
`-kubelet` appended (`costnative-agent-kubelet` for the install above), whose ClusterRole
grants only `get` on `nodes/metrics`: each kubelet's `/metrics/resource` endpoint, container CPU and
memory usage. A Role in the release namespace lets the agent `create` on `serviceaccounts/token`
for that one account, by name, and for no other. The agent requests a token for it valid for an
hour, renews it before it expires, and sends only that token to kubelets.

**What leaves the cluster.** The agent posts one gzip JSON report per window to
`{baseUrl}/v1/kubernetes/reports`. Windows are UTC clock hours, except a first window
that closes about two minutes after start. **Fields** names each row's keys in the report JSON, inside
the array named before the colon.

| Sent | Detail | Fields |
|---|---|---|
| Report header | schema version, cluster ID, agent version, the Kubernetes version the API server's `/version` names, a random agent instance ID kept on the volume, window start and end | `schema_version`, `cluster_id`, `agent_version`, `kubernetes_version`, `agent_instance_id`, `window_start`, `window_end` |
| Unread nodes | for each reason (`tls`, `unreachable`, `unauthorized`, `other`), how many nodes seen in the window the agent could not read at any poll, so their usage is missing; no node name and no error text | `unscraped_nodes` |
| Node identity and shape | name, provider ID, instance type, region, zone, spot flag, seconds observed, CPU and memory capacity, allocatable CPU and memory | `nodes[]`: `name`, `provider_id`, `instance_type`, `region`, `zone`, `spot`, `observed_seconds`, `capacity_cpu_cores`, `capacity_memory_bytes`, `allocatable_cpu_cores`, `allocatable_memory_bytes` |
| Node GPUs | the capacity of each GPU resource of the families `nvidia.com/gpu`, `nvidia.com/gpu.shared`, `nvidia.com/mig-*` and `amd.com/gpu`, and **only** the GPU Feature Discovery labels `nvidia.com/mig.strategy`, `nvidia.com/gpu.product`, `nvidia.com/gpu.count`, `nvidia.com/gpu.replicas` and `nvidia.com/gpu.slices.gi`, sent apart from the node labels so their cap never drops them | `nodes[]`: `capacity_gpu`, `gpu_resources`, `gpu_labels` |
| Node labels | every node label | `nodes[]`: `labels` |
| Node annotations | **only** `costnative.com/cpu-hourly-rate`, `costnative.com/memory-gib-hourly-rate`, `costnative.com/gpu-hourly-rate` and `costnative.com/gpu-count`; nothing else | `nodes[]`: `annotations` |
| Pod identity | namespace, pod name, node name, controller kind and name | `pods[]`: `namespace`, `name`, `node`, `controller_kind`, `controller` |
| Pod labels | every label, minus `pod-template-hash`, `controller-revision-hash` and `statefulset.kubernetes.io/pod-name`; only the keys in `collect.podLabels` when it names them instead of `*` | `pods[]`: `labels` |
| Pod annotations | none, unless named in `collect.podAnnotations` (at most 10 keys, values cut to 100 characters) | `pods[]`: `annotations` |
| Namespace labels | none, unless `collect.namespaceLabels` is true | `pods[]`: `namespace_labels` |
| Pod volume claims | the names of the persistent volume claims each pod mounts, a generic ephemeral volume's as `<pod>-<volume>` | `pods[]`: `claims` |
| Container usage | container name, seconds observed, CPU and memory requests, the request of each GPU resource of those families (its limit when it sets no request), CPU and memory usage and allocation integrated over the window, and peak CPU and memory usage | `pods[].containers[]`: `name`, `observed_seconds`, `cpu_request_cores`, `memory_request_bytes`, `gpu_request`, `gpu_requests`, `cpu_usage_core_seconds`, `memory_usage_byte_seconds`, `cpu_allocated_core_seconds`, `memory_allocated_byte_seconds`, `cpu_usage_peak_cores`, `memory_usage_peak_bytes` |
| Persistent volumes | for each volume in any phase: name, capacity, storage class, CSI driver (or the in-tree plugin `kubernetes.io/aws-ebs`, `azure-disk` or `gce-pd`), volume handle **only** for an AWS EBS, Azure Disk, GCP Persistent Disk or Oracle Cloud Block Volume volume (the cloud disk's id, to match it to its bill; no other driver's handle, so an NFS or SMB server and share never leave the cluster), phase, the claim's namespace and name when Bound, and seconds observed | `volumes[]`: `name`, `capacity_bytes`, `storage_class`, `csi_driver`, `volume_handle`, `phase`, `claim_namespace`, `claim_name`, `observed_seconds` |
| Storage class annotations | **only** `costnative.com/storage-gib-hourly-rate`, with each volume of that class | `volumes[]`: `storage_class_annotations` |
| Claim labels | none, unless `collect.volumeClaimLabels` is true; then every label of each Bound volume's claim | `volumes[]`: `claim_labels` |

**What never leaves the cluster:** container images, commands, arguments, environment variables,
secrets, config maps, volume contents, logs, network traffic, and any other pod or node annotation.
The `Container` type carries a name, its requests and usage figures, and nothing else.

Prefer `collect.podAnnotations` over widening collection: annotations often hold internal
configuration, and a short secret fits in 100 characters.

Reports that cannot be delivered are kept on the agent's volume, for up to 96 hours or 50 MB, and
sent once Costnative is reachable again.

## Nodes without a cloud bill

A node that matches a connected AWS, Azure, GCP or Oracle Cloud account is priced from that bill.
Otherwise, set hourly rates on the node, or default rates in the cluster's settings in Costnative:

```bash
kubectl annotate node worker-1 \
  costnative.com/cpu-hourly-rate=0.05 \
  costnative.com/memory-gib-hourly-rate=0.007
```

## GPU nodes

A GPU's cost is shared by its MIG devices and time-sliced replicas, each counted as its share of a
physical GPU, from the labels the NVIDIA GPU Operator's GPU Feature Discovery writes. A node without
those labels counts each device as a GPU; state its physical GPUs instead:

```bash
kubectl annotate node gpu-1 costnative.com/gpu-count=1
```

## Troubleshooting

```bash
kubectl -n costnative get pods -l app.kubernetes.io/instance=costnative-agent
kubectl -n costnative logs -l app.kubernetes.io/instance=costnative-agent -f
kubectl -n costnative port-forward svc/costnative-agent 9010:9010 && curl -s localhost:9010/metrics
```

- **401 or 403 in the logs, or "is not a cluster token":** the token is wrong, revoked, or not the
  cluster's own token. At start the agent exits with the reason and the pod restarts; use **New
  token** on the cluster and update the token, and the buffered reports are sent.
- **"usage is held until the API answers":** the agent has not reached Costnative since it was first
  started, so it does not know its cluster yet. It keeps collecting and asking. Check the cluster's
  outbound HTTPS, or `proxy.url`.
- **410 in the logs:** the cluster was deleted in Costnative; add it again and install its new
  token, or uninstall the agent.
- **400 in the logs:** the report was refused, and the log names the reason. When it says the node's
  clock is ahead of Costnative's, the report was refused as ending in the future: the agent keeps it
  and retries until it is accepted, for up to 96 hours, and the log names the skew; fix the node's time sync (NTP).
  Otherwise upgrade the agent.
- **"the cluster exceeds the size Costnative collects" in the logs:** the agent sends nothing for that
  hour, and `costnative_agent_over_supported_size` is 1. See **Sizing**, and contact support.
- **Kubelet scrapes failing with a certificate error:** the kubelets serve self-signed
  certificates; set `kubelet.insecureSkipVerify=true`.
- **Install stops with "no default StorageClass" or "which this cluster does not have":** no
  class would provision the agent's volume; see **Persistence**.
- **No pod at all:** `kubectl -n costnative describe replicaset` names a security or quota refusal. On
  OpenShift, install with the three IDs of the table under **Install** set to `null`.
- **Pod pending:** check the volume claim (`kubectl -n costnative get pvc`) or set
  `persistence.enabled=false`.

## Uninstall

```bash
helm uninstall -n costnative costnative-agent
```

This also deletes the agent's volume, unless it is one you named in `persistence.existingClaim`.

## Support

- Documentation: <https://docs.costnative.com/connect/kubernetes>
- Questions and problems: <https://costnative.com/contact>

## License

Apache-2.0. The packaged chart carries the
[LICENSE](https://github.com/costnative/kubernetes-agent/blob/main/LICENSE) of the repository.
