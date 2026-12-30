# Costnative Kubernetes agent

The in-cluster agent that reports a Kubernetes cluster's resource usage to Costnative, which
allocates the cost of the cluster's nodes to namespaces, workloads and labels.

Guide: <https://docs.costnative.com/connect/kubernetes>.

## Install

You need Kubernetes 1.31 or later, Helm 3.14 or later, and outbound HTTPS from the cluster to
`https://api.costnative.com`. In Costnative, open **Settings**, **Integrations**, **Kubernetes**, choose
**Add cluster** and copy the token it shows once. Paste it at the silent prompt and press Enter:

```bash
read -rs COSTNATIVE_CLUSTER_TOKEN
helm upgrade -n costnative costnative-agent oci://ghcr.io/costnative/charts/costnative-agent --install --create-namespace \
  --set clusterToken="${COSTNATIVE_CLUSTER_TOKEN:?run read -rs COSTNATIVE_CLUSTER_TOKEN first}"
```

AKS, OpenShift, Talos, kubeadm and kind need one more value, which the [chart's README](chart/README.md#install) gives
with every other setting.

## Quick start

See that the pod runs and what it reports:

```bash
kubectl -n costnative get pods -l app.kubernetes.io/instance=costnative-agent
kubectl -n costnative logs -l app.kubernetes.io/instance=costnative-agent -f
```

The first report arrives about two minutes after the pod starts. The cluster's last report then shows under
**Settings**, **Integrations**, **Kubernetes**.

## How it works

One replica, run as a Deployment that replaces its pod rather than running two. It reports with a
cluster token, which names one cluster and may report only that one. At start it reads the token
with `GET {base URL}/v1/me` and takes its cluster from it. It exits, with the reason in its log, when
the API refuses the token or it is not a cluster token, since every report would be refused. When it
cannot reach the API it collects from the start all the same, holds the usage on the data directory
and keeps asking. The first answer gives the held usage its cluster and sends it. The agent keeps the
token's cluster in `cluster-id` in its data directory, so a later start needs no answer to report.

While it runs, the agent asks again whenever the token file holds a token whose cluster the API has not
named yet, be it a new token or the one a start could not ask about. It notices a new token at its next
poll, so a token for another cluster needs no restart either. With a new token for the same cluster it
keeps its buffered reports and the open window and sends them. With a token for another cluster it
reports for that one from then on and drops what it had not sent for the previous one, the open window
included: Costnative takes a report only with its own cluster's token, and usage of one cluster is
never reported as another's. A new token the API refuses does not stop a running agent. It keeps
collecting and asks again after a backoff of at most 15 minutes, or at the next poll once the token
changes again.

A cluster token does not expire. A revoked token, or one whose minting account is disabled or
deleted, is refused with 401: the agent keeps its buffered reports and sends one again after a backoff
of at most 15 minutes, so it goes on by itself once the token is accepted. A new valid token ends that
wait. At its next start it exits until it gets a valid token. A 401 or 403 that is not the API's own
error document, such as a proxy's sign-in page, does not stop a start. Rotate it as the chart README's
[Rotate the token](chart/README.md#rotate-the-token)
describes.

1. Every polling interval it lists nodes and pods from the API server and reads each kubelet's
   `/metrics/resource` endpoint on port 10250 with a token for a second service account whose only
   permission is `nodes/metrics get` (`COSTNATIVE_KUBELET_SERVICE_ACCOUNT`), never with its own,
   which reads every pod. It requests that token through the TokenRequest API, valid for an hour
   and renewed before it expires; its RBAC allows `create` on `serviceaccounts/token` for that one
   account only. A token request that fails leaves that poll's nodes unscraped, and the next poll
   asks again. No metrics-server is needed. It also reads the persistent volumes and their storage
   classes, and each pod's claims, so the volumes' cost can go to the pods mounting them; storage that
   cannot be read leaves volumes out of the reports and holds nothing else back.
2. It integrates container CPU and memory usage, and max(request, usage), over the window in
   memory, and snapshots the open window to the data directory every five minutes so a restart
   does not lose it. A node whose kubelet cannot be read in an interval, and its pods, are left
   out of that interval rather than counted as zero usage, so a node that is never readable (no
   address, no `nodes/metrics` permission, a virtual node without `/metrics/resource`) is not
   reported, and `costnative_agent_node_scrape_total{result="error"}` shows it. The report's
   `unscraped_nodes` counts, by reason (`tls`, `unreachable`, `unauthorized`, `other`), the nodes
   seen in the window whose kubelet no poll of it could read, and a window in which no node could
   be read is still sent, without nodes, so Costnative can show why its usage is missing.
3. When a window closes (each UTC clock hour, plus a first window about two minutes after start) it
   buffers the report on the data directory and posts it, gzip JSON with a bearer token, to
   `POST {base URL}/v1/kubernetes/reports`. The buffer keeps undelivered reports for 96 hours or
   50 MB, oldest dropped first, and once the API has named the token's cluster the agent drops the
   reports of any other. A report is deleted once the API answers 202 with the `id` it stored the
   report under. It is
   dropped only when the API itself refuses it for good: a 400, 409, 410 or 413 in the API's own
   error document, which carries a `code` and either `"retryable": false` or `"isRetryable": false`,
   depending on the API's release. The same status from a proxy, a
   refusal the API marks retryable and a window the API's clock has not reached yet keep the report:
   the agent sends the later ones and tries it again after the backoff. Any other answer keeps
   every report to retry: 422 for a `schema_version` the API does not read yet, a redirect, and a page
   a proxy answers with 200, which the log calls "not Costnative's".

`api/v1/report.go` is the whole wire contract, and `api/v1/testdata/report.json` is a golden
report. The chart README's table of what the agent reads and sends is kept in step with it.

## Configuration

Environment variables only. The chart sets each from the value named here, and a variable without one
of its own goes into the chart's `extraEnv` list.

| Variable | Chart value | Default | Meaning |
|---|---|---|---|
| `COSTNATIVE_CLUSTER_TOKEN_FILE` | `clusterToken` or `existingSecret.*` | required | A file holding the cluster token Costnative shows once when the cluster is added. Read before each request and at each poll, so a new token needs no restart, not even one for another cluster. |
| `COSTNATIVE_BASE_URL` | `baseUrl` | `https://api.costnative.com` | Must use https, because the cluster token travels with every report; plain http is accepted only for `localhost`, `127.0.0.1` and `::1`. |
| `COSTNATIVE_POLLING_INTERVAL` | `pollingInterval` | `60s` | The time between polls: `5s`, `10s`, `15s`, `30s` or `60s`. |
| `COSTNATIVE_KUBELET_ADDRESS_TYPES` | `kubelet.addressTypes` | `InternalIP,InternalDNS,Hostname,ExternalIP,ExternalDNS` | Node address types tried, in order, to reach each kubelet. |
| `COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY` | `kubelet.insecureSkipVerify` | `false` | Skip verifying kubelet serving certificates. |
| `COSTNATIVE_COLLECT_POD_LABELS` | `collect.podLabels` | `*`: every pod label | Comma-separated pod label keys to send. An empty value sends none. |
| `COSTNATIVE_COLLECT_POD_ANNOTATIONS` | `collect.podAnnotations` | empty: none | Comma-separated pod annotation keys to send, at most 10. Values are cut to 100 characters. |
| `COSTNATIVE_COLLECT_NAMESPACE_LABELS` | `collect.namespaceLabels` | `false` | Send namespace labels. |
| `COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS` | `collect.volumeClaimLabels` | `false` | Send each bound volume's claim labels. The agent then lists claims every five minutes. |
| `COSTNATIVE_PROXY_URL` | `proxy.url` or `proxy.existingSecret.*` | none | HTTP proxy for report traffic only. A value that is not an `http://` or `https://` URL with a host stops the start, with an error that does not show it. |
| `COSTNATIVE_CA_FILE` | `caBundle.*` | none: the system CAs | A PEM file whose certificates are trusted, beside the system CAs, for report and `/v1/me` traffic only, such as a TLS-inspecting proxy's CA. A file that is missing, cannot be read or holds no certificate stops the start. |
| `COSTNATIVE_KUBELET_SERVICE_ACCOUNT` | set by the chart | required | The service account, in `COSTNATIVE_NAMESPACE`, whose token kubelet scrapes carry. |
| `COSTNATIVE_NAMESPACE` | set by the chart from the pod's namespace | required | The agent's own namespace. |
| `COSTNATIVE_DATA_DIR` | set by the chart, where it mounts the volume | `/var/lib/agent` | Buffer, window snapshot, instance ID and the token's cluster. Must be writable, or the agent exits. |
| `COSTNATIVE_METRICS_PORT` | `service.port` | `9010` | Serves `/metrics`, `/healthz` and `/readyz`. |
| `COSTNATIVE_MEMORY_LIMIT` | `resources.limits.memory`, passed by the chart | none | The container's memory limit in bytes. The agent keeps its Go heap under three quarters of it, unless `GOMEMLIMIT` is set. |
| `COSTNATIVE_LOG_LEVEL` | `logLevel` | `info` | `debug`, `info`, `warn` or `error`. |
| `COSTNATIVE_LOG_FORMAT` | `extraEnv` | `json` | `json` or `console`. |
| `COSTNATIVE_KUBE_API_QPS`, `COSTNATIVE_KUBE_API_BURST` | `extraEnv` | `50`, `100` | Requests a second, and the burst, to the Kubernetes API server. The burst may not be lower than the rate, and follows a rate over 100 when it is not set. |
| `COSTNATIVE_SCRAPE_CONCURRENCY` | `extraEnv` | `20` | The most kubelets scraped at once, 1 to 200. The agent scrapes one at a time per 20 nodes, at least 10, up to this. |
| `COSTNATIVE_OWNER_CACHE_SIZE` | `extraEnv` | `20000` | Resolved ReplicaSet and Job owners remembered, least recently used dropped first: 100 to 1,000,000. |

## Metrics and health

`/healthz` answers 503, so the kubelet restarts the agent, once no poll has succeeded for five
polling intervals and at least ten minutes; `/readyz` answers once the first poll has completed. `/metrics`
serves:

| Metric | Labels | Meaning |
|---|---|---|
| `costnative_agent_info` | `version`, `cluster_id` | Always 1. |
| `costnative_agent_node_scrape_total` | `result` (`ok`, `error`) | Kubelet scrapes. |
| `costnative_agent_poll_duration_seconds` | | One poll across every node. |
| `costnative_agent_reports_total` | `result` (`accepted`, `rejected`, `unauthorized`, `retry`) | Report submissions. |
| `costnative_agent_report_bytes` | | Gzip report body size. |
| `costnative_agent_buffer_reports`, `costnative_agent_buffer_bytes` | | Reports waiting in the buffer. |
| `costnative_agent_buffer_dropped_total` | `reason` (`age`, `size`, `rejected`, `other_cluster`) | Reports dropped from the buffer. |
| `costnative_agent_elapsed_seconds_total`, `costnative_agent_credited_seconds_total` | | Seconds between successful polls, and the seconds of usage credited for them. Credited falls behind elapsed only when polls failed or were missed. |
| `costnative_agent_kubelet_body_truncated_total` | | Kubelet `/metrics/resource` bodies cut at 32 MiB; the node is left out of that poll and counted as an `error` scrape. |
| `costnative_agent_map_entries_dropped_total` | `map` (`node_labels`, `node_annotations`, `pod_labels`, `pod_annotations`, `namespace_labels`, `storage_class_annotations`, `claim_labels`) | Label and annotation entries left out because they do not fit the API's caps or hold a NUL character, counted each time the map is read. |
| `costnative_agent_volumes_dropped_total` | | Persistent volumes left out of a closed window past the API's 50,000; the first by name are sent. |
| `costnative_agent_containers_dropped_total` | | Containers left out of a closed window past the API's 100 per pod; each pod's first by name are sent. |
| `costnative_agent_storage_unreadable` | | 1 while the last list of persistent volumes or storage classes failed, as when the ClusterRole lacks them; reports then carry no volumes, and nodes and pods report as before. |
| `costnative_agent_over_supported_size` | | 1 when the last closed window was over the API's node or pod cap and was not sent. |

## Which version runs

An image pinned by its digest names no version, so the binary does:

```bash
docker run --rm ghcr.io/costnative/kubernetes-agent@sha256:<digest> --version
```

`--help` prints where this documentation is. Any other argument is an error, because the agent is
configured by environment variables alone.

## Development

```bash
make check    # gofmt, go vet, golangci-lint, go test -race, build
make e2e      # all six legs below; each installs the chart with --wait and asserts what reaches a stub receiver over TLS
make e2e-kind         # kind; the receiver's CA through caBundle, the agent's own account cannot get nodes/metrics, a replaced pod sends the buffer, a larger or switched-off volume upgrades in place, an uninstall leaves no claim
make e2e-k3s          # k3s in a container, the console's self-managed choice; K3S_IMAGE and K3S_REGISTRY_MIRROR override it
make e2e-proxy        # reports through a credentialed CONNECT proxy whose URL comes from proxy.existingSecret
make e2e-kubelet-tls  # kind with kubelet verification on: the first window has no nodes and unscraped_nodes.tls
make e2e-upgrade      # kind; the newest published chart upgraded in place to this one: same claim and instance ID, buffered window sent
make e2e-netpol       # kind; reports through the proxy under default-deny egress and the connect guide's policy, none under default-deny alone
make docker   # builds ghcr.io/costnative/kubernetes-agent
```

The e2e and load targets read the chart in `chart/`. The e2e targets need docker, kind, kubectl and
helm. `E2E_CHART` names another chart directory, and
`KIND_NODE_IMAGE` another kind node image. `E2E_KEEP_CLUSTER=1` leaves the cluster running for
inspection. `make e2e-upgrade` pulls the newest released chart from ghcr.io, or installs
the package `E2E_PUBLISHED_CHART` names, and pulls the agent image that chart pins by digest from
ghcr.io, or through the registry proxy `E2E_GHCR_MIRROR` names as `<host>/<project>`. While no chart
is published it skips and says so.

`make load` holds the agent to the memory limit the chart gives its pod, `resources.limits.memory`,
read from `chart/values.yaml`, or from `values.yaml` in the chart
directory `LOAD_CHART` names; a relative `LOAD_CHART` resolves from `test/load`.

The agent reads only the in-cluster configuration, so it runs as a pod, never from a workstation.

## Versions

Versions are `v0.1.N`, and each release raises the last number. Where a release asks you to change something,
that line of its [release notes](https://github.com/costnative/kubernetes-agent/releases) starts with `Breaking:`.

The agent and its chart are one release: the tag `vX.Y.Z` builds the image
`ghcr.io/costnative/kubernetes-agent:X.Y.Z` and the chart `oci://ghcr.io/costnative/charts/costnative-agent` of version
`X.Y.Z`, which installs that image by its digest.

### Verify the image and the chart

GitHub signs a build provenance attestation for both, which ties each digest to this repository's
release workflow. Check them with the GitHub CLI, signed in:

```bash
gh attestation verify oci://ghcr.io/costnative/kubernetes-agent:<version> --repo costnative/kubernetes-agent
gh attestation verify oci://ghcr.io/costnative/charts/costnative-agent:<version> --repo costnative/kubernetes-agent
```

Do it before you mirror the image, because a plain copy leaves the attestation behind.

## Support

Questions, bugs, ideas and vulnerabilities all go to <https://costnative.com/contact>. Name the version you
use and the message you saw, and leave out tokens. [SECURITY.md](https://github.com/costnative/kubernetes-agent/blob/main/SECURITY.md)
says what else a vulnerability report needs.

## Documentation for AI agents

The documentation is Markdown too. The guide to this package is
<https://docs.costnative.com/connect/kubernetes.md>, and <https://docs.costnative.com/llms.txt> is where an
agent starts. Every guide is Markdown at its address with `.md` at the end, and
<https://docs.costnative.com/llms-full.txt> holds them all in one file to search.

## License

Apache-2.0, see [LICENSE](LICENSE).
