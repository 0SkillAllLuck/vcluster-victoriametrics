# vcluster-victoriametrics

Give each vCluster its own view of a shared VictoriaMetrics stack. People use
the existing Grafana login. Applications use a Kubernetes Secret inside the
virtual cluster. The plugin reuses the data already stored on the host.

**Metrics, logs and traces are independently opt-in.** With an empty config,
a new tenant gets no routes, Grafana organization or workload credentials.

| Option | Grafana datasource | Workload API | How the gateway scopes requests |
| --- | --- | --- | --- |
| `metrics` | Prometheus | PromQL and MetricsQL | Requires the host-assigned `host_tenant` label |
| `lens` | None | Prometheus queries via the virtual Kubernetes Service proxy | Requires `metrics` and translates synced pod names and namespaces |
| `logs` | VictoriaLogs | LogsQL | Matches the exact host namespace in the Kubernetes log stream |
| `traces` | Jaeger | Services, operations, dependencies, search and trace lookup | Sets VictoriaTraces account and project headers |
| `traceIngest` | None | OTLP/HTTP trace export | Requires `traces` and a separate write-only credential |

All options default to `false`. Only a YAML boolean `true` enables a feature.
No metrics or log write endpoint is exposed.

## Configure a tenant

The plugin targets **vCluster OSS with shared nodes and Flux HelmReleases**.
Place the following under the host release's inline `spec.values`. This
example enables metrics and logs. Replace the image with your own build.

```yaml
plugins:
  vcluster-victoriametrics:
    image: registry.example.org/platform/vcluster-victoriametrics:0.1.0
    config:
      metrics: true
      lens: false
      logs: true
      traces: false
      traceIngest: false
    rbac:
      role:
        extraRules:
          - apiGroups: ["helm.toolkit.fluxcd.io"]
            resources: ["helmreleases"]
            verbs: ["get"]
```

The companion reads this stanza directly from the host HelmRelease. Settings
supplied only through `valuesFrom` are invisible to it. Omit any option you
do not need. A logs-only tenant needs just `config: {logs: true}`.

### Who gets access

A release named `team-a` must live in `vcluster-tenant-team-a`, carry
`app.kubernetes.io/part-of: vcluster`, and reference the `vcluster` chart
from the `vcluster` repository in `flux-system`. A human recipient is declared
in that release's `spec.values.exportKubeConfig.additionalSecrets`.

```yaml
exportKubeConfig:
  additionalSecrets:
    - name: vc-team-a-alice
      context: team-a-alice
      serviceAccount:
        name: alice
        namespace: kube-system
```

The Grafana login must match the service account name exactly. Reserve this
naming convention for people. The companion ignores `flux-reconciler` and
never reads kubeconfig contents. Alice gets Editor access in **vCluster / team-a**.
With metrics enabled, the organization includes a dashboard for CPU, memory,
restarts and volume use. Users with multiple tenants can switch organizations.

**Review existing permissions before starting the companion.** It manages
non-admin membership in organizations with the reserved `vCluster / ` prefix.
Named users lose non-admin membership in platform organization 1. Existing
platform Admins and Grafana server administrators retain platform access.
Complete platform promotions before enabling sync. The companion rechecks
the organization role before removal, but Grafana cannot make the check
and removal atomic.

Use a trusted auth proxy that verifies the login, strips incoming identity
headers and disables automatic signup. The companion pre-creates new users
directly in their tenant with a random password and a placeholder email.

## Lens Desktop

Set both `metrics: true` and `lens: true` under the plugin's inline `config`
on the host HelmRelease. Use a plugin image built from this revision that
the tenant can pull. No additional Prometheus instance or storage is needed.

In the virtual cluster, the plugin creates the `observability-system`
namespace if needed, a ClusterIP Service named `victoria-metrics`, a proxy
Deployment and its configuration Secret. The Service carries the
`app.kubernetes.io/name=vmsingle` discovery label. If Lens does not detect
it automatically, open the tenant's **Settings → Metrics**, select
**VictoriaMetrics**, enter `observability-system/victoria-metrics:8428` as
the Prometheus Service Address and leave the path prefix empty. Keep the
built-in Prometheus installation off. See [Lens cluster metrics](https://docs.lenshq.io/k8slens/cluster/cluster-metrics/).

Check the path from the tenant context after the first reconciliation and scrape.

```sh
kubectl get --raw '/api/v1/namespaces/observability-system/services/victoria-metrics:8428/proxy/api/v1/query?query=kube_pod_info'
```

The proxy matches virtual `namespace` and `pod` selectors against host pod
annotations and restores the virtual names before grouping and joining.
This covers shortened names and same-named pods in different namespaces.
Only currently mapped pods are included. Historical data for deleted pods,
series without pod labels and host-wide node totals are outside this view.
Grafana, direct workload URLs and stored metrics keep their original labels.

Each query carries the host names of the pods it selects, and VictoriaMetrics
rejects queries over 16 KiB by default. A query without a pod or namespace
filter therefore covers about 240 pods. Queries that group by namespace
without pod, or pass either label to a label function, also carry the virtual
names and cover about 75. Larger queries fail with status 413. Filter by
namespace to stay below the limit.

The syncer needs permission to list pods in its host namespace. Lens users
need Service discovery and `get` and `create` on `services/proxy` in the
virtual namespace. Treat that access as tenant-wide metrics access. Protect
the proxy Secret as a tenant read credential. The gateway still enforces
tenant scope. The proxy only accepts requests from the observed control-plane
pod IPs, so the network must preserve the API proxy's source address.

Mappings refresh on the normal one-minute loop plus Kubernetes Secret
projection delay. The proxy stops serving after five minutes without a
fresh snapshot. Disable `lens` before removing the plugin and allow one
reconciliation for the Service and its dependents to be removed. The
namespace is retained.

## Query from a workload

The plugin publishes `victoriametrics-read` in the virtual `default` namespace.
To opt in another virtual namespace, run this with the tenant kubeconfig.

```sh
kubectl label namespace my-app 0skillallluck.github.io/observability-read=true
```

Mount the Secret as a volume at `/var/run/observability`. It contains
`username`, `password` and one base URL per enabled signal. The base URLs
use the host gateway's ClusterIP so virtual DNS needs no extra configuration.

| File | Example path to append |
| --- | --- |
| `url` | `/api/v1/query?query=up` |
| `logs-url` | `/query?query=_time%3A5m&limit=10` |
| `traces-url` | `/api/services` |

For example, this Python snippet lists services when traces are enabled.

```python
from base64 import b64encode
from pathlib import Path
from urllib.request import Request, urlopen

root = Path("/var/run/observability")
user = (root / "username").read_bytes()
password = (root / "password").read_bytes()
request = Request((root / "traces-url").read_text() + "/api/services")
request.add_header("Authorization", "Basic " + b64encode(user + b":" + password).decode())
with urlopen(request, timeout=10) as response:
    print(response.read().decode())
```

### Export traces

Enable both `traces` and `traceIngest` on the host release. Label the virtual
namespace that runs the application or OpenTelemetry collector.

```sh
kubectl label namespace my-app 0skillallluck.github.io/trace-ingest=true
```

Mount `victoriatraces-write` in the collector. Its `url` is the full OTLP/HTTP
traces endpoint. Use its `username` and `password` for HTTP Basic auth.
The writer can only send spans. Even `default` needs the writer label.
Each read or write login is capped at eight concurrent requests.
The gateway overwrites caller-supplied account and project headers on reads
and writes. It derives the pair from the host release UID, so recreating a
release starts a new trace scope. Password rotation preserves that scope.

## Host requirements

One image serves two roles. vCluster installs `/plugin/plugin` and starts it
on the elected syncer. Run the same image with argument `host` alongside a
dedicated vmauth process. Only this companion needs Grafana server-admin
credentials. The plugin alone cannot provision the stack.

| Component | Current deployment contract |
| --- | --- |
| Companion | Set `GRAFANA_USER` and `GRAFANA_PASSWORD` for `http://grafana/api`. Grant cluster-wide list on HelmReleases and get on Secrets named `victoriametrics-read`. |
| Gateway | Expose `tenant-metrics.observability-system.svc.cluster.local:8427`. Share a memory volume at `/auth` using the same UID. Start vmauth after the first write with `-auth.config=/auth/config.json -configCheckInterval=5s -httpInternalListenAddr=127.0.0.1:8428`. |
| Metrics | `vmselect-metrics:8481`, account 0. Assign `host_tenant=team-a` from trusted host discovery, overriding any exporter value. Unlabeled historical series stay private. |
| Logs | `vlselect-logs:9471`, account and project 0. Collect `kubernetes.pod_namespace` as a host-controlled stream field. Install the VictoriaLogs Grafana datasource. |
| Traces | `vtsingle-traces:10428` with native multitenancy and Grafana's Jaeger datasource. The plugin does not install a trace database or instrument applications. |

Keep host releases and registration Secrets under platform control. Restrict
direct access to the raw backends, internal proxies and Grafana with network
policies. Only the gateway should be reachable from tenant pods. This setup
uses internal HTTP and assumes trusted transport. Keep the gateway off the
public internet. Namespace labels distribute a shared tenant credential.
They do not isolate users within one tenant.

The companion must list all Grafana organizations before it can update tenant
memberships or datasources. If any page fails, it skips those changes for
that pass. Platform membership checks run independently.

After discovery, the companion uses the logins in the host release to keep
declared members and remove former non-admin members. If it cannot verify
or revoke memberships in an organization, it tries to remove that
organization's plugin-managed datasources. A successful sync restores the
enabled ones. Tenant dashboards and unmanaged datasources remain.

A temporary registration Secret read failure withholds that tenant's routes
and new grants. If the gateway configuration cannot be written, previous
routes may remain active. The companion still attempts membership revocations
but pauses new grants and provisioning until a successful write.

Both processes reconcile on a one-minute schedule. A slow pass finishes
before the next one starts. Disabling a signal removes its routes,
managed datasource and URL key. Disabling all signals revokes tenant access
and preserves dashboards for recovery. Removing a namespace label deletes
the managed Secret copy. To invalidate credentials already copied elsewhere,
delete the host registration Secret and let the plugin rotate it. Re-read
mounted files after rotation. Avoid reassigning a tenant name while historical
metrics, logs or archived dashboards are still present.

## Build and test

Use Go 1.27 or later. The digest-pinned Chainguard Go builder uses Go 1.27.5.
The non-root Chainguard BusyBox runtime provides the shell and copy command
that the vCluster init container needs.

```sh
go test -race -shuffle=on -count=1 ./...
golangci-lint run ./...
docker build -t vcluster-victoriametrics:local .
```

The tests cover the vCluster v2 handshake, registration ownership, credential
distribution, Grafana privileges, the signal matrix and Lens opt-in.
To run the optional Grafana tests, set `TEST_GRAFANA_PORT` and
`TEST_GRAFANA_PASSWORD` for a **disposable localhost instance**. These tests
modify users and memberships. Use `TEST_SIGNALS=true` with the VictoriaLogs
plugin installed to exercise switching datasources.

Local validation used the v2 plugin protocol shared by vCluster 0.37.7 and 0.38.1, Grafana 13.2.3,
VictoriaMetrics and vmauth 1.156.0, VictoriaLogs 1.53.0 with datasource
0.30.1, and VictoriaTraces 0.13.0.

## CI and releases

The required GitHub Actions check is **verify**. Code PRs run lint, a Go
advisory scan and race tests with a disposable Grafana. Packaging changes
and manual CI also build the native container image. The owner can publish a development image
manually from `main`. Protected version tags on main history publish versioned
images to `ghcr.io/0skillallluck/vcluster-victoriametrics` for Linux amd64 and
arm64. See [repository settings](.github/SETTINGS.md) for release instructions.

## Contributing

Read the [contribution guide](CONTRIBUTING.md) for DCO sign-off instructions.
[Report security concerns privately](SECURITY.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
