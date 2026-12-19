# Flywheel Helm chart

This chart deploys independent Flywheel cache shards as a StatefulSet and publishes their
ready Pod identities through a headless Service. It can also deploy a shared `flywheel
router` tier, or leave routing to routers that run beside client workloads.

## Requirements

- Kubernetes 1.32 or newer
- Helm 3
- A CSI StorageClass that supports `ReadWriteOncePod`, or an explicit access-mode override
- Cluster DNS with headless-Service SRV records
- The Prometheus Operator CRDs only when `monitoring.serviceMonitor.enabled=true`

The router discovers shards through DNS. It does not access the Kubernetes API and receives
no RBAC permissions or service-account token by default.

## Install

Create a production values file that pins the image and selects a StorageClass:

```yaml
image:
  digest: sha256:<image-digest>

shards:
  replicas: 3
  storage:
    className: premium-rwo
    size: 500Gi
  resources:
    requests:
      cpu: "2"
      memory: 4Gi
    limits:
      memory: 8Gi

router:
  replicas: 3
```

Install it in the `cache` Kubernetes namespace:

```text
helm upgrade --install flywheel charts/flywheel \
  --namespace cache \
  --create-namespace \
  --values production-values.yaml
```

The default shared endpoint is `http://flywheel.cache.svc.cluster.local`. The shard SRV
name is `_flywheel._tcp.flywheel-shards.cache.svc.cluster.local`.

## Topologies

### Shared router tier

The default chart deploys a router Deployment and a client-facing Service. Every router
computes the same consistent-hash ring from the ready shard SRV records. Clients use the
Service and never contact a shard directly.

This topology is appropriate for general package and build-cache traffic, including
`cacheprog` prefetch.

### Pod-local routers

For build workloads, a router can run in every client Pod and listen on localhost. Disable
the shared tier while retaining the StatefulSet and headless Service:

```text
helm upgrade --install flywheel charts/flywheel \
  --namespace cache \
  --set router.enabled=false \
  --set service.enabled=false
```

Configure each sidecar with the chart's SRV name and point its workload at
`http://127.0.0.1:9080`. Both the shared router Service and a pod-local router sidecar
route `cacheprog` session-manifest GETs and parallel prefetch downloads to the shard that
owns them; the sidecar removes the extra Service hop. See the
[operations guide](../../docs/operations.md#pod-local-router-sidecar) for a complete Pod
fragment and rollout checks. The recommended native sidecar lifecycle is stable in
Kubernetes 1.33; Kubernetes 1.32 clusters can use the regular multi-container form with an
explicit startup wait.

## Storage and durability

Each StatefulSet ordinal owns a separate PVC and cache database. The default retention
policy keeps claims on chart deletion and scale-down:

```yaml
shards:
  storage:
    retentionPolicy:
      whenDeleted: Retain
      whenScaled: Retain
```

Set either field to `Delete` only when cold-cache recovery is acceptable. A PDB limits
voluntary concurrent disruption but does not replicate data. Node loss, claim deletion,
shard replacement with an empty claim, or ring membership changes can all reduce hit rate.

`ReadWriteOncePod` is the default access mode so Kubernetes prevents two Pods from mounting
one cache database concurrently. If the storage driver does not support it, set
`shards.storage.accessModes` to `ReadWriteOnce` and confirm the driver still provides the
single-writer behavior Flywheel requires.

Set `shards.storage.enabled=false` only for disposable development environments. That mode
uses `emptyDir` and loses every cached body when the Pod is replaced.

The configured low and high watermarks are free-space thresholds for each PVC, not a
cluster-wide quota. Leave enough capacity above the emergency headroom for RocksDB,
temporary uploads, and filesystem variance.

Changing `shards.config.expirySeconds` takes effect on shard restart for new publications
and future maintenance requeues; existing queue entries keep their current soft deadline
until examined.

## Scheduling and updates

The chart uses soft hostname topology spread for shards and routers. Change
`topologySpread.whenUnsatisfiable` to `DoNotSchedule` only if the cluster always has enough
eligible topology domains; otherwise a zone or node shortage can block recovery.

Shard updates are ordered and wait for semantic readiness. A joining or leaving ordinal
changes the hash ring and intentionally makes some keys cold. Roll out one shard at a time,
observe router membership and cache bypass metrics, and avoid combining a version rollout
with a replica-count change. For zero-drop rolling updates while DNS/EndpointSlice updates
propagate, configure a Kubernetes native `preStop` sleep under `shards.lifecycle` or
`router.lifecycle` (e.g., `preStop: { sleep: { seconds: 5 } }`).

The default PDBs use `maxUnavailable: 1`. Adjust them alongside replica counts and any
cluster-autoscaler policy. A singleton needs `minAvailable: 1` if voluntary eviction must
be blocked.

Only the stateless shared router Deployment supports an HPA:

```yaml
router:
  autoscaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 20
    targetCPUUtilizationPercentage: 70
```

Do not autoscale shards from CPU or request load. Every shard-count change remaps cache
ownership and needs an intentional rollout decision.

Kubernetes commonly rejects changes to a StatefulSet's volume claim template. To expand
existing storage, verify that the StorageClass has `allowVolumeExpansion`, resize each PVC
through an operator-controlled procedure, and confirm filesystem growth on every shard.
Changing only `shards.storage.size` is not a complete expansion runbook.

## Security

The defaults run both containers as UID/GID 65532 with a read-only root filesystem,
`RuntimeDefault` seccomp, no Linux capabilities, and no privilege escalation. The shard
Pod uses `fsGroup: 65532` so the data volume must support Kubernetes ownership changes. If
the StorageClass does not, arrange the volume ownership through the storage driver rather
than running Flywheel as root.

The chart serves plain, unauthenticated HTTP. Terminate TLS and enforce access control at
a trusted ingress, network policy, or service mesh before traffic crosses an untrusted
network.

Ingress controllers and external proxies need controller-specific settings for Flywheel's
large streaming requests. Set body-size, request/read timeout, and request/response
buffering policies to match `maxUploadBytes`; the chart does not guess annotations for a
particular controller.

`networkPolicy.enabled` adds ingress-only policies:

- shard ingress is limited to the chart-managed router Pods plus any
  `networkPolicy.shards.additionalIngress` peers;
- shared-router ingress is unrestricted unless `networkPolicy.router.ingress` is set;
- egress remains unrestricted because DNS and package upstream destinations are
  deployment-specific.

Sidecar-only installations must supply `networkPolicy.shards.additionalIngress` before
enabling the policy. Label client Pods consistently and select only those labels. When both
`networkPolicy.enabled=true` and `monitoring.serviceMonitor.enabled=true`, also add your
Prometheus scraper pods to `networkPolicy.shards.additionalIngress` so shard `/metrics`
scrapes are permitted.

## Monitoring

Enable Prometheus Operator discovery with:

```yaml
monitoring:
  serviceMonitor:
    enabled: true
    labels:
      release: kube-prometheus-stack
```

This creates separate ServiceMonitors for the shard and shared-router Services. In a
sidecar-only topology, scrape sidecar routers through the workload's own PodMonitor or
ServiceMonitor because they are outside this chart's ownership.

Do not use the router readiness endpoint as proof of ring health. It remains ready with an
empty ring so build-cache reads can fail open as misses and writes can bypass. Alert on
`flywheel_router_ring_members`, ejections, forward failures, and the `/status` membership
view.

## Configuration notes

- Pin `image.digest` for reproducible production rollouts. It takes precedence over
  `image.tag`.
- Large byte and second values under `shards.config` and `router` are strings so Helm does
  not serialize them as floating-point environment values.
- Set `shards.config.publicUrl` when running behind an ingress or reverse proxy so Cargo
  `config.json` and npm tarball URLs advertise the external URL consistently.
- `extraEnv` and `extraEnvFrom` support secret references and settings not modeled by the
  chart. Do not duplicate chart-managed environment names.
- PVCs keep their original StorageClass and size semantics across upgrades. Expanding a
  value requires a StorageClass that permits expansion and may require operator action.
- ServiceMonitor resources require their CRD to exist before Helm installs the chart.

Review [the operations guide](../../docs/operations.md) for Flywheel's retention, pressure,
recovery, and scaled-routing contracts.
