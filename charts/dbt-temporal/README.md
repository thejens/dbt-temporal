# dbt-temporal Helm chart

Run dbt on Kubernetes with Temporal. This chart deploys the
[dbt-temporal](https://github.com/thejens/dbt-temporal) worker: a Deployment
that polls a Temporal task queue and executes dbt projects as durable
workflows, one activity per model, with optional KEDA autoscaling, Prometheus
metrics and a PodDisruptionBudget.

```bash
helm install dbt oci://ghcr.io/thejens/charts/dbt-temporal \
  --version 0.10.0 \
  --set temporal.address=temporal-frontend.temporal:7233 \
  --set dbt.projectDirs='git+https://github.com/org/dbt-models.git#main' \
  --set dbt.profiles.existingSecret=dbt-profiles
```

The chart is published as an OCI artifact on GHCR with every release, next to
the container images it deploys. Chart and app share one version.

## Delivering the dbt project

`dbt.projectDirs` takes a comma-separated list of sources:

| Source | How | Notes |
|---|---|---|
| Baked into an image | `FROM ghcr.io/thejens/dbt-temporal:<v>` + `COPY project/ /dbt/project/`; set `image.repository`/`image.tag` and `dbt.projectDirs=/dbt/project` | Immutable and versioned per model release. |
| Mounted volume | `extraVolumes` + `extraVolumeMounts` (ConfigMap, PVC, a git-sync sidecar's volume) | |
| Git, at startup | `git+https://…#rev[:subdir]` or `git+ssh://…` | Needs the default image; distroless has no `git`. Private repos: see below. |
| Bucket, at startup | `gs://bucket/prefix`, `s3://bucket/prefix` | Credentials from workload identity (`serviceAccount.annotations`) or env. |

For git, `rev` is a branch, a tag or a full commit id. A branch is resolved
when each pod starts, so pods started at different times can run different
commits. For controlled deploys, pin the commit:

```yaml
dbt:
  projectDirs: git+https://github.com/org/dbt-models.git#3f9c2e1d8b7a6c5f4e3d2c1b0a9f8e7d6c5b4a39
```

Bumping that id in your values file is the deploy: it changes the ConfigMap
hash, which rolls the pods onto the new commit. A project fetched at startup
lands in `/tmp`, so size `tmp.sizeLimit` for it.

## Private git repositories

Credentials come from Secrets you create; the chart only references them.

HTTPS with an access token. `username` depends on the host: empty for GitHub
and Gitea, `oauth2` for GitLab, `x-token-auth` for Bitbucket, any name for
Azure DevOps.

```bash
kubectl create secret generic dbt-git-token --from-literal=token="$TOKEN"
```

```yaml
dbt:
  projectDirs: git+https://gitlab.example.com/data/models.git#3f9c2e1d8b7a6c5f4e3d2c1b0a9f8e7d6c5b4a39
  git:
    token:
      existingSecret: dbt-git-token
    username: oauth2
```

SSH, with a deploy key. The host key is always verified, so the Secret
carries a `known_hosts` next to the key:

```bash
ssh-keyscan -t ed25519 git.example.com > known_hosts   # check the fingerprint out of band
kubectl create secret generic dbt-git-ssh \
  --from-file=ssh-privatekey=./deploy_key --from-file=known_hosts=./known_hosts
```

```yaml
dbt:
  projectDirs: git+ssh://git@git.example.com/data/models.git#v1.4.0
  git:
    ssh:
      existingSecret: dbt-git-ssh
```

A self-hosted server with a certificate from a private CA also needs
`dbt.git.caBundle.configMap`, a ConfigMap holding the bundle under
`caBundle.key` (`ca.crt`). Token, SSH and CA bundle combine freely, so one
worker can fetch from several hosts.

The token is sent to whichever host a `git+https://` URL names. It never
lands in the clone's `.git/config` or a process argument list, and it is
redacted from errors. The [configuration
reference](https://github.com/thejens/dbt-temporal/blob/main/docs/configuration.md#private-git-repositories)
covers the mechanism and running the image outside Kubernetes.

## Warehouse credentials

Profiles come from `dbt.profiles.existingSecret` (a Secret with a
`profiles.yml` key) or `dbt.profiles.inline`. Keep secrets out of the file
itself: reference them with `env_var()` and supply them through `envFrom` or
`extraEnv`.

dbt loads only the adapters it calls supported: Snowflake, BigQuery,
Databricks, Redshift, DuckDB, Salesforce and ClickHouse. Any other, Postgres
included, fails at startup with "adapter is not yet supported" until you set
`dbt.allowExperimentalAdapters: true`.

## Shutdown and rollouts

On SIGTERM the worker stops taking new work and drains what is in flight.
Activities still running after `worker.gracefulShutdownSeconds` are cancelled
and retried on another worker. The pod's `terminationGracePeriodSeconds` is
that window plus `worker.terminationGraceBufferSeconds`, which is time for
cancelled queries to stop. See
[Graceful Shutdown](https://github.com/thejens/dbt-temporal/blob/main/docs/deployment.md#graceful-shutdown).

Rollouts surge one pod before removing one (`maxUnavailable: 0`), so the queue
keeps a poller throughout. Set `temporal.deploymentName` for any rollout that
can change workflow code: it pins each in-flight run to the worker version that
started it.

## Scaling

`replicaCount` for a fixed size, or `keda.enabled` to scale on task-queue
backlog with [KEDA](https://keda.sh/docs/latest/scalers/temporal/) (>= 2.17),
down to zero if `keda.minReplicaCount: 0`. Keep `keda.cooldownPeriod` above the
drain window, or KEDA can scale a pod in while it is still draining. The
scaler authenticates with the same API key or mTLS Secret as the worker when
`keda.useTemporalApiKey` or `temporal.tls.existingSecret` is set.

## Security defaults

The pod runs as UID 65532 with a read-only root filesystem, no capabilities,
no privilege escalation and the `RuntimeDefault` seccomp profile. The only
writable paths are two `emptyDir`s:

- `/tmp`: dbt's resolve output, per-activity scratch space and fetched projects.
  It is also `HOME`, because `git` needs one.
- `/var/cache/dbt-temporal` (`XDG_CACHE_HOME`): ADBC warehouse drivers, which
  dbt downloads on first use.

No Service is created unless metrics need one. The worker only makes outbound
connections; the health port is for the kubelet's probes.

## Values

| Key | Default | Description |
|---|---|---|
| `temporal.address` | — | **Required.** Temporal frontend `host:port`. |
| `temporal.namespace` | `default` | |
| `temporal.taskQueue` | `dbt-tasks` | |
| `temporal.deploymentName` | `""` | Enables worker deployment versioning. Recommended. |
| `temporal.apiKey.existingSecret` / `.key` | `""` / `api-key` | Temporal Cloud API key. |
| `temporal.tls.existingSecret` | `""` | `kubernetes.io/tls` Secret for mTLS. |
| `dbt.projectDirs` | — | **Required.** Project sources, see above. |
| `dbt.target` | `""` | dbt target. Defaults to the profile's. |
| `dbt.profiles.existingSecret` / `.inline` | `""` | One of the two. |
| `dbt.allowExperimentalAdapters` | `false` | Required for Postgres and other adapters dbt marks experimental. |
| `dbt.allowedEnvOverrides` | `null` | Names a workflow's `env` may override (`ALLOWED_ENV_OVERRIDES`). `null` is unrestricted, `[]` allows none. Unrestricted, anyone who can start a workflow can point the worker's credentials at another host. See [env overrides](../../docs/env-overrides.md#security-restricting-what-a-workflow-can-override). |
| `dbt.allowedTargets` | `null` | Targets a workflow may select besides the default (`ALLOWED_TARGETS`). Same `null` / list / `[]` semantics. |
| `dbt.git.token.existingSecret` / `.key` | `""` / `token` | HTTPS access token for private repos. |
| `dbt.git.username` | `""` | Sent with the token. Host-dependent, see above. |
| `dbt.git.ssh.existingSecret` | `""` | Secret with `ssh-privatekey` and `known_hosts`. |
| `dbt.git.caBundle.configMap` / `.key` | `""` / `ca.crt` | CA bundle for a self-hosted server. |
| `artifacts.enabled` | `false` | Write `run_results.json`, `manifest.json` and the run log. |
| `artifacts.store` | `""` | `gs://…` / `s3://…`. A local path is lost with the pod. |
| `artifacts.catalog` / `.runLog` | `false` / `true` | |
| `externalPayloadStorage.enabled` | `false` | Keep large Temporal payloads out of workflow history, in `artifacts.store` (required, a bucket). Experimental in the SDK; clients must enable it too, see [deployment](../../docs/deployment.md#large-projects-and-payload-limits). |
| `externalPayloadStorage.thresholdBytes` | `null` | Smallest payload moved to the store. `null` keeps the SDK default (256 KiB). |
| `worker.gracefulShutdownSeconds` | `300` | Drain window after SIGTERM. `null` waits forever, and then requires `worker.terminationGracePeriodSeconds`. |
| `worker.terminationGraceBufferSeconds` | `60` | Added to the drain for the pod deadline. |
| `worker.terminationGracePeriodSeconds` | `null` | Overrides the computed deadline. |
| `worker.tuning` | `{}` | Any `WORKER_*` variable, as `NAME: value`. |
| `image.repository` / `.tag` / `.variant` | GHCR / appVersion / `""` | `variant: distroless` for the distroless image. |
| `replicaCount` | `1` | Ignored with KEDA. |
| `health.port` | `8080` | |
| `health.startupProbe.*` | 10s × 60 | Covers the project load before liveness applies. |
| `health.livenessProbe.*` | 15s, 5s timeout, 4 failures | |
| `metrics.enabled` / `.port` | `false` / `9464` | Prometheus exporter. |
| `metrics.service.enabled` | `false` | ClusterIP Service for the metrics port. |
| `metrics.serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor. Implies the Service. |
| `keda.*` | disabled | `minReplicaCount`, `maxReplicaCount`, `targetQueueSize`, `activationTargetQueueSize`, `queueTypes`, `cooldownPeriod`, `useTemporalApiKey`. |
| `podDisruptionBudget.enabled` / `.maxUnavailable` | `false` / `1` | |
| `serviceAccount.create` / `.name` / `.annotations` | `true` / `""` / `{}` | Annotations for workload identity. |
| `extraEnv` / `envFrom` | `[]` | Warehouse credentials, etc. |
| `extraVolumes` / `extraVolumeMounts` | `[]` | |
| `tmp.medium` / `.sizeLimit` | `""` / `1Gi` | `Memory` makes `/tmp` a tmpfs. |
| `cache.sizeLimit` | `2Gi` | |
| `resources` | 500m / 1Gi request, 2Gi limit | |
| `podSecurityContext` / `securityContext` | hardened, see above | |
| `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints`, `priorityClassName`, `imagePullSecrets` | | Standard. |

`values.schema.json` validates all of these: an unknown or misspelt key fails
the install rather than being ignored.
