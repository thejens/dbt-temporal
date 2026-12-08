# Deploying dbt-temporal

How to run the dbt-temporal worker in production: on Kubernetes with the Helm
chart, on Google Cloud Run, Compute Engine, AWS ECS/EKS or Azure, with health
checks, graceful shutdown, a read-only root filesystem and Temporal Cloud.

`dbt-temporal` is a **long-running worker process** that polls a Temporal server for tasks. It maintains a persistent gRPC connection to Temporal and executes dbt workflows as activities arrive. It optionally serves a health endpoint (see [Health Check](#health-check)), but is otherwise not an HTTP service.

This means it works well on any platform that can run a persistent container, but **cannot run on request-based serverless** like AWS Lambda or Google Cloud Functions (those expect a request→response lifecycle and cold-start per invocation; a Temporal worker must stay alive to poll).

## Container Images

Every release publishes two multi-arch (`linux/amd64`, `linux/arm64`) images to GitHub Container Registry:

| Image | Base | Use when |
|-------|------|----------|
| `ghcr.io/thejens/dbt-temporal:<version>` (also `:<major.minor>`, `:latest`) | `debian:bookworm-slim` | You fetch projects with `git+https://` / `git+ssh://`, or want a shell for debugging. Includes `git`, `openssh-client` and `libpq`. |
| `ghcr.io/thejens/dbt-temporal:<version>-distroless` (also `:distroless`) | `gcr.io/distroless/cc-debian12` | The project is baked in, mounted, or fetched from `gs://` / `s3://`. No shell, no package manager, no `git`. |

Both run the same binary, carry its license and third-party license texts under `/usr/share/doc/dbt-temporal/`, and have no default command arguments: the entrypoint is `dbt-temporal`. To build from source instead (distroless, GCS and S3 support compiled in):

```bash
docker build -f docker/Dockerfile -t dbt-temporal:dev .
```

**Baking model files into the image** (optional — alternative to fetching from git/GCS/S3 at startup):

```dockerfile
FROM ghcr.io/thejens/dbt-temporal:distroless
COPY my-dbt-project/ /dbt/project/
ENV DBT_PROJECT_DIRS=/dbt/project
```

This gives you an immutable, versioned image per model release.

## Configuration

All config is via environment variables. The important ones:

| Variable | Required | Example |
|----------|----------|---------|
| `TEMPORAL_ADDRESS` | Yes | `temporal.internal:7233` |
| `TEMPORAL_NAMESPACE` | | `default` |
| `TEMPORAL_TASK_QUEUE` | | `dbt-tasks` |
| `TEMPORAL_API_KEY` | | Temporal Cloud API key |
| `TEMPORAL_TLS_CERT` | | `/etc/temporal/client.pem` (mTLS client certificate) |
| `TEMPORAL_TLS_KEY` | | `/etc/temporal/client.key` (mTLS client private key) |
| `DBT_PROJECT_DIRS` | One of the `DBT_PROJECT_*` vars | `/dbt/project` or `git+https://github.com/org/repo.git#${GIT_COMMIT}` |
| `DBT_PROFILES_DIR` | | `/dbt/profiles` |
| `DBT_TARGET` | | `prod` |
| `WRITE_ARTIFACTS` | | `true` — write run_results.json, manifest.json, log.txt after each run (default: `false`) |
| `ARTIFACT_STORE` | | `/data/dbt-artifacts`, `gs://bucket/prefix`, or `s3://bucket/prefix` |
| `EXTERNAL_PAYLOAD_STORAGE` | | `true` — keep large Temporal payloads out of workflow history, in `ARTIFACT_STORE` (default: `false`), see [Large projects and payload limits](#large-projects-and-payload-limits) |
| `EXTERNAL_PAYLOAD_THRESHOLD_BYTES` | | `262144` — smallest payload moved to the store (default: the SDK's, 256 KiB; only read when `EXTERNAL_PAYLOAD_STORAGE` is on) |
| `TEMPORAL_DEPLOYMENT_NAME` | | `dbt-temporal-prod` — enables worker versioning, see [Workflow changes and in-flight runs](#workflow-changes-and-in-flight-runs) |
| `ALLOWED_ENV_OVERRIDES` | | `DB_SCHEMA,TENANT_ID` — the only names a workflow's `env` may override (unset: any). Set it wherever workflows can be started by someone other than the worker's operators, see [security](env-overrides.md#security-restricting-what-a-workflow-can-override) |
| `ALLOWED_TARGETS` | | `prod,staging` — the only targets a workflow may select besides the default (unset: any) |
| `NEXUS_ENABLED` | | `true` — serve `dbt_run` to other namespaces as a [Nexus operation](configuration.md#cross-namespace-invocation-nexus) |
| `DBT_ALLOW_EXPERIMENTAL_ADAPTERS` | | `true` — required for adapters dbt marks experimental, Postgres among them |
| `WORKER_TUNER` | | `fixed` (default) or `resource-based` |
| `WORKER_MAX_CACHED_WORKFLOWS` | | `1000` — workflows cached on sticky queues |
| `WORKER_STICKY_QUEUE_TIMEOUT_SECS` | | `10` — sticky queue fallback timeout |
| `WORKER_NONSTICKY_TO_STICKY_POLL_RATIO` | | `0.2` — normal-to-sticky queue poll ratio |
| `WORKER_MAX_ACTIVITIES_PER_SECOND` | | Per-worker activity rate limit |
| `WORKER_MAX_TASK_QUEUE_ACTIVITIES_PER_SECOND` | | Server-side task-queue activity rate limit |
| `WORKER_GRACEFUL_SHUTDOWN_SECS` | | After SIGTERM, how long in-flight activities may run before they are cancelled and retried elsewhere (unset: wait for them all) — see [Graceful Shutdown](#graceful-shutdown) |
| `HEALTH_PORT` | | `8080` — enables the built-in HTTP health server (off unless set; the Helm chart sets it) |
| `HEALTH_FILE` | | `/tmp/health` — explicit health file path (auto-set when `HEALTH_PORT` is used) |

Warehouse credentials are passed via `profiles.yml` or adapter-specific env vars — treat them as secrets. The full list is in [configuration](configuration.md).

### Temporal Cloud

To connect to [Temporal Cloud](https://temporal.io/cloud) instead of a self-hosted server, set the address and namespace to your Cloud endpoint and choose an authentication method.

**API key auth** (recommended — simpler to manage and rotate):

```bash
TEMPORAL_ADDRESS=<namespace>.<account>.tmprl.cloud:7233
TEMPORAL_NAMESPACE=<namespace>.<account>
TEMPORAL_API_KEY=<your-api-key>
```

**mTLS auth** (client certificate + private key):

```bash
TEMPORAL_ADDRESS=<namespace>.<account>.tmprl.cloud:7233
TEMPORAL_NAMESPACE=<namespace>.<account>
TEMPORAL_TLS_CERT=/etc/temporal/client.pem
TEMPORAL_TLS_KEY=/etc/temporal/client.key
```

TLS is enabled automatically when any auth variable is set. For mTLS, both `TEMPORAL_TLS_CERT` and `TEMPORAL_TLS_KEY` must be provided. API key and mTLS can be combined if your Cloud namespace requires both.

In Kubernetes, store the API key or certificate files as Secrets and mount/inject them:

```yaml
envFrom:
  - secretRef:
      name: temporal-cloud-credentials  # contains TEMPORAL_API_KEY
```

Or for mTLS, mount the cert files from a Secret volume:

```yaml
volumes:
  - name: temporal-tls
    secret:
      secretName: temporal-cloud-tls
containers:
  - name: worker
    volumeMounts:
      - name: temporal-tls
        mountPath: /etc/temporal
        readOnly: true
    env:
      - name: TEMPORAL_TLS_CERT
        value: /etc/temporal/client.pem
      - name: TEMPORAL_TLS_KEY
        value: /etc/temporal/client.key
```

## Health Check

The worker is not an HTTP service, but it has two built-in mechanisms for health checking:

### HTTP health server (recommended)

Set `HEALTH_PORT` to enable a built-in HTTP health endpoint. The server responds `200 OK` when healthy and `503 Service Unavailable` when stale. This works natively with any platform that supports HTTP health checks.

```bash
HEALTH_PORT=8080
```

Under the hood, the health server is backed by a canary file (`HEALTH_FILE`, defaults to `/tmp/health`) whose mtime is updated every 15 seconds. The file is considered stale after 60 seconds without an update. Setting `HEALTH_PORT` automatically enables the health file — you don't need to set `HEALTH_FILE` separately.

**Kubernetes** — HTTP liveness probe:

```yaml
livenessProbe:
  httpGet:
    path: /
    port: 8080
  initialDelaySeconds: 30
  periodSeconds: 15
```

**Cloud Run** — uses HTTP health checks natively:

```bash
gcloud run deploy dbt-temporal \
  --set-env-vars "HEALTH_PORT=8080" \
  --liveness-probe httpGet.path=/,httpGet.port=8080,periodSeconds=15
```

**ECS** — use the exec-based healthcheck subcommand (the distroless image has no `curl`):

```json
"healthCheck": {
  "command": ["CMD", "dbt-temporal", "healthcheck"],
  "interval": 15,
  "timeout": 5,
  "retries": 3,
  "startPeriod": 30
}
```

### Exec-based healthcheck subcommand

The binary includes a `healthcheck` subcommand that checks the health file's freshness and exits 0 (healthy) or 1 (stale/missing). This requires no shell or external tools — it works in the distroless image. When `HEALTH_PORT` is set, the health file is already being written, so both approaches work together.

**Kubernetes** — exec-based alternative (if you prefer exec over httpGet):

```yaml
livenessProbe:
  exec:
    command:
      - dbt-temporal
      - healthcheck
  initialDelaySeconds: 30
  periodSeconds: 15
```

The subcommand reads `HEALTH_FILE` from the environment (defaults to `/tmp/health`).

### Health file details

The health file path must be writable by the container. When using `HEALTH_PORT` without an explicit `HEALTH_FILE`, the default path is `/tmp/health`.

```bash
# Explicit health file (without HTTP server):
HEALTH_FILE=/tmp/health

# HTTP server (health file is created automatically at /tmp/health):
HEALTH_PORT=8080

# Both — HTTP server uses the explicit path:
HEALTH_FILE=/var/run/health
HEALTH_PORT=8080
```

## Filesystem Permissions

The worker never writes to the project directory (`DBT_PROJECT_DIRS`) — not even a `target/` subdirectory. All temporary files go to `/tmp`. This means baked-in Docker images can use a fully read-only filesystem with just a writable `/tmp`.

dbt's loader makes one write of its own: if the project has a `.gitignore` that does not list `dbt_internal_packages/`, it appends that line, and the load fails if it cannot. When that write would fail (a read-only root filesystem, a ConfigMap mount), the worker copies the project to `/tmp/dbtt-project-*` and loads the copy instead, so a read-only project still loads. Add `dbt_internal_packages/` to the project's `.gitignore` to skip the copy.

### Writable paths

**Always required** (cannot be disabled — dbt v2 needs filesystem paths):

| Path | Lifetime | Size | What |
|------|----------|------|------|
| `/tmp/dbtt-target-*` | Startup only — deleted after caches are populated | ~1 MB typical | dbt v2 resolve output. Read into memory, then removed. |
| `/tmp/...` (per-activity) | Seconds — auto-deleted when each activity completes | < 100 KB per activity | Ephemeral dir for dbt v2's WriteConfig output. |

**Optional** (only when the corresponding feature is enabled):

| Path | Lifetime | Size | What |
|------|----------|------|------|
| `HEALTH_FILE` (default `/tmp/health`) | Process lifetime | 0 bytes (mtime-only) | Empty file, mtime updated every 15s. |
| `/tmp/dbtt-models-*` | Process lifetime | Size of dbt project | Git clone or object download at startup. |
| `/tmp/dbtt-project-*` | Process lifetime | Size of dbt project | Copy of a read-only local project whose `.gitignore` dbt needs to update (see above). |
| `ARTIFACT_STORE` (default `/tmp/dbt-artifacts`) | **Accumulates** — one dir per workflow run | ~10-100 KB per run | `run_results.json`, `manifest.json`, `log.txt`. Only when `WRITE_ARTIFACTS=true` with a local path. |

All writable paths are under `/tmp`. Nothing accumulates in normal operation — the resolve output is cleaned up after startup and per-activity temp dirs are cleaned up after each activity. The only growth risk is `ARTIFACT_STORE` when using a local path (disabled by default; use a cloud URL like `gs://…` or `s3://…` to avoid local accumulation).

### Read-only paths

| Path | Access | Notes |
|------|--------|-------|
| `DBT_PROJECT_DIR[S]` | Read-only | Model SQL, seed CSVs, dbt_project.yml. Never written to; copied to `/tmp` when dbt would need to (see above). |
| `DBT_PROFILES_DIR` | Read-only | profiles.yml. Never written to. |
| `TEMPORAL_TLS_CERT` / `TEMPORAL_TLS_KEY` | Read-only | mTLS certificate files (if using mTLS). |

### Summary

A writable `/tmp` is the only requirement in all modes. The project directory is always read-only. A fully read-only filesystem (including `/tmp`) is not possible — dbt v2 requires filesystem paths for its resolve step and per-activity WriteConfig output. However, nothing persists in `/tmp` between restarts, and nothing accumulates during normal operation. A small `emptyDir` (or tmpfs) is sufficient.

### Kubernetes with read-only root filesystem

A single `emptyDir` on `/tmp` is all you need. Nothing accumulates — the resolve output is cleaned up after startup and per-activity temp dirs are cleaned up after each activity. A memory-backed tmpfs works well and avoids disk I/O:

```yaml
containers:
  - name: worker
    securityContext:
      readOnlyRootFilesystem: true
    volumeMounts:
      - name: tmp
        mountPath: /tmp
volumes:
  - name: tmp
    emptyDir:
      medium: Memory
      sizeLimit: 128Mi    # generous — typical peak usage is ~10 MB
```

## Graceful Shutdown

On `SIGTERM` or `SIGINT` the worker **stops taking new work and lets what is
in flight finish**:

1. Polling stops at once. No new activity starts on this worker, and nodes that
   become ready later — the next DAG level — wait for another worker.
2. Activities already running carry on. If `WORKER_GRACEFUL_SHUTDOWN_SECS` is
   unset, the worker waits for all of them, however long they take.
3. With `WORKER_GRACEFUL_SHUTDOWN_SECS` set, activities still running when it
   elapses are cancelled and reported failed, so the server retries them on
   another worker. The run itself is unaffected: it is durable on the server
   and continues wherever a worker picks it up.
4. The process exits `0` once nothing is running. A second signal exits
   immediately with an error; that is how you skip a long drain with Ctrl-C.

A cancelled activity stops dbt's warehouse work and **waits for it to stop**.
It does not abandon the query, because the abandoned query could then write
alongside its own retry. How soon that happens depends on whether the adapter
can interrupt a running statement. Embedded DuckDB cannot, so a cancelled
DuckDB model holds the shutdown until its current statement finishes.

**Kubernetes:** set `terminationGracePeriodSeconds` comfortably above
`WORKER_GRACEFUL_SHUTDOWN_SECS`. The gap is the time cancelled queries need to
stop. If the pod is `SIGKILL`ed first, its in-flight activities are only
retried once their heartbeat timeout expires (`timeouts.node_heartbeat_secs`
in `dbt_temporal.yml`, 5 minutes by default; see
[error handling](error-handling.md)).

```yaml
spec:
  terminationGracePeriodSeconds: 360   # the drain, plus time for cancels to land
  containers:
    - name: worker
      env:
        - name: WORKER_GRACEFUL_SHUTDOWN_SECS
          value: "300"
```

Without `WORKER_GRACEFUL_SHUTDOWN_SECS`, a node that outlives
`terminationGracePeriodSeconds` is killed mid-query rather than cancelled.

## Large projects and payload limits

Temporal rejects a payload of about 2 MiB (2,097,152 bytes), and the Temporal
server warns well before that. A dbt run keeps several payloads that grow with
the number of nodes it executes:

| Payload | Where it crosses Temporal |
|---------|---------------------------|
| Execution plan (levels and per-node metadata) | Result of the plan activity; carried again inside the lifecycle hook payloads |
| Run segment state (plan, this segment's node results, log lines) | Input of `save_segment_state` before a continue-as-new |
| Node results | Input of `store_artifacts` and of the `on-run-end` hook activity |
| Run output (node results of the final segment) | Workflow result, and the payload of `on_success` / `on_failure` hook child workflows |

Measured on a synthetic project: model ids of about 45 characters, three
dependencies per node, one result per node with two timing entries, an adapter
response of four fields and a stored (not inline) compiled-SQL reference, and
one 120-character log line per node. Sizes are the JSON payload in bytes:

| Nodes | Plan | Segment state | `store_artifacts` input | `on-run-end` input |
|------:|-----:|--------------:|------------------------:|-------------------:|
| 1,000 | 0.46 MB | 1.4 MB | 0.88 MB | 0.77 MB |
| 5,000 | 2.3 MB | 7.0 MB | 4.4 MB | 3.8 MB |
| 10,000 | 4.6 MB | 14.0 MB | 8.8 MB | 7.7 MB |

That is roughly 460 bytes per node for the plan, 1.4 KB for segment state, 880
bytes for `store_artifacts` and 770 bytes for `on-run-end`, so the plan reaches
the limit at about 4,500 nodes and the node-result payloads at 1,500 to 2,700.
With `WRITE_ARTIFACTS` off, compiled SQL travels inside each node result instead
of being stored: at 1.5 KB of SQL per node the same payloads reach the limit at
roughly 750 to 1,000 nodes. Longer unique ids, more dependencies and bigger
adapter responses all push the limits lower. A segment state holds only its own
segment's results, so it stays under the limit longer than the 5,000 and 10,000
node rows suggest; the plan travels whole in every one.

### Externalising payloads

Temporal's Rust SDK can move any payload above a size threshold to a store of
your choosing and leave a small reference in workflow history. dbt-temporal
provides a store backed by the same `ARTIFACT_STORE` as run artifacts, so no
second bucket or set of credentials is needed:

```bash
EXTERNAL_PAYLOAD_STORAGE=true
ARTIFACT_STORE=gs://bucket/prefix            # or s3://…
EXTERNAL_PAYLOAD_THRESHOLD_BYTES=262144      # optional; the SDK default
```

With the Helm chart, set `externalPayloadStorage.enabled` and
`artifacts.store` (the chart refuses an empty store, since the default is a
pod-local path); `WRITE_ARTIFACTS` is independent of this setting.

- Payloads land under `<ARTIFACT_STORE>/_external_payloads/`, one object per
  payload named by its SHA-256, so storing the same payload again (the SDK
  does so whenever it replays a workflow) rewrites the same object. The worker
  only reads objects under that directory, whatever a reference in a
  workflow input claims.
- At start-up the worker writes and reads back a test object, so a store that
  cannot hold payloads stops the worker rather than failing workflow tasks
  later.
- A local `ARTIFACT_STORE` works only when every worker replica sees the same
  directory, because the replica that reads a payload is rarely the one that
  wrote it. The worker logs a warning for a local path. Use a bucket.
- Nothing deletes the objects. Keep them at least as long as the Temporal
  namespace retains workflow history, with a bucket lifecycle rule: a workflow
  that replays after its payloads are gone cannot proceed. Do not move or
  rename `ARTIFACT_STORE` while workflows that used it are retained, since
  references hold the object path.
- Turn it on before the runs that need it. Turning it off while workflows
  that stored payloads are still running makes their workflow tasks fail with
  `[TMPRL1105]` until it is turned back on.
- The default threshold is the SDK's 256 KiB; payloads below it stay inline.
  Setting it to `0` offloads every payload.

**What starters and readers must configure.** Starting a workflow works
without any of this: `DbtRunInput` is small and is never offloaded. Anything
that *reads* a payload that was offloaded must be able to retrieve it. The
workflow result (`DbtRunOutput`, which carries the final segment's node
results) is offloaded when it exceeds the threshold, so a
Rust client built without a data converter that has external storage fails
with `[TMPRL1105]` from `get_result` on a large run, and the Temporal CLI and
UI show the reference JSON instead of the result. Run history is returned as
stored, references included. A starter in another language needs an
external-storage driver that reads this layout: driver name
`dbt-temporal-artifact-store`, claim field `path` holding the object path
(the object is a protobuf-encoded `Payload`). A starter that only starts
workflows and polls for completion, or reads `run_results.json` from the
artifact store, needs nothing. In Rust, build the client with the same
converter the worker uses:

```rust
let data_converter = dbt_temporal::worker::temporal::build_data_converter(&config).await?;
let client = Client::new(
    connection,
    ClientOptions::new(&config.temporal_namespace)
        .data_converter(data_converter)
        .build(),
)?;
```

The `examples/` use the `temporal` CLI, which cannot retrieve payloads, so with
the setting on their `make submit-*` targets show a reference for any result
above the threshold.

**This is experimental in the Temporal SDK.** The SDK's own documentation
marks external storage as experimental and subject to change without notice.
dbt-temporal enables the SDK's `experimental` feature on `temporalio-common`
only, which is what carries the storage types; the SDK's other experimental
surfaces (plugins, interceptors) stay off. The SDK writes the claim data into
history unencrypted, so object paths are visible to anyone who can read
history; payload bytes are as protected as the bucket is.

**When the store fails.** Storing happens when a workflow task or an activity
completes, and retrieval when one is delivered. The SDK does not retry inside
the store call:

- A workflow task that cannot store fails with the cause
  `ExternalStorageFailure`, and the server retries the task. The run does
  not fail, and it makes no progress until the store recovers.
- An activity that cannot store its result, or retrieve its input, reports a
  retryable failure, so it re-runs under its retry policy, which re-executes
  the node, and fails once the attempts are spent.
- The SDK treats every store failure alike. dbt-temporal adds "permanent
  failure, retrying will not help" to the error when the cause is one no retry
  fixes (object missing, access denied), so an operator can tell a stuck
  workflow that needs intervention from an outage that will clear.

### Alternative: a payload codec

A custom payload codec (for example compression) shrinks every payload without
an external store. It is supplied the same way, through the data converter on
the worker and every client, and the SDK applies it before the size threshold.
dbt-temporal does not ship one. A codec only moves the limit: the payloads
still grow with the project, and every reader needs the codec as well.

## Re-deploying on Changes

Two things can change: **the worker binary** and **the dbt model files**.

**Binary changes**: rebuild the Docker image and roll out as normal — but see
the determinism note below if the change touches `src/workflow/`.

### Workflow changes and in-flight runs

A Temporal workflow is replayed against its recorded history. Changes to the
*shape* of `dbt_run` that have shipped so far are guarded by `patched()`
markers, so a run recorded by an earlier release replays on the code path that
recorded it. The markers are all in
[`src/workflow/helpers/patches.rs`](../src/workflow/helpers/patches.rs), each
with the reason for it:

| Marker | What it guards |
|--------|----------------|
| `single-terminal-memo-upsert`, `bounded-memo-cadence` | When the run's memo is written |
| `ready-queue-scheduling` | Nodes start when their dependencies finish, not level by level |
| `unique-node-activity-ids` | A node's activity id is its dbt `unique_id` |
| `transitive-upstream-skip` | A skip carries through a skipped `on_error: continue` model (level loop only) |
| `finalize-runs-that-fail-outside-the-node-loop` | Failure hooks, terminal status and cancellation for a failure outside the node loop |
| `store-artifacts-of-runs-that-end-early` | Artifacts of a run that is cancelled or fails after its nodes ran |
| `failed-on-run-end-fails-the-run` | A failing `on-run-end` hook fails the run |
| `cancelled-lifecycle-hook-cancels-the-run` | A cancellation that reaches a lifecycle hook ends the run as cancelled, not as a failed hook |

A run whose selection matches nothing ends successfully with an empty plan.
This needs no marker: a plan with no nodes could not be produced before (the
plan activity failed), so no recorded history holds one, and the workflow's
commands for every plan that holds nodes are unchanged.

A change that is not guarded
this way — reordering activities, adding or removing a phase — makes an
in-flight run fail on replay with a non-determinism error once it lands on a
worker running the new binary. The markers only protect upgrades: a run started
on a newer release cannot be replayed by an older worker. Changes confined to
activity bodies (`src/activities/`) are safe: activities are not replayed.

Two ways to stay safe:

1. **Set `TEMPORAL_DEPLOYMENT_NAME`** (recommended). This enables Temporal's
   worker deployment versioning, and dbt-temporal declares `Pinned` behavior:
   an in-flight run finishes on the worker version that started it, and only
   new runs pick up the new version. A dbt run is finite, so pinned executions
   drain on their own — no manual coordination.

2. **Drain before deploying.** Without a deployment name the worker is
   unversioned, so any live run can be picked up by a new-version worker. Stop
   starting new runs, wait for in-flight ones to finish, then roll out:

   ```bash
   temporal workflow list --query 'WorkflowType="dbt_run" AND ExecutionStatus="Running"'
   ```

   A wide `build` can run for hours, so option 1 is usually the better answer
   for anything but a hand-managed deployment.

### Activity input shape and mixed-version workers

The `execute_node` and `run_project_hooks` activities receive the run's input
once (`{"compact": {"run": {"input": ..., "extra_env": ...}, ...}}`) and derive
the env, vars, target and command from it, instead of repeating them per node in
workflow history. An activity still accepts the flat shape that earlier
releases recorded, so runs in flight across an upgrade finish normally.

The reverse does not hold, by design: a worker from a release that predates the
compact shape cannot parse it and fails the attempt with a missing-field error
rather than running the node with an empty env. Temporal retries that attempt
under the node's retry policy (`max_attempts`, default 3), so a node scheduled
by a new worker and picked up by an old one succeeds only if a retry reaches an
upgraded worker in time; otherwise the node fails and the run reports it. Keep
old and new workers off the same task queue while rolling out, or use
`TEMPORAL_DEPLOYMENT_NAME` so a run stays on the version that started it.

### Workers that loaded different project revisions

Plan and node activities may run on different workers. `plan_project` selects
nodes from the project the planning worker loaded; `execute_node` then looks the
node up by `unique_id` in the project the executing worker loaded, and runs what
it finds there. The two workers are not compared: there is no project
fingerprint in the plan or the activity input. Workers on one task queue that
loaded different revisions of a project (for example `git+...#main` fetched at
different times during a rolling restart) can therefore plan on one revision and
execute on another. A node that does not exist on the executing worker fails with
`node not found`; a node that exists there with a changed body runs the changed
body, without any error.

Today's mitigation is operational. Pin the git ref to a commit or tag
(`#${GIT_COMMIT}` as below, not a branch), so every replica of a rollout loads
the same revision, and keep workers holding different revisions off the same
task queue: drain the old workers before the new ones start, or give the new
revision its own task queue. `TEMPORAL_DEPLOYMENT_NAME` does not separate
revisions by itself, because the worker's build id is the dbt-temporal version
and says nothing about the project it loaded.

**Model file changes** — two strategies:

1. **Baked into image**: rebuild the image with new model files, re-deploy. This is the simplest and most reproducible approach.

2. **Fetched at startup** via `DBT_PROJECT_DIRS=git+https://...#${GIT_COMMIT}`: update the `GIT_COMMIT` env var (or equivalent) and restart the worker. The worker fetches fresh models on boot. This avoids rebuilding the image for every model change.

   ```bash
   # Kubernetes: update env var → triggers rolling restart
   kubectl set env deployment/dbt-temporal GIT_COMMIT=abc123

   # Cloud Run worker pool: update env var → new revision
   gcloud run worker-pools update dbt-temporal --update-env-vars GIT_COMMIT=abc123
   ```

---

## 1. Kubernetes (any provider)

Use the Helm chart. It is published with every release as an OCI artifact on
GHCR, at the same version as the worker:

```bash
helm install dbt oci://ghcr.io/thejens/charts/dbt-temporal \
  --version <release> \
  --set temporal.address=temporal-frontend.temporal:7233 \
  --set temporal.deploymentName=dbt-temporal-prod \
  --set dbt.projectDirs='git+https://github.com/org/dbt-models.git#main' \
  --set dbt.profiles.existingSecret=dbt-profiles
```

It encodes what this guide describes:
- A non-root pod on a read-only root filesystem, with `emptyDir`s for `/tmp`
  and the ADBC driver cache.
- A startup probe sized for the project load.
- `terminationGracePeriodSeconds` derived from the
  [drain window](#graceful-shutdown).
- Surge-first rollouts.
- Optional Prometheus metrics, a ServiceMonitor, a PodDisruptionBudget and a
  KEDA `ScaledObject`.

Every value is documented in the
[chart README](../charts/dbt-temporal/README.md).

Model changes with a git or bucket source roll out by changing
`dbt.projectDirs`, for example to a new commit or tag. That changes the
ConfigMap's hash in the pod template, which rolls the pods.

### Scaling with KEDA

The standard Kubernetes HPA requires at least one pod running and scales on CPU/memory — neither is a good fit for a Temporal worker whose load is determined by task queue backlog, not resource usage.

[KEDA](https://keda.sh/) (Kubernetes Event-Driven Autoscaler) has a native [Temporal scaler](https://keda.sh/docs/2.18/scalers/temporal/) (since KEDA v2.17) that monitors task queue backlog size and scales workers accordingly — including **scaling to zero** when there are no pending tasks.

With the Helm chart, `keda.enabled: true` renders the `ScaledObject` below, plus a `TriggerAuthentication` when the worker uses an API key or mTLS. The manifests below are what it produces, for anyone not using the chart.

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: dbt-temporal
spec:
  scaleTargetRef:
    name: dbt-temporal          # your Deployment name
  pollingInterval: 10
  cooldownPeriod: 60
  minReplicaCount: 0            # scale to zero when idle
  maxReplicaCount: 10
  triggers:
    - type: temporal
      metadata:
        endpoint: temporal-frontend.temporal:7233
        namespace: default
        taskQueue: dbt-tasks
        targetQueueSize: "5"              # tasks-per-replica target
        activationTargetQueueSize: "1"    # backlog threshold to wake from zero
        queueTypes: workflow,activity
```

Key fields:
- `targetQueueSize` — KEDA aims for this many backlog items per replica (scales up when exceeded)
- `activationTargetQueueSize` — the threshold that triggers scale-up from zero replicas. Set to `"1"` so a single pending task wakes up a worker.
- `queueTypes` — monitor `workflow`, `activity`, or both

**Caveat on scale-to-zero**: backlog-based activation can't account for in-flight tasks or very low throughput workloads. If a worker scales down while tasks are still completing, Temporal will re-dispatch them — but there's a delay. Mitigate with a generous `cooldownPeriod` (e.g. 60-120s) and/or the HPA `scaleDown.stabilizationWindowSeconds`. For production workloads where latency matters, `minReplicaCount: 1` is safer; use zero for dev/staging or batch-only queues that sit idle most of the day.

If the Temporal server requires auth (e.g. Temporal Cloud API key), add a `TriggerAuthentication`:

```yaml
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata:
  name: temporal-auth
spec:
  secretTargetRef:
    - parameter: apiKey
      name: temporal-secret
      key: apiKey
```

Then reference it in the trigger with `authenticationRef: { name: temporal-auth }`.

## 2. Google Cloud Run

Cloud Run pulls images from Artifact Registry or Docker Hub, not GHCR. Copy the release image into Artifact Registry (or point an Artifact Registry remote repository at `ghcr.io`) and deploy from there.

**Worker pools** are Cloud Run's resource for pull-based workloads: no URL, no request routing, always-allocated CPU. A Temporal worker is exactly that, so prefer a worker pool:

```bash
gcloud run worker-pools deploy dbt-temporal \
  --image REGION-docker.pkg.dev/your-project/dbt/dbt-temporal:<version> \
  --instances 1 \
  --cpu 1 --memory 1Gi \
  --set-env-vars "TEMPORAL_ADDRESS=temporal.internal:7233,TEMPORAL_TASK_QUEUE=dbt-tasks,DBT_PROFILES_DIR=/secrets/profiles" \
  --set-secrets "/secrets/profiles/profiles.yml=dbt-profiles:latest" \
  --network your-vpc --subnet your-subnet  # if Temporal is on a private network
```

`--set-secrets` with a path mounts the Secret Manager secret as a file; `DBT_PROFILES_DIR` points at its directory.

**Services** also work, if worker pools are unavailable to you. A service must be kept alive and its CPU allocated without requests:

```bash
gcloud run deploy dbt-temporal \
  --image REGION-docker.pkg.dev/your-project/dbt/dbt-temporal:<version> \
  --no-cpu-throttle \
  --min-instances 1 \
  --cpu 1 --memory 1Gi \
  --set-env-vars "TEMPORAL_ADDRESS=temporal.internal:7233,TEMPORAL_TASK_QUEUE=dbt-tasks,HEALTH_PORT=8080,DBT_PROFILES_DIR=/secrets/profiles" \
  --set-secrets "/secrets/profiles/profiles.yml=dbt-profiles:latest" \
  --liveness-probe httpGet.path=/,httpGet.port=8080,periodSeconds=15
```

Key flags:
- `--no-cpu-throttle` — CPU is always allocated, not just during requests
- `--min-instances 1` — keeps the worker alive
- `--liveness-probe` — uses the built-in HTTP health server

**Re-deploy**: `gcloud run worker-pools update dbt-temporal --update-env-vars GIT_COMMIT=<new-sha>` (with `DBT_PROJECT_DIRS=git+https://...#${GIT_COMMIT}`) or deploy a new image tag; either creates a new revision.

## 3. Google Compute Engine

The most straightforward option. Run the container on a VM with Docker or use a Container-Optimized OS instance.

```bash
gcloud compute instances create-with-container dbt-temporal \
  --container-image ghcr.io/thejens/dbt-temporal:<version> \
  --container-env "TEMPORAL_ADDRESS=temporal.internal:7233,TEMPORAL_TASK_QUEUE=dbt-tasks" \
  --machine-type e2-small \
  --zone us-central1-a
```

**Re-deploy**: update the container image or env vars:

```bash
gcloud compute instances update-container dbt-temporal \
  --container-image ghcr.io/thejens/dbt-temporal:<new-version>
```

For HA, run multiple instances behind an instance group, or just run N independent VMs on the same task queue (Temporal distributes work automatically).

## 4. AWS — ECS or EKS

**ECS (Fargate)** is the simplest AWS option — no cluster to manage:

- Create a Task Definition with the `dbt-temporal` container image
- Run as a **Service** (not a standalone task) with `desiredCount: N`
- Pass config via environment variables, secrets via AWS Secrets Manager / Parameter Store
- Ensure the security group allows outbound to the Temporal server

```bash
# Simplified — real setup uses a task definition JSON
aws ecs create-service \
  --cluster default \
  --service-name dbt-temporal \
  --task-definition dbt-temporal:1 \
  --desired-count 2 \
  --launch-type FARGATE
```

**EKS**: the same Helm chart as section 1. Use IRSA or EKS Pod Identity (via `serviceAccount.annotations`) for `s3://` project sources and artifact stores.

**Re-deploy**: update the task definition with a new image or env var, then `aws ecs update-service --force-new-deployment`.

### Can it run on AWS Lambda?

**No.** Lambda functions have a max execution time (15 min), cold-start on each invocation, and expect a request→response pattern. A Temporal worker is a long-running process that maintains a persistent gRPC connection. These are fundamentally incompatible.

(The same applies to Google Cloud Functions and Azure Functions.)

## 5. Azure

**Azure Container Instances (ACI)** — simplest option, comparable to Fargate:

```bash
az container create \
  --resource-group mygroup \
  --name dbt-temporal \
  --image ghcr.io/thejens/dbt-temporal:<version> \
  --cpu 1 --memory 1 \
  --environment-variables \
    TEMPORAL_ADDRESS=temporal.internal:7233 \
    TEMPORAL_TASK_QUEUE=dbt-tasks \
  --restart-policy Always
```

**Azure Kubernetes Service (AKS)**: the same Helm chart as section 1.

**Azure Container Apps**: similar to Cloud Run — supports always-on containers with `--min-replicas 1`. Works but has the same caveat: it's designed for HTTP workloads, and you're paying for always-on anyway.

---

## Summary

| Platform | Complexity | Best for |
|----------|-----------|----------|
| **Kubernetes** (any) | Medium | Teams already on K8s; multiple workers; fine-grained control |
| **Cloud Run** | Low | Quick GCP deploy; a worker pool, or a service with `--no-cpu-throttle --min-instances 1` |
| **Compute Engine** | Low | Simplest GCP option; good for single-worker setups |
| **ECS Fargate** | Low-Medium | AWS without managing servers |
| **EKS** | Medium | AWS teams already on K8s |
| **Azure ACI** | Low | Simplest Azure option |
| **Lambda / Cloud Functions / Azure Functions** | N/A | **Not compatible** — worker is long-running, not request-driven |
