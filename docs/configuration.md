# Configuration Reference

Every environment variable the dbt-temporal worker reads: the Temporal connection, dbt project discovery and remote sources, artifact storage, search attributes, worker tuning and observability. All configuration is via environment variables; per-project retry, timeout and hook settings live in `dbt_temporal.yml` (see [error handling](error-handling.md) and [hooks](hooks.md)).

## Temporal Connection

| Variable | Default | Description |
|----------|---------|-------------|
| `TEMPORAL_ADDRESS` | `http://localhost:7233` | Temporal server address. Accepts both `host:port` and full URLs; bare `host:port` is auto-prefixed with `http://`. |
| `TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `TEMPORAL_TASK_QUEUE` | `dbt-tasks` | Task queue name |
| `TEMPORAL_API_KEY` | - | API key for Temporal Cloud (sent as `Authorization: Bearer` header) |
| `TEMPORAL_TLS_CERT` | - | Path to client certificate PEM file (for mTLS) |
| `TEMPORAL_TLS_KEY` | - | Path to client private key PEM file (for mTLS) |
| `TEMPORAL_DEPLOYMENT_NAME` | - | Enables [worker deployment versioning](https://docs.temporal.io/worker-versioning) under this deployment name (e.g. `dbt-temporal-prod`). Runs are `Pinned`: each finishes on the worker build that started it, so a deploy never replays an in-flight run on new code. See [deployment](deployment.md#workflow-changes-and-in-flight-runs). |
| `HOSTNAME` | `/proc/sys/kernel/hostname` | Host part of the worker identity shown in the Temporal UI, `<pid>@<hostname>`. On Kubernetes this is the pod name. |

**Temporal Cloud**: Set `TEMPORAL_API_KEY` for API-key auth (recommended) or `TEMPORAL_TLS_CERT` + `TEMPORAL_TLS_KEY` for mTLS. TLS is enabled automatically when any of these are set. The address should be `<namespace>.<account>.tmprl.cloud:7233` and the namespace `<namespace>.<account>`.

## dbt Project Discovery

Projects are discovered using a fallback chain:

| Variable | Description |
|----------|-------------|
| `DBT_PROJECT_DIRS` | Comma-separated list of project sources (local paths or remote URLs) |
| `DBT_PROJECTS_DIR` | Base directory to scan for subdirs containing `dbt_project.yml` |
| `DBT_PROJECT_DIR` | Single project directory (legacy) |

If none are set, the current working directory is used (either as a project if it contains `dbt_project.yml`, or scanned for subdirs).

**Multi-project**: When multiple projects are loaded, specify which one to run via the `project` field in the workflow input. If only one project is loaded, it is auto-selected and `project` can be omitted. Each project gets its own adapter engines and parsed state — they are fully isolated. Duplicate project names (from `dbt_project.yml`) across sources are detected at startup and cause a fatal error.

| Variable | Default | Description |
|----------|---------|-------------|
| `DBT_PROFILES_DIR` | project dir | Path to profiles.yml |
| `DBT_TARGET` | from profile | Target override |
| `DBT_ALLOW_EXPERIMENTAL_ADAPTERS` | `false` | Read by dbt. Release builds load only the adapters dbt calls supported (Snowflake, BigQuery, Databricks, Redshift, DuckDB, Salesforce, ClickHouse) and refuse any other, Postgres included, with "adapter is not yet supported". Set `true` to allow them. Debug builds (`cargo run`, the examples) allow them by default. |
| `ALLOWED_ENV_OVERRIDES` | unrestricted | Comma-separated names a workflow's `env` may contain. Unset allows any name; set to an empty string allows none. A run naming anything else fails without retry, naming the key. Exact names, no patterns. See [security](env-overrides.md#security-restricting-what-a-workflow-can-override). |
| `ALLOWED_TARGETS` | unrestricted | Comma-separated targets a workflow's `target` may select. Unset allows any; set to an empty string allows none. The worker's own default target is always selectable. A run naming another fails without retry, naming the target. |
| `GITHUB_TOKEN` | - | Auth token for private git repos over HTTPS. Falls back to `GIT_TOKEN`. See [Private Git Repositories](#private-git-repositories). |
| `GIT_USERNAME` | - | Username sent with the token, which then goes as the password. Unset sends the token as the username (GitHub, Gitea). |

## Multiple Adapters per Target

A profile target may declare more than one adapter, as a list of connections with
one marked `default: true`:

```yaml
analytics:
  target: prod
  outputs:
    prod:
      - type: snowflake
        default: true
        account: abc123
        ...
      - type: bigquery
        method: service-account
        ...
```

The worker builds one engine per declared adapter at startup and routes each node
to the engine its `+adapter` config names:

```yaml
models:
  analytics:
    reporting:
      +adapter: bigquery
```

dbt treats the `+adapter` node config as experimental and rejects it at parse
time unless the worker's environment sets
`DBT_ENGINE_EXPERIMENTAL_MULTI_ADAPTER=true`. A project using it fails to load
without that variable, and the error names it. Declaring several adapters in a
target needs no opt-in; only selecting one per node does.

Nodes that select no adapter run on the target's default, so single-adapter
projects are unaffected. A node naming an adapter the target does not declare
fails as a configuration error rather than falling back to the default — the
fallback would write it to the wrong warehouse. Project hooks (`on-run-start` /
`on-run-end`) are declared at project level, not on a node, so they always run on
the default adapter.

Per-workflow `env` overrides re-render every declared adapter, not just the
default (see [env-overrides.md](env-overrides.md)).

## Remote Project Sources

Entries in `DBT_PROJECT_DIRS` can be local filesystem paths or remote URLs. Paths without a protocol prefix are treated as local directories. Remote URLs are fetched at worker startup and scanned for `dbt_project.yml` files. Local and remote sources can be freely mixed.

**Supported URL schemes:**

| Scheme | Feature flag | Example |
|--------|-------------|---------|
| `git+https://` | none | `git+https://github.com/org/dbt-models.git#main` |
| `git+ssh://` | none | `git+ssh://git@github.com/org/dbt-models.git#main` |
| `git+file://` | none | `git+file:///srv/mirrors/dbt-models.git#main` |
| `gs://` | `gcs` | `gs://my-bucket/dbt-models` |
| `s3://` | `aws` | `s3://my-bucket/dbt-models` |

The feature flags apply only to builds from source; the released packages and container images include both.

Git sources shell out to the `git` CLI (and `ssh` for `git+ssh://`), so the worker needs them on its `PATH`. The default container image includes both. The `-distroless` image does not; with it, bake the project into the image, mount it, or fetch it from `gs://` / `s3://`.

Git URLs must be absolute (`scp`-style `git@host:path` is not accepted), and only the `https`, `ssh` and `file` transports are allowed: the worker validates the scheme at start-up and sets `GIT_ALLOW_PROTOCOL` for every git it runs, so `ext::`, `git://` and plain `http://` are refused. A repository URL or rev beginning with `-` is refused as well.

The `#rev` suffix is required for git URLs and names what to check out: a branch, a tag, or a full 40-character commit id. A branch is read once, at worker start-up, so workers started at different times can run different commits; pin a tag or commit id to make a deploy reproducible and change it deliberately. Abbreviated commit ids are not accepted, because they are indistinguishable from branch names. An optional `:subdir` can be appended to point at a subdirectory within the repo:

```
git+https://github.com/org/dbt-models.git#main:path/to/dbt
git+https://github.com/org/dbt-models.git#3f9c2e1d8b7a6c5f4e3d2c1b0a9f8e7d6c5b4a39:path/to/dbt
```

When a subdirectory is specified, only that path is scanned for `dbt_project.yml` files.

```bash
# Git (public repo)
DBT_PROJECT_DIRS=git+https://github.com/org/dbt-models.git#main cargo run

# Git (subdirectory — dbt project lives under path/to/dbt/)
DBT_PROJECT_DIRS=git+https://github.com/org/monorepo.git#main:path/to/dbt cargo run

# Git (private repo, GitHub Actions)
GITHUB_TOKEN=${{ secrets.GITHUB_TOKEN }} \
  DBT_PROJECT_DIRS=git+https://github.com/org/dbt-models.git#main cargo run

# S3
DBT_PROJECT_DIRS=s3://my-bucket/dbt-models cargo run --features aws

# Mix local + remote
DBT_PROJECT_DIRS=/local/analytics,git+https://github.com/org/shared-models.git#main cargo run
```

### Private Git Repositories

Every git invocation is unattended (`GIT_TERMINAL_PROMPT=0`): a repository that needs credentials the worker does not have fails start-up with git's error instead of waiting on a prompt.

**HTTPS with a token.** Set `GITHUB_TOKEN` or `GIT_TOKEN`. The worker hands it to git as a `url.<authenticated>.insteadOf` rewrite in `GIT_CONFIG_*` environment variables, so it never appears in a process argument list or in the clone's `.git/config`, and it is redacted from errors. It is sent to whichever host the `git+https://` URL names, self-hosted ones included. Hosts disagree on where the token goes, which `GIT_USERNAME` covers:

| Host | Token | `GIT_USERNAME` |
|------|-------|----------------|
| GitHub (incl. Enterprise Server) | fine-grained PAT, or a GitHub App installation token | unset, or `x-access-token` |
| GitLab (incl. self-managed) | project/group access token, or deploy token | `oauth2`, or the deploy token's username |
| Bitbucket Cloud | repository access token | `x-token-auth` |
| Azure DevOps | PAT | any non-empty name |
| Gitea / Forgejo | access token | unset |

An installation token expires after an hour, but the worker clones only at start-up, so that is enough as long as whatever supplies the token mints a fresh one for each worker start. A read-only deploy token scoped to the one repository is the narrowest credential that works.

**SSH.** `git+ssh://` uses the `ssh` client, configured the way git always configures it: point `GIT_SSH_COMMAND` at a key and a `known_hosts` file. Pre-seed the host key rather than disabling the check:

```bash
ssh-keyscan -t ed25519 git.example.com > known_hosts   # verify the fingerprint out of band
GIT_SSH_COMMAND="ssh -i /secrets/id_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=/secrets/known_hosts -o StrictHostKeyChecking=yes -o BatchMode=yes" \
  DBT_PROJECT_DIRS=git+ssh://git@git.example.com/data/models.git#v1.4.0 cargo run
```

`ssh` refuses a private key that other users can read, and it needs a passwd entry for the UID it runs as. The release image has one for UID 65532 (`nonroot`, home `/tmp`), the UID the Helm chart runs as.

**Self-hosted with a private CA.** Point `GIT_SSL_CAINFO` at the CA bundle. Any other git setting can be supplied the same way through git's own `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_<n>` / `GIT_CONFIG_VALUE_<n>` variables; the worker appends its token rewrite after them.

**Docker:**

```bash
# HTTPS token, GitLab
docker run -e GIT_TOKEN -e GIT_USERNAME=oauth2 \
  -e DBT_PROJECT_DIRS='git+https://gitlab.example.com/data/models.git#3f9c2e1d8b7a6c5f4e3d2c1b0a9f8e7d6c5b4a39' \
  ghcr.io/thejens/dbt-temporal:latest

# SSH key and known_hosts mounted read-only
docker run -v "$PWD/git-ssh:/secrets:ro" \
  -e GIT_SSH_COMMAND='ssh -i /secrets/id_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=/secrets/known_hosts -o StrictHostKeyChecking=yes -o BatchMode=yes' \
  -e DBT_PROJECT_DIRS='git+ssh://git@github.com/org/models.git#main' \
  ghcr.io/thejens/dbt-temporal:latest
```

On Kubernetes, the Helm chart's `dbt.git` values wire all of this up from Secrets; see its [README](../charts/dbt-temporal/README.md#private-git-repositories).

## Artifact Storage

| Variable | Default | Description |
|----------|---------|-------------|
| `WRITE_ARTIFACTS` | `false` | Enable artifact writing (`run_results.json`, `manifest.json`, `log.txt`) after each run |
| `ARTIFACT_STORE` | `/tmp/dbt-artifacts` | Local path or cloud URL (`gs://…`, `s3://…`). Cloud URLs require the `gcs` or `aws` feature; released packages and images include both. |
| `WRITE_RUN_LOG` | `true` | Write a CLI-style run log (`log.txt`) to the artifact store alongside `run_results.json` |
| `WRITE_CATALOG` | `false` | Also generate a partial `catalog.json` (`dbt docs generate` equivalent): per-relation column names and types from the warehouse for every node the run built plus all sources. Table types come from each node's materialization; comments/owner/stats are omitted. Catalog problems are logged but never fail the run. Requires `WRITE_ARTIFACTS=1`. |
| `EXTERNAL_PAYLOAD_STORAGE` | `false` | Keep large Temporal payloads (plans, run state, node results) out of workflow history by writing them to `ARTIFACT_STORE` and leaving a reference. For projects with thousands of nodes; see [Large projects and payload limits](deployment.md#large-projects-and-payload-limits). Works without `WRITE_ARTIFACTS`. |
| `EXTERNAL_PAYLOAD_THRESHOLD_BYTES` | SDK default (256 KiB) | Smallest payload moved to the store. Only read when `EXTERNAL_PAYLOAD_STORAGE` is on. |

`ARTIFACT_STORE` accepts the same URL schemes as `DBT_PROJECT_DIRS`. The feature flags matter only when building from source: the released `.deb`, `.rpm` and container images are built with `gcs` and `aws`.

| Scheme | Feature flag | Auth | Example |
|--------|-------------|------|---------|
| local path | none | — | `/data/dbt-artifacts` |
| `gs://` | `gcs` | Application Default Credentials | `gs://my-bucket/dbt-artifacts` |
| `s3://` | `aws` | `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars | `s3://my-bucket/dbt-artifacts` |

```bash
# Local (default)
ARTIFACT_STORE=/data/dbt-artifacts cargo run

# GCS (uses ADC — no extra config needed on GCE/Cloud Run)
cargo build --features gcs
ARTIFACT_STORE=gs://my-bucket/dbt-artifacts cargo run

# S3 / Minio
cargo build --features aws
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_ENDPOINT=http://minio:9000 AWS_ALLOW_HTTP=true \
  ARTIFACT_STORE=s3://my-bucket/dbt-artifacts cargo run
```

### Run Log

When `WRITE_RUN_LOG` is enabled (the default), each workflow run writes a `log.txt` to the artifact store containing high-level, dbt-CLI-style output:

```
Running with dbt-temporal=<version>
Found 5 models, 3 tests, 2 seeds
Concurrency: 3 parallel levels

1 of 10 START table_model waffle_hut.stg_customers
2 of 10 START table_model waffle_hut.stg_orders
  => table_model waffle_hut.stg_customers  [OK in 1.23s]
  => table_model waffle_hut.stg_orders  [OK in 0.89s]
3 of 10 START view_model waffle_hut.customers
  => view_model waffle_hut.customers  [OK in 0.45s]
...

Finished running 10 nodes in 15.30s.
Done. PASS=7 WARN=1 ERROR=1 SKIP=1 TOTAL=10
```

The log path is returned in `DbtRunOutput.log_path` and `StoreArtifactsOutput.log_path`. Set `WRITE_RUN_LOG=false` to disable.

## Search Attributes

Workflows automatically upsert [Temporal search attributes](https://docs.temporal.io/visibility#search-attribute) for filtering and querying in the Temporal UI.

**Dynamic attributes** (set automatically from each workflow's input):

| Attribute | Description |
|-----------|-------------|
| `DbtProject` | Resolved project name |
| `DbtCommand` | The dbt command: `run`, `build`, `test`, `seed`, `snapshot`, `compile`, `list`, `source-freshness` or `freshness` |
| `DbtTarget` | Target name (only if specified in workflow input) |
| `DbtSelector` | The `--select` expression (only if specified in workflow input) |
| `DbtStatus` | Run outcome — starts at `running`, then re-upserted to `passed` / `failed` / `skipped` / `cancelled` when the run ends, so you can filter the workflow list by outcome |

**Static attributes** can be added via the `TEMPORAL_SEARCH_ATTRIBUTES` env var — a JSON object of string key-value pairs applied to every workflow run by this worker:

```bash
export TEMPORAL_SEARCH_ATTRIBUTES='{"env":"prod","team":"data-eng"}'
```

Static values take precedence over dynamic ones if the same key is used.

> [!IMPORTANT]
> Search attributes must be [registered on the Temporal namespace](https://docs.temporal.io/visibility#custom-search-attributes) before they can be used. At startup the worker queries the namespace for registered attributes and **silently skips** any that are not registered — workflows will not fail, but unregistered attributes won't appear in the UI. Register them with:
> ```bash
> temporal operator search-attribute create --name DbtProject --type Keyword
> temporal operator search-attribute create --name DbtCommand --type Keyword
> temporal operator search-attribute create --name DbtTarget --type Keyword
> temporal operator search-attribute create --name DbtSelector --type Keyword
> temporal operator search-attribute create --name DbtStatus --type Keyword
> ```
> If the operator service is unreachable (e.g. some Temporal Cloud configurations), the worker logs a warning and skips all attribute upserts.

## Health Check

| Variable | Default | Description |
|----------|---------|-------------|
| `HEALTH_PORT` | - | Port for the built-in HTTP health server (`200 OK` when healthy, `503` when stale) |
| `HEALTH_FILE` | - | Path to the health file touched every 15s. Defaults to `/tmp/health` when `HEALTH_PORT` is set. |

**Healthcheck subcommand**: `dbt-temporal healthcheck` checks if the health file exists and was modified within the last 60 seconds. Exits `0` if healthy, `1` if stale. Designed for Kubernetes exec liveness probes (no curl/wget needed in the container image). Reads `HEALTH_FILE` (defaults to `/tmp/health`).

## Worker Tuning

Controls how many tasks the worker processes concurrently. Two modes are available, selected via the `WORKER_TUNER` env var.

**Fixed mode** (default) — simple concurrency caps:

| Variable | Default | Description |
|----------|---------|-------------|
| `WORKER_MAX_CONCURRENT_WORKFLOW_TASKS` | `200` | Max concurrent workflow tasks |
| `WORKER_MAX_CONCURRENT_ACTIVITIES` | `100` | Max concurrent activity tasks |
| `WORKER_MAX_CONCURRENT_LOCAL_ACTIVITIES` | `100` | Max concurrent local activity tasks |

**Resource-based mode** (`WORKER_TUNER=resource-based`) — dynamically adjusts slot availability using PID controllers that track system memory and CPU. The worker backs off when the machine is under pressure, preventing OOM kills and CPU starvation.

| Variable | Default | Description |
|----------|---------|-------------|
| `WORKER_RESOURCE_TARGET_MEM` | `0.8` | Target memory utilization (0.0–1.0). Slots are withheld above this threshold. |
| `WORKER_RESOURCE_TARGET_CPU` | `0.9` | Target CPU utilization (0.0–1.0). |
| `WORKER_RESOURCE_ACTIVITY_MIN_SLOTS` | `1` | Minimum activity slots issued regardless of resource pressure |
| `WORKER_RESOURCE_ACTIVITY_MAX_SLOTS` | `500` | Hard ceiling on concurrent activity slots |

The resource-based tuner is cgroup-aware: in containers with CPU/memory limits, it reads from `/sys/fs/cgroup` rather than host-level metrics.

**Polling, caching & timing** — applies to both modes:

| Variable | Default | Description |
|----------|---------|-------------|
| `WORKER_MAX_CACHED_WORKFLOWS` | `1000` | Number of workflows kept cached on sticky queues (LRU eviction). Higher values reduce replay overhead for concurrent workflows. |
| `WORKER_STICKY_QUEUE_TIMEOUT_SECS` | `10` | How long a workflow task can sit on the sticky queue before falling back to the normal (non-sticky) task queue. Lower values reduce latency on fallback at the cost of more replays. |
| `WORKER_NONSTICKY_TO_STICKY_POLL_RATIO` | `0.2` | Ratio of non-sticky to sticky queue pollers (0.0–1.0). Higher values make the worker poll the normal queue more aggressively, reducing fallback latency when sticky delivery fails. |
| `WORKER_POLLER_AUTOSCALING` | off | Set to `1` to scale the number of open task-queue poll calls from server backlog feedback instead of the SDK's fixed default (5). Wide DAG levels schedule many activities at once; more pollers pick them up faster. |
| `WORKER_POLLER_MIN` | `1` | Minimum open poll calls (autoscaling mode only). |
| `WORKER_POLLER_MAX` | `100` | Maximum open poll calls (autoscaling mode only). |
| `WORKER_POLLER_INITIAL` | `5` | Poll calls opened before scaling feedback kicks in (autoscaling mode only). |

**Rate limiting & shutdown** — applies to both modes:

| Variable | Default | Description |
|----------|---------|-------------|
| `WORKER_MAX_ACTIVITIES_PER_SECOND` | unlimited | Per-worker rate limit on activities/second. Useful for protecting downstream warehouses from burst load. |
| `WORKER_MAX_TASK_QUEUE_ACTIVITIES_PER_SECOND` | unlimited | Server-side rate limit on activities/second for the entire task queue (across all workers). |
| `WORKER_GRACEFUL_SHUTDOWN_SECS` | none | After `SIGTERM`/`SIGINT`, how long (in seconds) in-flight activities may keep running before they are cancelled and retried on another worker. Without this, the worker waits for all of them. New work stops at the signal either way; see [Graceful Shutdown](deployment.md#graceful-shutdown). |

**Priority scheduling** — when activity slots are scarce (rate limits, resource-based tuning, or many concurrent runs on one task queue), Temporal can dispatch backlogged activities in a smarter order:

| Variable | Default | Description |
|----------|---------|-------------|
| `TEMPORAL_PRIORITY_SCHEDULING` | off | Set to `1` to attach a priority key and fairness key to every node activity. |

With the flag on, each node gets a priority key (1–5) derived from its critical-path height: nodes with long chains of dependents run first, so the DAG's longest path — which bounds total run time — is never starved by wide, shallow parts of the graph. The workflow also starts ready nodes in priority-key order. Each activity also carries the run's `invocation_id` as a fairness key, so concurrent dbt runs sharing a task queue split worker capacity evenly instead of first-come-first-served.

Requires Temporal server ≥ 1.31; older servers silently ignore the fields, so the flag is safe to enable everywhere.

**Worker metrics** — Temporal SDK metrics (task slot usage, schedule-to-start latency, poll counts, sticky cache hit rate, …). These are the numbers to watch when tuning the options above:

| Variable | Default | Description |
|----------|---------|-------------|
| `TEMPORAL_METRICS_EXPORTER` | `none` | `prometheus` serves a scrape endpoint from the worker; `otlp` pushes to an OpenTelemetry collector. |
| `TEMPORAL_METRICS_PROMETHEUS_ADDR` | `0.0.0.0:9464` | Bind address for the Prometheus scrape endpoint. |
| `TEMPORAL_METRICS_OTLP_URL` | `$OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP collector endpoint (required for `otlp` if the standard OTEL var is unset). |
| `TEMPORAL_METRICS_OTLP_PROTOCOL` | `grpc` | `grpc` (collector port 4317) or `http` (port 4318). |
| `TEMPORAL_METRICS_OTLP_HEADERS` | none | Comma-separated `key=value` pairs sent with each export (e.g. auth). |

```bash
# Fixed: limit to 50 concurrent activities
WORKER_MAX_CONCURRENT_ACTIVITIES=50 cargo run

# Resource-based: auto-scale, back off at 70% memory
WORKER_TUNER=resource-based WORKER_RESOURCE_TARGET_MEM=0.7 cargo run

# Reduce sticky queue fallback latency
WORKER_STICKY_QUEUE_TIMEOUT_SECS=5 WORKER_NONSTICKY_TO_STICKY_POLL_RATIO=0.4 cargo run

# Rate-limit BigQuery API calls, graceful 30s shutdown
WORKER_MAX_ACTIVITIES_PER_SECOND=10 WORKER_GRACEFUL_SHUTDOWN_SECS=30 cargo run
```

## Cross-Namespace Invocation (Nexus)

| Variable | Default | Description |
|----------|---------|-------------|
| `NEXUS_ENABLED` | off | Serve `dbt_run` as a [Nexus](https://docs.temporal.io/nexus) operation, so workflows in other namespaces can run dbt through a Nexus endpoint. |

The worker serves one operation on its own task queue:

| Service | Operation | Input | Output |
|---------|-----------|-------|--------|
| `DbtService` | `run` | the [`dbt_run` input](workflow-input.md) | the `dbt_run` output |

Point an endpoint at the worker's namespace and task queue:

```bash
temporal operator nexus endpoint create \
  --name dbt \
  --target-namespace analytics \
  --target-task-queue dbt-tasks
```

Any SDK that supports Nexus can call it. From Python:

```python
@nexusrpc.service(name="DbtService")
class DbtService:
    run: nexusrpc.Operation[dict, dict]

dbt = workflow.create_nexus_client(service=DbtService, endpoint="dbt")
result = await dbt.execute_operation(
    DbtService.run, {"command": "build", "select": "tag:nightly"}
)
```

Each call starts a workflow named `dbt-run-nexus-<request id>`. The operation
completes when the run does, following it if it continues as new, and cancelling
the operation cancels the run. Retries of one request never start a second run.
An unknown `command` fails the call at once, without starting a workflow.

Set the caller's schedule-to-close timeout to longer than the run takes. Anyone
allowed to call the endpoint can start runs with any `env` and `target`, unless
the worker [restricts overrides](env-overrides.md).

Nexus support is experimental in the Temporal Rust SDK.

## Observability

### Workflow Memos

The workflow stores live metadata in [Temporal memos](https://docs.temporal.io/workflows#memo), visible in the Temporal UI under the "Memo" tab:

| Memo key | Updated | Contents |
|----------|---------|----------|
| `command` | Once (at start) | Workflow input metadata: command, project, select, exclude, target, full_refresh, fail_fast, vars |
| `node_status` | Periodically | Map of `unique_id` → status (`pending`, `running`, `success`, `warn`, `error`, `skipped`, `cancelled`) |
| `node_status_summary` | Periodically | How many nodes are in each state, plus how many `node_status` left out |
| `log` | Periodically | Tail of the CLI-style run log (last 200 lines) |

The memo is written once when the first nodes start, then about twenty times over a run regardless of its size, and sooner after a failure. A memo upsert is a workflow history event carrying a full snapshot, so it is not written per node. The terminal flush publishes every node's final state, and the `run_status` query is free and refreshes whenever a node starts or finishes.

`node_status` and `log` are each capped in **bytes** (16 KB and 12 KB) to stay within Temporal memo size limits, because neither an entry count nor a line count bounds what is written: node ids are unique-id strings, and one adapter error can outweigh a hundred progress lines.

A node reports `warn` when it completed and found something worth seeing: a data test over its `warn_if` threshold but under `error_if`, or a source past `warn_after` but not `error_after`. It is not a failure and never gates the run — it is kept apart from `success` so a run that found something is not reported as one that found nothing, which is how dbt reports it too.

When `node_status` cannot show every node it keeps the running ones first, then pending, then finished — what a run is doing now and what is next. `node_status_summary` always totals the whole run, so a trimmed tree still adds up, and its `omitted` count says how many nodes are not shown. The full run log is written to the artifact store at workflow completion.

### Live Run Control (query & update handlers)

The workflow exposes handlers for live inspection and control — cheaper than `describe` + memo decoding and not subject to memo truncation:

```bash
# Live progress: phase, per-status node counts, level progress, effective fail_fast
temporal workflow query -w <workflow-id> --type run_status

# Toggle fail-fast mid-run (applies to the next scheduling decision)
temporal workflow update execute -w <workflow-id> --name set_fail_fast -i true
```

`run_status` returns `{phase, total_nodes, total_levels, completed_levels, succeeded, warned, failed, skipped, running, fail_fast}`. The snapshot refreshes whenever a node starts or finishes; `completed_levels` counts the leading plan levels whose nodes have all finished. `set_fail_fast` overrides the workflow input's `fail_fast` for the remainder of the run and returns the applied value.

### Per-Node Activity Names

Each dbt node uses the `summary` field on the Temporal activity to display a descriptive label in the UI Gantt chart (e.g. `model:stg_customers`, `test:not_null_orders_id`, `seed:raw_orders`). The `activity_id` is the node's dbt `unique_id` (e.g. `model.shop.stg_customers`): labels repeat across packages, model versions and tests, while Temporal needs ids to be unique among a workflow's open activities. Runs recorded before this keep the label as their activity id.

### Console Logging

Without OTLP export, the worker logs human-readable lines to stdout, filtered by `RUST_LOG` (default `info`). They are coloured only when stdout is a terminal and `NO_COLOR` is unset, so `kubectl logs` and log collectors get plain text.

### OpenTelemetry Export (dbt traces & logs)

`DBT_EXPORT_TO_OTLP=1` replaces the default console-logging stack with dbt v2's own telemetry pipeline: structured dbt events (adapter `QueryExecuted`, connection-pool waits, …) export as OTEL traces and logs over OTLP/HTTP, alongside console output.

| Variable | Default | Description |
|----------|---------|-------------|
| `DBT_EXPORT_TO_OTLP` | off | Set to `1` to enable the dbt telemetry pipeline with OTLP export. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | none | Standard OTEL collector endpoint — must accept OTLP over **HTTP** (port 4318). Per-signal overrides (`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`) also work. Without an endpoint the OTLP layer stays disabled. |
| `DBT_LOG_LEVEL` | `info` | Console verbosity in OTLP mode (`error`/`warn`/`info`/`debug`/`trace`). The default stack uses `RUST_LOG` instead. |
| `DBT_LOG_FORMAT` | `default` | Console format in OTLP mode: `text`, `json`, `default`, or `otel`. Use `json` for log collectors. |

Trade-offs in OTLP mode: console output is rendered by dbt's log consumer (not `tracing_subscriber::fmt`), so `RUST_LOG` per-module directives don't apply. Worker metrics are configured separately via `TEMPORAL_METRICS_EXPORTER` (see Worker Tuning) — note Temporal metrics default to OTLP/**gRPC** (port 4317) while dbt traces use OTLP/**HTTP** (port 4318); a standard otel-collector listens on both.

**Per-run traces.** Every `execute_node` activity emits the same `Invocation` → `NodeEvaluated` span pair the dbt CLI emits, with the node outcome (success/error/skipped/cancelled) recorded on the span. The OTLP `trace_id` is the run's `invocation_id` (UUID bytes), so all activities of one workflow run form a single trace even across workers — look up a run in your tracing backend by its invocation id from the Temporal UI memo.
