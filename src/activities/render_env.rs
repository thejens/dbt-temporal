//! Per-activity Jinja environment + adapter setup, shared by every activity
//! that renders dbt templates against the warehouse.
//!
//! `execute_node` and `run_project_hooks` both need the same thing: a private
//! clone of the worker's Jinja environment with this workflow's overrides
//! applied, bound to an adapter that may itself have been rebuilt from
//! per-workflow credentials. Building it in one place keeps the two paths from
//! drifting apart (a global registered on only one of them would behave
//! differently in hooks and in models).
//!
//! Everything here is per-activity by construction — the worker's parsed
//! project in `WorkerState` is never mutated, so concurrent workflows stay
//! isolated. The one thing activities share is the engine set a given override
//! rebuilds to, which holds no per-activity state.

use std::collections::BTreeMap;
use std::sync::Arc;

use dbt_jinja_utils::jinja_environment::JinjaEnv;
use minijinja_contrib::modules::py_datetime::datetime::PyDateTime;
use minijinja_contrib::modules::pytz::PytzTimezone;

use crate::error::DbtTemporalError;
use crate::worker_state::WorkerState;

use super::node_helpers::{json_to_minijinja, patch_target_global};

/// The per-workflow overrides an activity applies on top of worker state.
#[derive(Debug, Clone, Copy)]
pub struct RenderOverrides<'a> {
    /// `env_var()` overrides for this workflow.
    pub env: &'a BTreeMap<String, String>,
    /// `--target` override, if any.
    pub target: Option<&'a str>,
    /// `--vars` overrides for this workflow.
    pub vars: &'a BTreeMap<String, serde_json::Value>,
    /// `--full-refresh` for this workflow.
    pub full_refresh: bool,
    /// The token the adapter aborts on.
    ///
    /// One per unit of work, not the worker's own: the token is what lets a
    /// cancelled activity stop the query it started, and a shared source would
    /// mean cancelling one node cancels every node on the worker. It lives on
    /// the per-activity `Adapter`, never on an engine, which is what lets
    /// engines be shared between activities. It must outlive the render — the
    /// token holds only a `Weak` ref to its source, so a dropped source reads as
    /// "already cancelled".
    pub cancellation: &'a dbt_common::cancellation::CancellationToken,
    /// The run's invocation id, rendered as `{{ invocation_id }}`.
    pub invocation_id: &'a str,
    /// When the run started, rendered as `{{ run_started_at }}`. `None` for an
    /// activity input recorded before the start time travelled with it; the
    /// render then keeps the value the worker parsed the project with.
    pub run_started_at: Option<chrono::DateTime<chrono::Utc>>,
    /// The node's dbt thread, rendered as `{{ thread_id }}`. `None` outside a
    /// node.
    pub thread_id: Option<&'a str>,
}

/// A configured render environment, valid for one activity invocation.
pub struct RenderEnv {
    /// The activity's private Jinja environment.
    pub jinja_env: JinjaEnv,
    /// Adapter bound to the (possibly rebuilt) engine.
    pub adapter: Arc<dbt_adapter::Adapter>,
    /// Profile schema after env overrides — `None` when the shared startup
    /// engine is in use and nothing needs patching.
    pub env_schema: Option<String>,
    /// Profile database after env overrides, same conditions as `env_schema`.
    pub env_database: Option<String>,
}

impl std::fmt::Debug for RenderEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RenderEnv")
            .field("env_schema", &self.env_schema)
            .field("env_database", &self.env_database)
            .finish_non_exhaustive()
    }
}

/// Build the render environment for one activity invocation.
///
/// `adapter_type` is the adapter the work runs on: a node's
/// `NodeBaseAttributes::adapter` (already resolved to the target's default when
/// the node selected none), or the default for work with no node behind it.
/// Naming it is mandatory so no caller can drift onto the default engine by
/// omission while its macros dispatch on a different dialect.
///
/// `context` names the caller in error messages ("node", "on_run_start", …).
pub fn prepare_render_env(
    state: &WorkerState,
    overrides: &RenderOverrides<'_>,
    adapter_type: dbt_adapter::AdapterType,
    context: &str,
) -> Result<RenderEnv, DbtTemporalError> {
    // The plan activity already refused a caller's own overrides; this is the
    // one place every activity applies them, and it also sees the env a
    // `pre_run` hook added, which the plan could not.
    state
        .override_policy
        .check(overrides.env, overrides.target, &state.default_target)?;

    let mut jinja_env = (*state.jinja_env).clone();

    override_env_var(&mut jinja_env, overrides.env);
    override_vars(&mut jinja_env, overrides.vars);
    override_flags(&mut jinja_env, overrides);

    // Use rebuilt engines only when this workflow can resolve to a
    // different profile than the worker's startup one — a rebuild re-renders
    // the profile and opens fresh connections, so it is not worth doing when
    // nothing can change. Two things change it: a `target` that names another
    // `outputs:` block (different credentials, schema and database, whether or
    // not the profile reads env vars), and `env` overrides on a profile that
    // reads env vars at all.
    let target_changed = overrides.target.is_some_and(|t| t != state.default_target);
    let env_changed = state.profile_env_vars.affected_by(overrides.env.keys());
    let (engine, env_schema, env_database) = if target_changed || env_changed {
        // Shared with every other activity that resolves to the same target and
        // profile-visible env: the rebuild is built once, by whichever of them
        // gets here first.
        let result =
            crate::worker::rebuild_adapter_engines_shared(state, overrides.target, overrides.env)
                .map_err(|e| {
                DbtTemporalError::Configuration(format!(
                    "rebuilding adapter engines for {context}: {e:#}"
                ))
            })?;
        let engine = result.engines.get(adapter_type, context)?;
        // This node's adapter, not the default's: a target declaring several
        // adapters gives each its own schema and database.
        let resolved = result.target_for(adapter_type);
        (engine, Some(resolved.schema), resolved.database)
    } else {
        (state.adapter_engines.get(adapter_type, context)?, None, None)
    };

    discard_stale_relation_cache(engine.as_ref());

    let adapter_impl = dbt_adapter::AdapterImpl::new(engine, None);
    let adapter = Arc::new(dbt_adapter::Adapter::new(
        Arc::new(adapter_impl),
        None, // time_machine
        overrides.cancellation.clone(),
    ));

    // Registers adapter/api/dialect globals and sets lenient undefined behavior.
    dbt_jinja_utils::phases::configure_compile_and_run_jinja_environment(
        &mut jinja_env,
        Arc::clone(&adapter),
    );

    set_run_globals(&mut jinja_env, overrides);

    // Set `execute` as a GLOBAL, not just a context variable. dbt-fusion only
    // puts it in the context built by `build_compile_and_run_base_context`,
    // which does not propagate into cross-template macro calls — a package
    // macro dispatched from a model that branches on `{% if execute %}` would
    // otherwise see it undefined (upstream issue #1289, closed as not-planned).
    jinja_env
        .env
        .add_global("execute", minijinja::Value::from(true));

    // Must run after `configure_compile_and_run_jinja_environment`: it reads
    // the current `target` back out by rendering a template, which needs the
    // fully configured environment.
    if let Some(schema) = env_schema.as_deref() {
        patch_target_global(&mut jinja_env, schema, env_database.as_deref(), overrides.target)
            .map_err(|e| {
                DbtTemporalError::Configuration(format!(
                    "applying the resolved target to the render context for {context}: {e:#}"
                ))
            })?;
    }

    Ok(RenderEnv {
        jinja_env,
        adapter,
        env_schema,
        env_database,
    })
}

/// Point `invocation_id` and `run_started_at` at this activity's run, and
/// `thread_id` at its node.
///
/// dbt sets the first two once, when it parses the project. A worker parses once and
/// then serves many runs, so left alone every model would render the time the
/// worker started and one id for all runs. They are globals, like dbt's, so a
/// macro called from a model or a hook sees them too. `run_started_at` is the
/// same timezone-aware datetime object dbt builds, so `strftime` and the rest of
/// its methods work.
fn set_run_globals(jinja_env: &mut JinjaEnv, overrides: &RenderOverrides<'_>) {
    jinja_env
        .env
        .add_global("invocation_id", minijinja::Value::from(overrides.invocation_id));
    set_invocation_args_id(jinja_env, overrides.invocation_id);
    if let Some(thread_id) = overrides.thread_id {
        jinja_env
            .env
            .add_global("thread_id", minijinja::Value::from(thread_id));
    }
    if let Some(started_at) = overrides.run_started_at {
        jinja_env.env.add_global(
            "run_started_at",
            minijinja::Value::from_object(PyDateTime::new_aware(
                started_at.with_timezone(&chrono_tz::Tz::UTC),
                Some(PytzTimezone::new(chrono_tz::Tz::UTC)),
            )),
        );
    }
}

/// Replace the id inside `invocation_args_dict`, which packages log as a whole.
fn set_invocation_args_id(jinja_env: &mut JinjaEnv, invocation_id: &str) {
    let Some(args) = jinja_env.env.get_global("invocation_args_dict") else {
        return;
    };
    let Ok(keys) = args.try_iter() else {
        return;
    };
    let args: BTreeMap<String, minijinja::Value> = keys
        .filter_map(|key| {
            let name = key.as_str()?.to_string();
            let value = if name.eq_ignore_ascii_case("invocation_id") {
                minijinja::Value::from(invocation_id)
            } else {
                args.get_item(&key).ok()?
            };
            Some((name, value))
        })
        .collect();
    jinja_env
        .env
        .add_global("invocation_args_dict", minijinja::Value::from(args));
}

/// Drop the engine's relation cache before rendering.
///
/// dbt-fusion's relation cache is built for the CLI's one-shot lifetime: the
/// first existence check lists the whole schema and marks it **complete**, and
/// nothing writes back to it when a materialization then creates or drops a
/// relation (the bundled macros have no `cache_added` / `cache_dropped` calls).
/// For the CLI that is fine — the process exits and the next invocation starts
/// empty.
///
/// A dbt-temporal worker outlives the run and shares one engine across every
/// workflow, so that cache goes stale the moment the first node materializes.
/// The failure is not a cache miss — a miss would fall back to the warehouse.
/// It is worse: `get_relation` sees "schema cached and complete, relation not
/// in it" and reports the relation *definitively absent*. The materialization
/// then skips dropping the existing relation and fails renaming its temp table
/// over the top ("another entry with this name already exists"), so the second
/// run of any model against a still-live worker breaks.
///
/// Clearing per activity costs one schema listing per node instead of one per
/// worker lifetime. That is the price of correctness here, and it restores the
/// per-invocation freshness the cache was designed around.
///
/// Clearing less often is not safe, because the cache cannot be kept current:
///
/// - dbt itself only adds the relations a materialization returns, and does so
///   after the node succeeds. A node that created its relation and then failed
///   leaves it in the warehouse but not in the cache, so the retry would be told
///   the relation is absent and fail the same way.
/// - The engine is shared by every workflow on the worker, and the same schema
///   is written by other workers, by `run_query` DDL in hooks and macros, and by
///   anything outside dbt. None of those update this cache.
/// - Narrowing the clear to the schemas a node writes saves nothing: a node's
///   lookups are of its own relation, so the schema it writes is the schema it
///   lists.
///
/// The cache belongs to the engine, and an activity binds exactly one engine, so
/// clearing the selected one is enough: every engine is cleared before each of
/// its own uses, and none is cleared on another's behalf.
fn discard_stale_relation_cache(engine: &dyn dbt_adapter::AdapterEngine) {
    engine.relation_cache().clear();
}

/// Replace `env_var()` with one that consults this workflow's overrides first.
///
/// Per-activity rather than process-level so parallel workflows never observe
/// each other's environment.
fn override_env_var(jinja_env: &mut JinjaEnv, env: &BTreeMap<String, String>) {
    if env.is_empty() {
        return;
    }
    let overrides = Arc::new(env.clone());
    jinja_env.env.add_func_func("env_var", move |state, args| {
        // dbt_jinja_utils::LookupFn is implicitly 'static, so the inner closure
        // must own its captures — bump the Arc refcount per call.
        let map = Arc::clone(&overrides);
        let lookup = move |key: &str| -> Option<minijinja::Value> {
            // Value::from(&str) uses minijinja's inline SmallStr where it fits,
            // avoiding the second alloc that Value::from(String) would do.
            map.get(key).map(|v| minijinja::Value::from(v.as_str()))
        };
        dbt_jinja_utils::env_var(false, Some(&lookup), state, args)
    });
}

/// Layer this workflow's `--vars` over the project's, matching dbt's precedence
/// (CLI vars win over `dbt_project.yml` vars).
///
/// Wraps rather than replaces the resolver's `var` object so package-scoped
/// project vars and `default=` handling keep working for every key the
/// workflow did not override.
///
/// This only affects `var()` calls evaluated at *render* time. Vars read during
/// parsing — `dbt_project.yml`, `{{ config(...) }}` blocks — were resolved once
/// at worker startup and cannot vary per workflow. `plan_project` warns and
/// names the nodes when a run's vars appear in a `config()` block.
fn override_vars(jinja_env: &mut JinjaEnv, vars: &BTreeMap<String, serde_json::Value>) {
    if vars.is_empty() {
        return;
    }
    let overrides: Arc<BTreeMap<String, minijinja::Value>> = Arc::new(
        vars.iter()
            .map(|(k, v)| (k.clone(), json_to_minijinja(v)))
            .collect(),
    );
    let original = jinja_env.env.get_global("var");

    jinja_env.env.add_func_func("var", move |state, args| {
        let name = args
            .first()
            .and_then(|v| v.as_str().map(ToString::to_string));
        if let Some(name) = name.as_deref()
            && let Some(value) = overrides.get(name)
        {
            return Ok(value.clone());
        }
        let Some(var_fn) = &original else {
            // No resolver `var` to fall back to (only reachable in tests that
            // build a bare environment): honour an explicit default, else
            // undefined, which is what an unknown var yields anyway.
            return Ok(args.get(1).cloned().unwrap_or_default());
        };
        var_fn.call(state, args, &[])
    });
}

/// Reflect the run in the `flags` Jinja global.
///
/// `flags` is built from `InvocationArgs` when the worker parses the project,
/// so it is frozen at startup values: `full_refresh: false` and an invocation
/// id that belongs to no run. dbt's incremental materialization branches on
/// `should_full_refresh()`, which reads `flags.FULL_REFRESH`, so a full-refresh
/// run would silently perform an incremental merge.
fn override_flags(jinja_env: &mut JinjaEnv, run: &RenderOverrides<'_>) {
    let Some(inner) = jinja_env.env.get_global("flags") else {
        tracing::warn!("no `flags` Jinja global to override; full_refresh not applied");
        return;
    };
    let mut values = vec![("INVOCATION_ID", minijinja::Value::from(run.invocation_id))];
    if run.full_refresh {
        values.push(("FULL_REFRESH", minijinja::Value::from(true)));
    }
    // dbt registers both spellings and macros use each: `should_full_refresh()`
    // reads the lowercase one, user macros usually the uppercase one.
    let overrides = values
        .into_iter()
        .flat_map(|(name, value)| {
            [
                (name.to_lowercase(), value.clone()),
                (name.to_string(), value),
            ]
        })
        .collect();

    jinja_env
        .env
        .add_global("flags", minijinja::Value::from_object(OverlaidFlags { inner, overrides }));
}

/// A `flags` object that overlays per-workflow values on the worker's.
///
/// dbt-fusion's `Flags` is opaque — it renders to a Debug dump rather than a
/// map, so it cannot be read back and rebuilt the way `target` can. Wrapping
/// keeps every key the worker computed, including the `flags.get(name, default)`
/// method adapter macros call.
#[derive(Debug)]
struct OverlaidFlags {
    inner: minijinja::Value,
    overrides: BTreeMap<String, minijinja::Value>,
}

impl minijinja::value::Object for OverlaidFlags {
    fn repr(self: &Arc<Self>) -> minijinja::value::ObjectRepr {
        minijinja::value::ObjectRepr::Plain
    }

    fn get_value(self: &Arc<Self>, key: &minijinja::Value) -> Option<minijinja::Value> {
        if let Some(name) = key.as_str()
            && let Some(value) = self.overrides.get(name)
        {
            return Some(value.clone());
        }
        self.inner.get_item(key).ok()
    }

    fn call_method(
        self: &Arc<Self>,
        state: &minijinja::State<'_, '_>,
        name: &str,
        args: &[minijinja::Value],
        listeners: &[std::rc::Rc<dyn minijinja::listener::RenderingEventListener>],
    ) -> Result<minijinja::Value, minijinja::Error> {
        // `flags.get('full_refresh')` must see the overrides too.
        if name == "get"
            && let Some(key) = args.first().and_then(minijinja::Value::as_str)
            && let Some(value) = self.overrides.get(key)
        {
            return Ok(value.clone());
        }
        self.inner.call_method(state, name, args, listeners)
    }
}
