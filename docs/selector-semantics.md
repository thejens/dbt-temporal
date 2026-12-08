# `path:` Selector + Ephemeral Chains

**Question:** when a `path:` selector covers a directory whose models depend on
each other via an *ephemeral* helper, and that ephemeral helper transitively
`ref()`s a model **outside** the selected path, does dbt-temporal (via
dbt v2) behave the same as vanilla Python dbt?

**Answer: yes, identical behavior.** The `path:` selector does not traverse
ephemeral chains to pull in upstream deps; the consumer's compiled SQL ends up
with a direct table reference to the un-selected upstream and fails with
"relation does not exist" against an empty target schema. This is documented
dbt selector semantics, not a bug in either engine, and not something
dbt-temporal patches around.

## Repro project

```
models/stages/01a/source.sql              -- table, no refs
models/stages/01a/eph_using_01b.sql       -- ephemeral, refs forward_dep_target
models/stages/01a/consumer.sql            -- table, refs eph_using_01b
models/stages/01b/forward_dep_target.sql  -- table, refs source
```

Selector: `--select path:models/stages/01a` — should select the three models
under `01a/`, leaving `forward_dep_target` (in `01b/`) out.

## Selection (`dbt list` equivalents)

**Python dbt** (`dbt list --select path:models/stages/01a`):
```
consumer
eph_using_01b
source
```

**dbt-temporal** (workflow plan log):
```
Found 2 models                 ← consumer + source (eph inlined)
1 of 2 START table model … source
2 of 2 START table model … consumer
```

Same selection — the "2" vs "3" difference is only that the plan log counts
non-ephemeral nodes (ephemerals don't execute as their own activity); the
manifest still has all three.

## Compiled SQL of `consumer`

Both engines emit the same shape — a CTE that selects from the un-selected
upstream table:

```sql
with __dbt__cte__eph_using_01b as (
    SELECT id, enriched_name AS display
    FROM "pg"."pselect_repro"."forward_dep_target"   -- direct table ref
)
SELECT *
FROM __dbt__cte__eph_using_01b
```

dbt-temporal's ephemeral-CTE injection (see `docs/workarounds.md`, "Ephemeral
CTE injection") produces the same SQL semantics as Python dbt's own inlining —
just wrapped with `--EPHEMERAL-SELECT-WRAPPER-START/END` markers instead of
Python dbt's native CTE assembly.

## Run against an empty schema

Both engines' `run --select path:01a` against a freshly-created empty target
schema produce the same result:

| Engine | Stats | Failure on `consumer` |
|--------|-------|----------------------|
| Python dbt | PASS=1 ERROR=1 | `relation "pselect_repro.forward_dep_target" does not exist` |
| dbt-temporal | PASS=1 ERROR=1 | `relation "pselect_repro.forward_dep_target" does not exist` |

Identical failure message, identical exit shape.

## Why this is not a divergence

dbt's `path:` selector is a *file-path match*. It does not expand the graph
along ephemeral edges. Ephemeral models are inlined into their consumers'
compiled SQL — which means the consumer's executed SQL references whatever
the ephemeral's `ref()` resolves to, *as a table name*. If that table doesn't
exist (because it wasn't selected for the run), the target database raises
the error. Both Python dbt and dbt v2 honor this; there's no "smarter"
engine here.

**Takeaway for project authors:** if a `path:`-selected subdirectory's models
depend — even transitively through an ephemeral model — on a model in another
directory, either move the shared model into the selected path or run with a
broader selector (e.g. `+leaf_model`) so dbt resolves the upstream dependency
for you.

---

# Supported selector methods

Selectors are parsed and evaluated by dbt's own selector engine
(`dbt-scheduler`), so every method, graph operator and `selectors.yml`
definition means what it means to the dbt CLI. The methods that compare against
a previous run need its artifacts named in the workflow input.

Values are matched the way dbt matches them: verbatim when the value holds no
pattern characters, and as a shell glob (`*`, `?`, `[a-z]`, `[!a-z]`, and `**`
as a whole path component) when it does.

| Method | Supported | Notes |
|---|---|---|
| *(bare name)* | yes | `fqn` — node name, unique id, or dotted FQN prefix; versioned models answer to `name`, `name.v2` and `name_v2` |
| `tag:` | yes | |
| `path:` | yes | whole-component path prefix (a file, or a directory and everything under it) |
| `file:` | yes | file name or stem; a bare `foo.sql` value parses as this |
| `package:` | yes | `this` resolves to the root project |
| `resource_type:` | yes | `model`, `test`, `seed`, `snapshot`, `unit_test`, …, plus `relation` for anything that is not a test or check |
| `config.<key>:` | yes | any key in the rendered config, `config.meta.owner:` style nesting included; a list-valued key matches on any element |
| `access:`, `group:` | yes | exact match, as in dbt |
| `test_name:` | yes | a generic test answers to the macro behind it (`not_null`), not its generated node name |
| `test_type:` | yes | `unit`, `data`, `singular`, `generic` |
| `version:` | yes | `latest`, `prerelease`, `old`, `none`, read from the model's declared version |
| `source:` | yes | `<source>`, `<source>.<table>`, `<package>.<source>.<table>` |
| `exposure:`, `metric:`, `saved_query:`, `semantic_model:`, `function:`, `unit_test:` | yes | `<name>` or `<package>.<name>` |
| `state:new`, `old`, `unmodified`, `modified` | yes | requires `state_manifest_ref` |
| `state:modified.body`, `.configs`, `.relation`, `.persisted_descriptions`, `.macros`, `.contract` | yes | requires `state_manifest_ref` |
| `result:` | yes | requires `state_run_results_ref` |
| `source_status:fresher` | yes | requires `state_sources_ref` and `sources_ref` |
| `selector:` | yes | a `selectors.yml` definition, by name or pattern |
| `column:` | yes | selects the whole node, as dbt does when running |

Graph operators (`+model`, `model+`, `N+model`, `@model`), unions (space) and
intersections (comma) work with any supported method.

Graph operators expand all nodes the selector matched in one walk per
direction, so `tag:nightly+` over many matches costs a single traversal. A
depth limit (`2+model`, `model+3`) applies from the nearest matched node.

`@model` selects the model, all of its descendants, and every ancestor of those
descendants: everything needed to build the model's whole downstream. It
applies to whatever the criterion matched, so `@tag:nightly` and
`@source:raw.orders` take each match's downstream and its ancestry. Where a `+`
operator is also present (`@+model`) the `+` operator wins and the `@` has no
effect, as in dbt v2's scheduler.

Whether a run needs a previous manifest for `state:` is decided from the parsed
selectors, so `tag:my_state:thing` does not trigger it.

A selector may name a resource type the command cannot execute. The command's
own node-type filter applies to the result, so `test --select my_model` runs the
tests on that model; `--select exposure:weekly` under `run`
narrows to nothing and ends as an empty run (see below), but `--select
+exposure:weekly` selects the models that exposure is built from, and
`--select source:raw+` selects everything downstream of a source. Naming a
non-executable resource as a *graph seed* is the point of supporting these
methods.

## Values that cannot match

dbt accepts some misspelled values and matches nothing with them, such as
`state:modifed` or `test_type:integration`. Inside a union that silently builds
less than was asked for, and in `exclude` it builds more. The planner rejects
these instead.

## A selection that matches nothing

As in dbt, a valid selection that matches no node is a warning, not a failure.
The plan holds no nodes and the workflow completes successfully with
`success: true`, an empty `run_results.json`, and the warnings in the run log
and the worker log: `The selection criterion '<select>' does not match any
enabled nodes`, then `Nothing to do. Try checking your model configs and model
specification args`. This covers slim CI with `state:modified+` on an unchanged
project, `seed` on a project without seeds, and `retry_from` after a run that
left nothing unfinished (which says `retry_from: no selected node errored,
failed or was skipped in the previous run`). For `run`, `test`, `build`, `seed`
and `snapshot`, dbt ends such a run before its hooks, so the project's
`on-run-start` and `on-run-end` hooks do not run; the other commands run them.
An invalid selector still fails the plan.

## `indirect_selection`

Supported, and matching dbt's semantics. When `select` or `exclude` narrows a
run, the tests hanging off the selected nodes are pulled in afterwards — the
selector never names them.

| mode | a test is included when… |
|---|---|
| `eager` (default) | any of its parents is selected |
| `cautious` | every parent is selected |
| `buildable` | every parent is selected or is an ancestor of the selection |
| `empty` | never — tests must be named explicitly |

```json
{"command": "build", "select": "my_model", "indirect_selection": "cautious"}
```

An unrecognised value is rejected at plan time rather than silently falling
back, because the mode changes which tests run.

Indirect selection only adds tests and unit tests — it never pulls in a model
you did not select. A unit test is judged by the model it tests, not by the
nodes named in its fixtures.

As in dbt v2, the mode applies to each term of a selection on its own. With
`cautious` or `buildable`, `"select": "a b"` leaves out a test that needs both
`a` and `b`, because neither term has both; one term that matches both, such as
a path or a tag, includes it. dbt Core combines the terms first.

Selection runs in dbt's order: `--select` narrows, indirect selection expands
what survived, and `--exclude` is subtracted from that. Excluding last is what
makes an explicit exclusion stick — `--select my_model --exclude its_test` runs
the model without the test, and `--exclude resource_type:test` keeps every test
out. Expanding after the exclusion instead would let the model put its tests
straight back.

The exclusion expands too, as it does in dbt: `--exclude my_model` drops the
model **and the tests hanging off it**, because a test left behind would query
a model the same command declined to build.

**Behavior change:** before this was implemented dbt-temporal effectively
behaved as `empty`, so `build --select my_model` ran the model and skipped its
tests. The default is now `eager`, matching dbt, and such a run executes more
nodes than it used to. Pass `"indirect_selection": "empty"` for the old
behavior.

## `selectors.yml`

Pass a definition's name as `selector`, or use `selector:<name>` inside `select`
or `exclude`:

```json
{"command": "build", "selector": "nightly"}
```

`selector` cannot be combined with `select`. A definition marked `default: true`
applies to every run that sets none of `select`, `exclude` and `selector`.
