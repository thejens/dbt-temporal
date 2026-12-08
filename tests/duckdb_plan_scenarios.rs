//! `activities::plan::select_command_node_ids` — the pure node-selection filter
//! extracted from `plan_project_inner` (which otherwise needs a real
//! `ActivityContext::new(Arc<CoreWorker>, ...)`, unreachable from this harness).
//! Exercised directly against a real `WorkerState` built by the DuckDB harness.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::large_futures)]

mod common;

use common::duckdb::Harness;
use dbt_temporal::activities::plan::{nodes_reading_vars_in_config, select_command_node_ids};
use dbt_temporal::types::DbtRunInput;

fn build_input(command: &str) -> DbtRunInput {
    serde_json::from_value(serde_json::json!({ "command": command })).unwrap()
}

#[tokio::test]
async fn ephemeral_models_are_excluded_from_selection() {
    let harness = Harness::build(&[
        ("base", "{{ config(materialized='ephemeral') }}\nselect 1 as id"),
        ("downstream", "select id from {{ ref('base') }}"),
    ])
    .await;
    let ids = select_command_node_ids(harness.state(), &build_input("build"))
        .expect("selection should succeed");
    assert!(
        ids.iter().any(|id| id.contains("downstream")),
        "downstream model should be selected, got: {ids:?}"
    );
    assert!(
        !ids.iter().any(|id| id.contains("model.spike.base")),
        "ephemeral model must be excluded, got: {ids:?}"
    );
}

#[tokio::test]
async fn build_with_only_an_ephemeral_model_selects_nothing() {
    // After excluding the (only) ephemeral model, nothing is left to plan; that
    // is an empty selection, not an error.
    let harness =
        Harness::build(&[("base", "{{ config(materialized='ephemeral') }}\nselect 1 as id")]).await;
    let ids = select_command_node_ids(harness.state(), &build_input("build"))
        .expect("an empty selection is not an error");
    assert_eq!(ids, Vec::<String>::new());
}

#[tokio::test]
async fn seed_on_a_project_without_seeds_selects_nothing() {
    let harness = Harness::build(&[("m", "select 1 as id")]).await;
    let ids = select_command_node_ids(harness.state(), &build_input("seed"))
        .expect("an empty selection is not an error");
    assert_eq!(ids, Vec::<String>::new());
}

#[tokio::test]
async fn generic_test_macro_definition_is_excluded_and_normal_test_is_not() {
    // A file under tests/ whose body is a generic-test macro DEFINITION
    // (`{% test ... %}...{% endtest %}`) is misregistered by the parser as a
    // runnable test node; select_command_node_ids filters it back out. An
    // ordinary singular test (applied SQL, not a macro def) is unaffected.
    let harness = Harness::build_files(&[
        ("models/m.sql", "select 1 as id"),
        (
            "tests/generic_def.sql",
            "{% test not_actually_a_real_test(model, column_name) %}\nselect 1\n{% endtest %}",
        ),
        ("tests/applied.sql", "select * from {{ ref('m') }} where id < 0"),
    ])
    .await;
    let ids = select_command_node_ids(harness.state(), &build_input("build"))
        .expect("selection should succeed");
    assert!(
        ids.iter().any(|id| id.contains("applied")),
        "the applied test should be selected, got: {ids:?}"
    );
    assert!(
        !ids.iter().any(|id| id.contains("generic_def")),
        "the generic-test macro definition must be excluded, got: {ids:?}"
    );
}

#[tokio::test]
async fn run_command_selects_models_only() {
    let harness = Harness::build_files(&[
        ("models/m.sql", "select 1 as id"),
        ("tests/t.sql", "select * from {{ ref('m') }} where id < 0"),
    ])
    .await;
    let ids = select_command_node_ids(harness.state(), &build_input("run"))
        .expect("selection should succeed");
    assert!(ids.iter().any(|id| id.starts_with("model.")), "got: {ids:?}");
    assert!(
        !ids.iter().any(|id| id.starts_with("test.")),
        "`run` should exclude tests, got: {ids:?}"
    );
}

/// `dbt test` runs unit tests alongside data tests, and nothing else.
#[tokio::test]
async fn test_command_selects_data_tests_and_unit_tests() {
    let harness = Harness::build_files(&[
        ("models/src.sql", "select 1 as id"),
        ("models/m.sql", "select id from {{ ref('src') }}"),
        ("tests/t.sql", "select * from {{ ref('m') }} where id < 0"),
        (
            "models/unit.yml",
            "
unit_tests:
  - name: m_passes_ids_through
    model: m
    given:
      - input: ref('src')
        rows:
          - {id: 7}
    expect:
      rows:
        - {id: 7}
",
        ),
    ])
    .await;
    let ids = select_command_node_ids(harness.state(), &build_input("test"))
        .expect("selection should succeed");
    assert!(ids.iter().any(|id| id.starts_with("test.")), "got: {ids:?}");
    assert!(ids.iter().any(|id| id.starts_with("unit_test.")), "got: {ids:?}");
    assert!(
        ids.iter()
            .all(|id| id.starts_with("test.") || id.starts_with("unit_test.")),
        "`test` should select tests only, got: {ids:?}"
    );
}

/// A project carrying every freshness shape the planner has to tell apart: a
/// source with criteria, a source without, a model with an SLA, a model whose
/// only `freshness` key is the `build_after` scheduling rule, and a plain model.
const FRESHNESS_SHAPES_YML: &str = "
version: 2

sources:
  - name: raw
    schema: main
    tables:
      - name: events
        config:
          loaded_at_field: loaded_at
          freshness:
            error_after: {count: 1, period: day}
      - name: plain_source

models:
  - name: sla
    config:
      freshness:
        loaded_at_field: updated_at
        warn_after: {count: 12, period: hour}
  - name: scheduled
    config:
      freshness:
        build_after: {count: 1, period: day}
  - name: plain_model
";

async fn freshness_shapes_harness() -> Harness {
    Harness::build_files(&[
        ("models/schema.yml", FRESHNESS_SHAPES_YML),
        ("models/sla.sql", "select 1 as id, current_timestamp as updated_at"),
        ("models/scheduled.sql", "select 1 as id"),
        ("models/plain_model.sql", "select 1 as id"),
        ("models/from_source.sql", "select * from {{ source('raw', 'events') }}"),
    ])
    .await
}

#[tokio::test]
async fn freshness_selects_sources_and_sla_models_only() {
    let harness = freshness_shapes_harness().await;
    let ids = select_command_node_ids(harness.state(), &build_input("freshness"))
        .expect("selection should succeed");

    assert!(ids.iter().any(|id| id.ends_with("raw.events")), "got: {ids:?}");
    assert!(ids.iter().any(|id| id.ends_with("spike.sla")), "got: {ids:?}");
    // A source with no criteria, a `build_after`-only model (a scheduling
    // rule, not an SLA) and a plain model have nothing to measure.
    for absent in ["plain_source", ".scheduled", ".plain_model", ".from_source"] {
        assert!(!ids.iter().any(|id| id.ends_with(absent)), "{absent} in {ids:?}");
    }
}

#[tokio::test]
async fn source_freshness_never_selects_models() {
    let harness = freshness_shapes_harness().await;
    let ids = select_command_node_ids(harness.state(), &build_input("source-freshness"))
        .expect("selection should succeed");
    assert_eq!(ids.len(), 1, "only the source with criteria: {ids:?}");
    assert!(ids[0].ends_with("raw.events"), "got: {ids:?}");
}

#[tokio::test]
async fn resource_type_narrows_a_freshness_plan_to_models() {
    let harness = freshness_shapes_harness().await;
    let mut input = build_input("freshness");
    input.resource_types = vec!["model".to_string()];
    let ids = select_command_node_ids(harness.state(), &input).expect("selection should succeed");
    assert_eq!(ids.len(), 1, "sources are ruled out: {ids:?}");
    assert!(ids[0].ends_with("spike.sla"), "got: {ids:?}");

    let mut excluded = build_input("freshness");
    excluded.exclude_resource_types = vec!["model".to_string()];
    let ids =
        select_command_node_ids(harness.state(), &excluded).expect("selection should succeed");
    assert_eq!(ids.len(), 1, "models are ruled out: {ids:?}");
    assert!(ids[0].ends_with("raw.events"), "got: {ids:?}");
}

#[tokio::test]
async fn an_unknown_resource_type_is_rejected() {
    let harness = freshness_shapes_harness().await;
    let mut input = build_input("build");
    input.resource_types = vec!["sources".to_string()];
    let err = select_command_node_ids(harness.state(), &input).expect_err("plural is not a type");
    assert!(format!("{err:#}").contains("resource type 'sources'"), "got: {err:#}");
}

#[tokio::test]
async fn a_half_filled_freshness_rule_aborts_the_plan() {
    // dbt only warns about `count` without `period` at parse time and re-raises
    // when the rule is consumed. Dropping the node instead would make an
    // unchecked SLA look exactly like one that always passes.
    let harness = Harness::build_files(&[
        (
            "models/schema.yml",
            "
version: 2

models:
  - name: sla
    config:
      freshness:
        loaded_at_field: updated_at
        error_after: {count: 12}
",
        ),
        ("models/sla.sql", "select 1 as id, current_timestamp as updated_at"),
    ])
    .await;
    let err = select_command_node_ids(harness.state(), &build_input("freshness"))
        .expect_err("a half-filled rule must abort");
    assert!(
        err.to_string()
            .contains("error_after needs both count and period"),
        "got: {err}"
    );
}

#[tokio::test]
async fn an_sla_with_no_loaded_at_is_skipped_rather_than_measured() {
    // dbt would fall back to a batch INFORMATION_SCHEMA metadata query for this
    // node; dbt-temporal does not drive the adapter's metadata interface, so
    // the node is left out of the plan entirely.
    //
    // Both models materialize as tables: dbt rejects at resolve time an SLA on
    // a *view* that names neither key, since a view's relation metadata records
    // when its definition changed rather than how recent its data is.
    let harness = Harness::build_files(&[
        (
            "models/schema.yml",
            "
version: 2

models:
  - name: sla
    config:
      materialized: table
      freshness:
        error_after: {count: 12, period: hour}
  - name: measurable
    config:
      materialized: table
      freshness:
        loaded_at_field: updated_at
        error_after: {count: 12, period: hour}
",
        ),
        ("models/sla.sql", "select 1 as id"),
        ("models/measurable.sql", "select 1 as id, current_timestamp as updated_at"),
    ])
    .await;
    let ids = select_command_node_ids(harness.state(), &build_input("freshness"))
        .expect("selection should succeed");
    assert_eq!(ids.len(), 1, "only the measurable model: {ids:?}");
    assert!(ids[0].ends_with(".measurable"), "got: {ids:?}");
}

/// A misspelled command would match no arm of the planner's dispatch and
/// select nothing, so the run would end with "Nothing to do" — which blames the
/// selection rather than the typo, and looks identical to a genuine empty
/// selection. It must be rejected by name instead.
#[tokio::test]
async fn a_misspelled_command_says_so() {
    let harness = Harness::build(&[("m", "select 1 as id")]).await;

    let err = select_command_node_ids(harness.state(), &build_input("materialize"))
        .expect_err("an unknown command must be rejected");
    let message = err.to_string();
    assert!(message.contains("unknown command"), "got: {message}");
    assert!(message.contains("materialize"), "should quote what was asked for: {message}");
    assert!(message.contains("build, run"), "should list what exists: {message}");
}

/// The worker parses a project once, so a `var()` inside `config()` is fixed
/// at startup and a workflow's `vars` cannot change it. The planner names the
/// nodes that pattern affects; a model reading the same var in its body is
/// rendered per run and must not be named.
#[tokio::test]
async fn vars_read_inside_config_are_named_and_body_vars_are_not() {
    let harness = Harness::build(&[
        ("in_config", "{{ config(materialized=var('mat', 'view')) }}\nselect 1 as id"),
        ("in_body", "select '{{ var('mat', 'view') }}' as mat"),
        ("no_vars", "select 1 as id"),
    ])
    .await;

    let mut input = build_input("build");
    input
        .vars
        .insert("mat".to_string(), serde_json::json!("table"));

    let affected = nodes_reading_vars_in_config(harness.state(), &input.vars);
    assert_eq!(affected, vec!["model.spike.in_config".to_string()]);

    // The pattern is reported, not rejected: the run still plans every model.
    let ids = select_command_node_ids(harness.state(), &input).expect("selection should succeed");
    assert_eq!(ids.len(), 3, "got: {ids:?}");

    // A var the project never reads in config() names nothing.
    let mut unrelated = build_input("build");
    unrelated
        .vars
        .insert("other".to_string(), serde_json::json!(1));
    assert_eq!(
        nodes_reading_vars_in_config(harness.state(), &unrelated.vars),
        Vec::<String>::new()
    );
    assert_eq!(
        nodes_reading_vars_in_config(harness.state(), &build_input("build").vars),
        Vec::<String>::new()
    );
}

/// Exposures are parsed into the graph but have no execution path. A `build`
/// must leave them out of the plan while still planning the models they
/// depend on.
#[tokio::test]
async fn exposures_are_parsed_but_never_planned() {
    let harness = Harness::build_files(&[
        ("models/m.sql", "select 1 as id"),
        (
            "models/schema.yml",
            "
exposures:
  - name: weekly_report
    type: dashboard
    owner:
      name: Data Team
    depends_on:
      - ref('m')
",
        ),
    ])
    .await;
    assert_eq!(
        harness.state().resolver_state.nodes.exposures.len(),
        1,
        "the exposure must be in the parsed graph for this test to mean anything"
    );

    let ids = select_command_node_ids(harness.state(), &build_input("build"))
        .expect("selection should succeed");
    assert_eq!(ids, vec!["model.spike.m".to_string()]);
}

/// A valid selector that matches nothing leaves an empty selection, even when
/// the command had no eligible nodes to begin with; one that cannot be
/// evaluated is still rejected, whatever the node set.
#[tokio::test]
async fn an_invalid_selector_fails_where_a_valid_empty_one_does_not() {
    use dbt_temporal::activities::selection::RunSelection;

    let harness = Harness::build(&[("m", "select 1 as id")]).await;
    let select = |ids: Vec<String>, spec: &str| {
        let mut input = build_input("build");
        input.select = Some(spec.to_string());
        RunSelection::resolve(&harness.state().resolver_state, &input)?.apply(ids, None)
    };

    let all = select_command_node_ids(harness.state(), &build_input("build")).unwrap();
    assert_eq!(select(all, "no_such_model").unwrap(), Vec::<String>::new());

    // `seed` has no eligible nodes here, so the selector sees an empty set.
    let none = select_command_node_ids(harness.state(), &build_input("seed")).unwrap();
    assert_eq!(select(none.clone(), "no_such_model").unwrap(), Vec::<String>::new());

    let err = select(none.clone(), "no_such_method:x").expect_err("unknown method");
    assert!(format!("{err:#}").contains("Invalid node selector method"), "{err:#}");
    let err = select(none.clone(), "state:modifed").expect_err("misspelled value");
    assert!(format!("{err:#}").contains("invalid selector"), "{err:#}");
    let err = select(none, "tag:").expect_err("selector without a value");
    assert!(format!("{err:#}").contains("Invalid selector spec"), "{err:#}");
}
