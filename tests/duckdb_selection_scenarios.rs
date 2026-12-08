//! `select`, `exclude` and `selector` evaluated by dbt's selector engine
//! against real projects: the methods that need a previous run's artifacts, and
//! the project's own `selectors.yml`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::large_futures)]

mod common;

use bytes::Bytes;
use common::duckdb::Harness;
use dbt_temporal::activities::plan::select_command_node_ids;
use dbt_temporal::activities::selection::{PreviousArtifacts, RunSelection};
use dbt_temporal::types::DbtRunInput;

const A: &str = "model.spike.a";
const B: &str = "model.spike.b";
const C: &str = "model.spike.c";

fn select(
    harness: &Harness,
    input: &serde_json::Value,
    previous: &PreviousArtifacts,
) -> anyhow::Result<Vec<String>> {
    let input: DbtRunInput = serde_json::from_value(input.clone())?;
    let state = harness.state();
    let eligible = select_command_node_ids(state, &input)?;
    let previous = previous.load(&state.resolver_state)?;
    let mut ids = RunSelection::resolve(&state.resolver_state, &input)?
        .apply(eligible, previous.as_ref().map(|loaded| &loaded.artifacts))?;
    ids.sort();
    Ok(ids)
}

fn select_ok(harness: &Harness, input: &serde_json::Value) -> Vec<String> {
    select(harness, input, &PreviousArtifacts::default()).expect("selection should succeed")
}

fn select_err(harness: &Harness, input: &serde_json::Value) -> String {
    let error = select(harness, input, &PreviousArtifacts::default()).expect_err("should fail");
    format!("{error:#}")
}

/// The manifest a run of this project would store.
fn manifest(harness: &Harness) -> PreviousArtifacts {
    let manifest =
        dbt_schemas::schemas::manifest::build_manifest("", &harness.state().resolver_state);
    PreviousArtifacts {
        manifest: Some(Bytes::from(serde_json::to_vec(&manifest).unwrap())),
        ..PreviousArtifacts::default()
    }
}

// --- selectors.yml ---

async fn with_selectors(selectors: &str) -> Harness {
    Harness::build_files(&[
        ("models/a.sql", "{{ config(tags=['nightly']) }} select 1 as id"),
        (
            "models/b.sql",
            "{{ config(tags=['nightly', 'slow']) }} select id from {{ ref('a') }}",
        ),
        ("models/c.sql", "select id from {{ ref('b') }}"),
        ("selectors.yml", selectors),
    ])
    .await
}

const NIGHTLY_FAST: &str = "selectors:\n\
    \x20 - name: nightly_fast\n\
    \x20   definition:\n\
    \x20     union:\n\
    \x20       - method: tag\n\
    \x20         value: nightly\n\
    \x20       - exclude:\n\
    \x20           - method: tag\n\
    \x20             value: slow\n";

#[tokio::test]
async fn a_named_selector_applies_its_nested_exclude() {
    let harness = with_selectors(NIGHTLY_FAST).await;
    let ids =
        select_ok(&harness, &serde_json::json!({"command": "run", "selector": "nightly_fast"}));
    assert_eq!(ids, vec![A]);
}

#[tokio::test]
async fn select_can_refer_to_a_selector_and_extend_it() {
    let harness = with_selectors(NIGHTLY_FAST).await;
    let ids = select_ok(
        &harness,
        &serde_json::json!({"command": "run", "select": "selector:nightly_fast+"}),
    );
    assert_eq!(ids, vec![A, B, C]);
}

#[tokio::test]
async fn an_unknown_selector_names_the_known_ones() {
    let harness = with_selectors(NIGHTLY_FAST).await;
    let error = select_err(&harness, &serde_json::json!({"command": "run", "selector": "nightly"}));
    assert!(error.contains("nightly_fast"), "{error}");
    let error = select_err(
        &harness,
        &serde_json::json!({"command": "run", "selector": "nightly_fast", "select": "a"}),
    );
    assert!(error.contains("cannot be used together"), "{error}");
}

/// A project's default selector decides what an unfiltered run executes, and
/// gives way to any filter on the run.
#[tokio::test]
async fn a_default_selector_applies_only_to_an_unfiltered_run() {
    let selectors =
        NIGHTLY_FAST.replace("name: nightly_fast\n", "name: nightly_fast\n    default: true\n");
    let harness = with_selectors(&selectors).await;
    assert_eq!(select_ok(&harness, &serde_json::json!({"command": "run"})), vec![A]);
    assert_eq!(
        select_ok(&harness, &serde_json::json!({"command": "run", "select": "c"})),
        vec![C]
    );
    assert_eq!(
        select_ok(&harness, &serde_json::json!({"command": "run", "exclude": "a"})),
        vec![B, C]
    );
}

// --- state: ---

const MACRO: &str = "{% macro cents(c) %}{{ c }} / 100{% endmacro %}";

async fn stateful(a: &str, macro_sql: &str) -> Harness {
    Harness::build_files(&[
        ("models/a.sql", a),
        ("models/b.sql", "select {{ cents('100') }} as id"),
        ("models/c.sql", "select id from {{ ref('b') }}"),
        ("macros/cents.sql", macro_sql),
    ])
    .await
}

#[tokio::test]
async fn an_unchanged_project_has_no_modified_nodes() {
    let before = stateful("select 1 as id", MACRO).await;
    let after = stateful("select 1 as id", MACRO).await;
    let modified = serde_json::json!({"command": "run", "select": "state:modified"});
    assert_eq!(select(&after, &modified, &manifest(&before)).unwrap(), Vec::<String>::new());
    let unmodified = serde_json::json!({"command": "run", "select": "state:unmodified"});
    assert_eq!(select(&after, &unmodified, &manifest(&before)).unwrap(), vec![A, B, C]);
}

/// A config-only change leaves the model's own SQL file different but is
/// distinguishable from a body change by its dimension.
#[tokio::test]
async fn a_config_change_is_modified() {
    let before = stateful("{{ config(materialized='view') }} select 1 as id", MACRO).await;
    let after = stateful("{{ config(materialized='table') }} select 1 as id", MACRO).await;
    for selector in ["state:modified", "state:modified.configs"] {
        let input = serde_json::json!({"command": "run", "select": selector});
        assert_eq!(select(&after, &input, &manifest(&before)).unwrap(), vec![A], "{selector}");
    }
}

/// The model's file is identical; only a macro it calls changed.
#[tokio::test]
async fn a_macro_change_modifies_the_models_that_call_it() {
    let before = stateful("select 1 as id", MACRO).await;
    let after = stateful("select 1 as id", &MACRO.replace("100", "1000")).await;
    for (selector, expected) in [
        ("state:modified", vec![B]),
        ("state:modified.macros", vec![B]),
        ("state:modified+", vec![B, C]),
        ("state:modified.body", vec![]),
    ] {
        let input = serde_json::json!({"command": "run", "select": selector});
        assert_eq!(select(&after, &input, &manifest(&before)).unwrap(), expected, "{selector}");
    }
}

// --- result: and source_status: ---

#[tokio::test]
async fn result_selects_by_the_previous_outcome() {
    let harness = stateful("select 1 as id", MACRO).await;
    let row = |id: &str, status: &str| {
        serde_json::json!({
            "unique_id": id, "status": status, "timing": [], "thread_id": "main",
            "execution_time": 0.1, "adapter_response": {}, "message": null, "failures": null,
        })
    };
    let run_results = serde_json::json!({
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json",
            "dbt_version": "2.0.15", "generated_at": "2026-01-01T00:00:00Z",
            "invocation_id": "i", "env": {},
        },
        "results": [row(A, "success"), row(B, "error")],
        "elapsed_time": 0.2, "args": {"which": "run", "invocation_command": "dbt run"},
    });
    let previous = PreviousArtifacts {
        run_results: Some(Bytes::from(run_results.to_string())),
        ..PreviousArtifacts::default()
    };
    let input = serde_json::json!({"command": "run", "select": "result:error+"});
    assert_eq!(select(&harness, &input, &previous).unwrap(), vec![B, C]);
}

#[tokio::test]
async fn source_status_selects_downstream_of_fresher_sources() {
    let harness = Harness::build_files(&[
        ("models/a.sql", "select * from {{ source('raw', 'old') }}"),
        ("models/b.sql", "select * from {{ source('raw', 'new') }}"),
        (
            "models/sources.yml",
            "version: 2\nsources:\n  - name: raw\n    schema: main\n    tables:\n      - name: old\n      - name: new\n",
        ),
    ])
    .await;
    let sources = |new_loaded_at: &str| {
        let row = |table: &str, at: &str| {
            serde_json::json!({
                "unique_id": format!("source.spike.raw.{table}"), "max_loaded_at": at,
                "snapshotted_at": at, "max_loaded_at_time_ago_in_s": 0.0, "status": "pass",
                "criteria": {}, "adapter_response": {"rows_affected": 1}, "timing": [],
                "execution_time": 0.0,
            })
        };
        Bytes::from(
            serde_json::json!({
                "metadata": {
                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/sources/v3.json",
                    "dbt_version": "2.0.15", "generated_at": "2026-01-01T00:00:00Z",
                    "invocation_id": "i", "env": {},
                },
                "results": [
                    row("old", "2026-01-01T00:00:00Z"),
                    row("new", new_loaded_at),
                    {"unique_id": "source.spike.raw.broken", "status": "runtime error", "error": "x"},
                ],
                "elapsed_time": 0.0,
            })
            .to_string(),
        )
    };
    let previous = PreviousArtifacts {
        sources: Some((sources("2026-01-01T00:00:00Z"), sources("2026-01-02T00:00:00Z"))),
        ..PreviousArtifacts::default()
    };
    let input = serde_json::json!({"command": "run", "select": "source_status:fresher+"});
    assert_eq!(select(&harness, &input, &previous).unwrap(), vec![B]);
}

#[tokio::test]
async fn an_unreadable_artifact_is_an_error_not_an_empty_match() {
    let harness = stateful("select 1 as id", MACRO).await;
    let junk = Some(Bytes::from_static(b"{}"));
    let input = serde_json::json!({"command": "run", "select": "result:error"});
    let previous = PreviousArtifacts {
        run_results: junk.clone(),
        ..Default::default()
    };
    let error = format!("{:#}", select(&harness, &input, &previous).unwrap_err());
    assert!(error.contains("state_run_results_ref"), "{error}");
    let previous = PreviousArtifacts {
        sources: junk.clone().zip(junk),
        ..Default::default()
    };
    let error = format!("{:#}", select(&harness, &input, &previous).unwrap_err());
    assert!(error.contains("state_sources_ref"), "{error}");
}

/// What a selection needs is read through the selectors.yml definitions it
/// refers to, not only from its own text.
#[tokio::test]
async fn needs_follow_selector_references() {
    let harness = with_selectors(
        "selectors:\n\
         \x20 - name: changed\n\
         \x20   definition:\n\
         \x20     method: state\n\
         \x20     value: modified\n",
    )
    .await;
    for (select, manifest) in [
        ("selector:changed", true),
        ("selector:ch*", true),
        ("a", false),
    ] {
        let input: DbtRunInput =
            serde_json::from_value(serde_json::json!({"select": select})).unwrap();
        let needs = RunSelection::resolve(&harness.state().resolver_state, &input)
            .unwrap()
            .needs();
        assert_eq!(needs.manifest, manifest, "{select}");
    }
}

#[tokio::test]
async fn values_dbt_would_silently_match_nothing_with_are_rejected() {
    let harness = stateful("select 1 as id", MACRO).await;
    for select in [
        "state:modifed",
        "state:modified.bdoy",
        "source_status:stale",
        "test_type:integration",
        "config:materialized",
    ] {
        let error = select_err(&harness, &serde_json::json!({"command": "run", "select": select}));
        assert!(error.contains("invalid selector"), "{select}: {error}");
    }
    let error = select_err(
        &harness,
        &serde_json::json!({"command": "run", "select": "a", "indirect_selection": "eagre"}),
    );
    assert!(error.contains("eagre"), "{error}");
}
