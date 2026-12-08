//! Unit tests that cannot run as written: the error has to say which one and
//! why, because the alternative is a test that passes without testing anything.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::large_futures)]

mod common;

use common::duckdb::Harness;
use dbt_temporal::error::DbtTemporalError;

/// Run a unit test on `m`, which reads `a` and not `b`.
async fn error_of(body: &str) -> String {
    let schema = format!(
        "version: 2\nunit_tests:\n  - name: t\n    model: m\n{body}\n    expect:\n      rows:\n        - {{id: 1}}\n"
    );
    let harness = Harness::build_files(&[
        ("models/a.sql", "select 1 as id"),
        ("models/b.sql", "select 1 as id"),
        ("models/m.sql", "select id from {{ ref('a') }}"),
        ("models/schema.yml", &schema),
    ])
    .await;
    let error = harness.run_err_uid("unit_test.spike.m.t").await;
    assert!(
        matches!(error, DbtTemporalError::Compilation(_)),
        "must not be retried: {error:?}"
    );
    error.to_string()
}

/// Ignoring the overrides would run the test against other values than it sets.
#[tokio::test]
async fn overrides_are_refused() {
    let error = error_of(
        "    overrides:\n      vars: {x: 1}\n    given:\n      - input: ref('a')\n        rows:\n          - {id: 1}",
    )
    .await;
    assert!(error.contains("uses overrides"), "{error}");
}

#[tokio::test]
async fn mocking_an_input_the_model_does_not_read_is_refused() {
    let error =
        error_of("    given:\n      - input: ref('b')\n        rows:\n          - {id: 1}").await;
    assert!(error.contains("does not appear in the compiled SQL"), "{error}");
}
