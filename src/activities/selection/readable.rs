//! Rewriting previous artifacts into the shape dbt v2 reads.
//!
//! dbt v2 parses `run_results.json` and `sources.json` more strictly than dbt
//! Core, and dbt-temporal, write them: it wants keys Core leaves out, and other
//! spellings of some values. Files from either are worth selecting on.

use anyhow::Context as _;
use serde_json::{Map, Value};

/// dbt Core records the command as `args.which` alone.
pub(super) fn run_results(bytes: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut artifact: Value = serde_json::from_slice(bytes).context("not valid JSON")?;
    if let Some(args) = artifact.get_mut("args").and_then(Value::as_object_mut) {
        let command = args.get("which").or_else(|| args.get("command")).cloned();
        let command = command.unwrap_or_else(|| Value::from("run"));
        for key in ["command", "which"] {
            args.entry(key).or_insert_with(|| command.clone());
        }
    }
    Ok(serde_json::to_vec(&artifact)?)
}

/// A source whose freshness could not be measured is left out: it has no
/// `max_loaded_at` to compare.
pub(super) fn sources(bytes: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut artifact: Value = serde_json::from_slice(bytes).context("not valid JSON")?;
    if let Some(results) = artifact.get_mut("results").and_then(Value::as_array_mut) {
        results.retain(|row| row.get("max_loaded_at").is_some_and(Value::is_string));
        for row in results.iter_mut().filter_map(Value::as_object_mut) {
            source(row);
        }
    }
    Ok(serde_json::to_vec(&artifact)?)
}

fn source(row: &mut Map<String, Value>) {
    let status = match row.get("status").and_then(Value::as_str) {
        Some("pass") => Some("Pass"),
        Some("warn") => Some("Warn"),
        Some("error") => Some("Error"),
        _ => None,
    };
    if let Some(status) = status {
        row.insert("status".to_string(), Value::from(status));
    }
    row.entry("thread_id")
        .or_insert_with(|| Value::from("main"));
    if let Some(response) = row
        .get_mut("adapter_response")
        .and_then(Value::as_object_mut)
    {
        for value in response.values_mut().filter(|value| !value.is_string()) {
            *value = Value::from(value.to_string());
        }
    }
}
