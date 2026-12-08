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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;

    fn rewrite(rewrite: fn(&[u8]) -> anyhow::Result<Vec<u8>>, artifact: &Value) -> Value {
        let bytes = rewrite(&serde_json::to_vec(artifact).unwrap()).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn run_results_name_the_command_both_ways() {
        for (args, expected) in [
            (json!({"which": "build"}), "build"),
            (json!({"command": "test"}), "test"),
            (json!({}), "run"),
        ] {
            let out = rewrite(run_results, &json!({"args": args}));
            assert_eq!(out["args"], json!({"command": expected, "which": expected}));
        }
        let dbt_v2 = json!({"args": {"command": "run", "which": "build"}});
        assert_eq!(rewrite(run_results, &dbt_v2), dbt_v2);
    }

    #[test]
    fn source_statuses_are_spelled_as_dbt_v2_reads_them() {
        for (status, expected) in [
            ("pass", "Pass"),
            ("warn", "Warn"),
            ("error", "Error"),
            ("Pass", "Pass"),
        ] {
            let row = json!({"status": status, "max_loaded_at": "2026-01-01T00:00:00Z"});
            let out = rewrite(sources, &json!({"results": [row]}));
            assert_eq!(out["results"][0]["status"], expected);
            assert_eq!(out["results"][0]["thread_id"], "main");
        }
    }

    #[test]
    fn source_adapter_responses_become_text() {
        let row = json!({
            "max_loaded_at": "2026-01-01T00:00:00Z",
            "thread_id": "Thread-2",
            "adapter_response": {"code": "SELECT", "rows_affected": 1},
        });
        let out = rewrite(sources, &json!({"results": [row]}));
        let row = &out["results"][0];
        assert_eq!(row["adapter_response"], json!({"code": "SELECT", "rows_affected": "1"}));
        assert_eq!(row["thread_id"], "Thread-2");
    }

    #[test]
    fn a_source_that_could_not_be_measured_is_left_out() {
        let row = json!({"unique_id": "source.p.raw.a", "status": "runtime error"});
        assert_eq!(rewrite(sources, &json!({"results": [row]})), json!({"results": []}));
    }

    #[test]
    fn a_file_that_is_not_json_is_an_error() {
        for rewrite in [run_results, sources] {
            assert!(
                rewrite(b"<html>")
                    .unwrap_err()
                    .to_string()
                    .contains("not valid JSON")
            );
        }
    }
}
