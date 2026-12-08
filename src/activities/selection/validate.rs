//! Selector values dbt accepts and then matches nothing with.
//!
//! dbt's matcher answers "no match" for a value it does not recognise, so a
//! typo produces a green run over the wrong nodes. Each value set here is the
//! one dbt's matcher branches on.

use dbt_common::node_selector::{MethodName, SelectionCriteria};

use super::RunSelection;

const STATE: &[&str] = &[
    "new",
    "old",
    "unmodified",
    "modified",
    "modified.body",
    "modified.configs",
    "modified.relation",
    "modified.persisted_descriptions",
    "modified.macros",
    "modified.contract",
];
const SOURCE_STATUS: &[&str] = &["fresher"];
const TEST_TYPE: &[&str] = &["unit", "data", "singular", "generic"];

/// Report every unreadable criterion at once, so a selector with two mistakes
/// takes one round trip to fix.
pub(super) fn validate(selection: &RunSelection<'_>) -> anyhow::Result<()> {
    let mut errors = Vec::new();
    selection.for_each_criterion(&mut |criteria| errors.extend(problem(criteria)));
    errors.dedup();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!("invalid selector: {}", errors.join("; ")))
    }
}

fn problem(criteria: &SelectionCriteria) -> Option<String> {
    let method = criteria.method;
    let Some(value) = criteria.value.as_str() else {
        return Some(format!("{method} needs a single value"));
    };
    let allowed = match method {
        MethodName::State => STATE,
        MethodName::SourceStatus => SOURCE_STATUS,
        MethodName::TestType => TEST_TYPE,
        MethodName::Config if criteria.method_args.is_empty() => {
            return Some(format!("config:{value} names no config key, write config.<key>:{value}"));
        }
        _ => return None,
    };
    (!allowed.contains(&value.to_ascii_lowercase().as_str()))
        .then(|| format!("{method}:{value}, expected one of: {}", allowed.join(", ")))
}
