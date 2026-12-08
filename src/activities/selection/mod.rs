//! `--select`, `--exclude` and `--selector`, evaluated by dbt's own engine.
//!
//! Parsing, matching, graph operators and indirect selection are all
//! `dbt-scheduler`'s, so a selector means here what it means to the dbt CLI.
//! This module decides three things around it: which expressions a run asked
//! for ([`RunSelection::resolve`]), which previous artifacts they need
//! ([`StateNeeds`]), and which of the command's own nodes survive
//! ([`RunSelection::apply`]).

mod readable;
mod state;
mod validate;

use std::collections::{BTreeSet, HashMap};

use anyhow::Context as _;
use dbt_common::cancellation::never_cancels;
use dbt_common::node_selector::{
    IndirectSelection, SelectExpression, convert_column_selectors_to_fqn, parse_model_specifiers,
};
use dbt_scheduler::schedule::{derive_deps, expand_selector};
use dbt_schemas::schemas::selectors::SelectorEntry;
use dbt_schemas::schemas::{Nodes, StateArtifacts};
use dbt_schemas::state::ResolverState;

use crate::types::DbtRunInput;

pub use state::{PreviousArtifacts, StateNeeds};

/// The selection a run asked for, against one project.
#[derive(Debug)]
pub struct RunSelection<'a> {
    include: Option<SelectExpression>,
    exclude: Option<SelectExpression>,
    project: &'a ResolverState,
}

impl<'a> RunSelection<'a> {
    /// Work out the run's include and exclude expressions, following dbt's
    /// `resolve_final_selectors`: a named selector, else the project's
    /// `default: true` selector when the run filters by nothing else, else
    /// `--select`.
    ///
    /// Everything that can be wrong with a selector as written is reported
    /// here. dbt lets several malformed values match nothing, which is
    /// invisible in the positions that matter: inside a union it under-selects,
    /// and in `--exclude` it excludes nothing.
    pub fn resolve(project: &'a ResolverState, input: &DbtRunInput) -> anyhow::Result<Self> {
        let indirect = parse_indirect_selection(input.indirect_selection.as_deref())?;
        let select = parse(input.select.as_deref()).context("invalid --select")?;
        let mut exclude = parse(input.exclude.as_deref()).context("invalid --exclude")?;
        let definitions = &project.resolved_selectors.selector_definitions;

        let named = match input.selector.as_deref() {
            Some(_) if select.is_some() => {
                anyhow::bail!("select and selector cannot be used together")
            }
            Some(name) => Some(definition(definitions, name)?),
            None if select.is_none() && exclude.is_none() => {
                definitions.values().find(|entry| entry.is_default)
            }
            None => None,
        };

        let mut include = named.map(|entry| entry.include.clone()).or(select);
        // Every parsed expression already carries a mode, dbt's default or the
        // one its selectors.yml definition sets, so only an explicit mode on
        // the run replaces it.
        if let Some(mode) = indirect {
            for expr in [&mut include, &mut exclude].into_iter().flatten() {
                expr.set_indirect_selection(mode);
            }
        }

        let selection = Self {
            include: include.map(columns_to_nodes),
            exclude: exclude.map(columns_to_nodes),
            project,
        };
        validate::validate(&selection)?;
        Ok(selection)
    }

    /// The previous artifacts this selection compares against.
    pub fn needs(&self) -> StateNeeds {
        let mut needs = StateNeeds::default();
        self.for_each_criterion(&mut |criteria| needs.add(criteria));
        needs
    }

    /// Keep the nodes of `eligible`, the ones the command can execute, that
    /// this selection includes.
    ///
    /// The command filters the *result*, never the graph the selector walks:
    /// `test --select my_model` matches a model, which `test` cannot execute,
    /// and selects the tests hanging off it.
    pub fn apply(
        &self,
        mut eligible: Vec<String>,
        previous: Option<&StateArtifacts>,
    ) -> anyhow::Result<Vec<String>> {
        if self.include.is_none() && self.exclude.is_none() {
            return Ok(eligible);
        }
        let nodes = &self.project.nodes;
        let deps = derive_deps(nodes, &never_cancels())?;
        let expand = |expr: &SelectExpression| {
            expand_selector(
                expr,
                &deps,
                nodes,
                previous,
                self.project.adapter_type,
                &self.project.resolved_selectors.selector_definitions,
            )
        };

        if let Some(include) = &self.include {
            let included = expand(include).map_err(selection_error("--select"))?;
            eligible.retain(|id| included.contains(id));
        }
        if let Some(exclude) = &self.exclude {
            let excluded = expand(exclude).map_err(selection_error("--exclude"))?;
            eligible.retain(|id| {
                !excluded.contains(id) && !tests_an_excluded_node(nodes, id, &excluded)
            });
        }
        Ok(eligible)
    }

    /// Visit every criterion the selection evaluates, the ones inside the
    /// `selectors.yml` definitions it refers to included.
    fn for_each_criterion(
        &self,
        visit: &mut dyn FnMut(&dbt_common::node_selector::SelectionCriteria),
    ) {
        let definitions = &self.project.resolved_selectors.selector_definitions;
        let mut seen = BTreeSet::new();
        for expr in [&self.include, &self.exclude].into_iter().flatten() {
            walk(expr, definitions, &mut seen, visit);
        }
    }
}

/// Whether `id` is a test on a node the run excludes.
///
/// Excluding any one parent drops the test, whatever the indirect-selection
/// mode: the test would otherwise query a node the same run declined to build.
/// `dbt-scheduler` applies this in its scheduling step rather than in
/// `expand_selector`.
fn tests_an_excluded_node(nodes: &Nodes, id: &str, excluded: &BTreeSet<String>) -> bool {
    if !nodes.tests.contains_key(id) && !nodes.unit_tests.contains_key(id) {
        return false;
    }
    nodes.get_node(id).is_some_and(|test| {
        test.base()
            .depends_on
            .nodes
            .iter()
            .any(|parent| excluded.contains(parent))
    })
}

fn walk(
    expr: &SelectExpression,
    definitions: &HashMap<String, SelectorEntry>,
    seen: &mut BTreeSet<String>,
    visit: &mut dyn FnMut(&dbt_common::node_selector::SelectionCriteria),
) {
    use dbt_common::node_selector::MethodName;

    match expr {
        SelectExpression::And(exprs) | SelectExpression::Or(exprs) => {
            for expr in exprs {
                walk(expr, definitions, seen, visit);
            }
        }
        SelectExpression::Exclude(expr) => walk(expr, definitions, seen, visit),
        SelectExpression::Atom(criteria) => {
            visit(criteria);
            if let Some(exclude) = criteria.exclude.as_deref() {
                walk(exclude, definitions, seen, visit);
            }
            if criteria.method == MethodName::Selector
                && let Some(pattern) = criteria.value.as_str()
            {
                let pattern = glob::Pattern::new(pattern).ok();
                for (name, entry) in definitions {
                    let named = pattern.as_ref().is_some_and(|p| p.matches(name));
                    if named && seen.insert(name.clone()) {
                        walk(&entry.include, definitions, seen, visit);
                    }
                }
            }
        }
    }
}

fn definition<'a>(
    definitions: &'a HashMap<String, SelectorEntry>,
    name: &str,
) -> anyhow::Result<&'a SelectorEntry> {
    definitions.get(name).ok_or_else(|| {
        let mut known: Vec<&str> = definitions.keys().map(String::as_str).collect();
        known.sort_unstable();
        if known.is_empty() {
            anyhow::anyhow!("unknown selector '{name}': the project has no selectors.yml")
        } else {
            anyhow::anyhow!("unknown selector '{name}', expected one of: {}", known.join(", "))
        }
    })
}

/// Read a `--select`/`--exclude` string. `None` when absent or blank.
fn parse(spec: Option<&str>) -> anyhow::Result<Option<SelectExpression>> {
    let tokens: Vec<String> = spec
        .unwrap_or_default()
        .split_whitespace()
        .map(String::from)
        .collect();
    if tokens.is_empty() {
        return Ok(None);
    }
    Ok(Some(parse_model_specifiers(&tokens)?))
}

/// `column:` names a column, which dbt reads as the node holding it when it
/// selects what to run.
fn columns_to_nodes(expr: SelectExpression) -> SelectExpression {
    let (expr, changed) = convert_column_selectors_to_fqn(expr);
    if changed {
        tracing::warn!("column: selects whole nodes when running, as it does in dbt");
    }
    expr
}

/// `None` when the run sets no mode, which leaves a `selectors.yml` definition
/// free to set its own.
///
/// A typo is rejected rather than read as the default: the mode decides which
/// tests run, a difference nobody notices in a green run.
fn parse_indirect_selection(raw: Option<&str>) -> anyhow::Result<Option<IndirectSelection>> {
    raw.map(|value| {
        value.trim().parse().map_err(|_| {
            anyhow::anyhow!(
                "unknown indirect_selection '{value}', expected eager, cautious, buildable or empty"
            )
        })
    })
    .transpose()
}

fn selection_error(flag: &'static str) -> impl FnOnce(Box<dbt_common::FsError>) -> anyhow::Error {
    move |error| anyhow::Error::from(error).context(format!("evaluating {flag}"))
}
