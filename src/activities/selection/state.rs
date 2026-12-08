//! The previous run's artifacts that `state:`, `result:` and `source_status:`
//! compare against.

use anyhow::Context as _;
use bytes::Bytes;
use dbt_common::node_selector::{MethodName, SelectionCriteria};
use dbt_schemas::schemas::{OnManifestLoadFailure, StateArtifacts};
use dbt_schemas::state::ResolverState;

use super::readable;

/// Which previous artifacts a selection reads.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StateNeeds {
    /// `state:` compares against a previous `manifest.json`.
    pub manifest: bool,
    /// `result:` reads a previous `run_results.json`.
    pub run_results: bool,
    /// `source_status:` compares two `sources.json`.
    pub sources: bool,
}

impl StateNeeds {
    pub(super) const fn add(&mut self, criteria: &SelectionCriteria) {
        match criteria.method {
            MethodName::State => self.manifest = true,
            MethodName::Result => self.run_results = true,
            MethodName::SourceStatus => self.sources = true,
            _ => {}
        }
    }
}

/// The artifacts themselves, as fetched from the artifact store.
#[derive(Debug, Default, Clone)]
pub struct PreviousArtifacts {
    pub manifest: Option<Bytes>,
    pub run_results: Option<Bytes>,
    /// The `sources.json` to compare with, and the newer one.
    pub sources: Option<(Bytes, Bytes)>,
}

/// dbt's state, and the directory it reads the newer `sources.json` from while
/// a selector is evaluated.
#[derive(Debug)]
pub struct LoadedState {
    pub artifacts: StateArtifacts,
    _dir: tempfile::TempDir,
}

impl PreviousArtifacts {
    /// Load the artifacts into the form dbt's selector engine reads, or `None`
    /// when there are none.
    ///
    /// dbt loads state from a `--state` directory, so this lays one out. It
    /// treats an unreadable `run_results.json` or `sources.json` as absent,
    /// which would make the selector match nothing; here that is an error,
    /// because the run named the file.
    pub fn load(&self, project: &ResolverState) -> anyhow::Result<Option<LoadedState>> {
        if self.manifest.is_none() && self.run_results.is_none() && self.sources.is_none() {
            return Ok(None);
        }
        let dir = tempfile::tempdir().context("creating a directory for state artifacts")?;
        let state_dir = dir.path().join("state");
        let target_dir = dir.path().join("target");
        for path in [&state_dir, &target_dir] {
            std::fs::create_dir(path).context("creating a directory for state artifacts")?;
        }
        let write = |path: std::path::PathBuf, bytes: &[u8]| {
            std::fs::write(&path, bytes).with_context(|| format!("writing {}", path.display()))
        };
        if let Some(bytes) = &self.manifest {
            write(state_dir.join("manifest.json"), bytes)?;
        }
        if let Some(bytes) = &self.run_results {
            let bytes = readable::run_results(bytes).context("reading state_run_results_ref")?;
            write(state_dir.join("run_results.json"), &bytes)?;
        }
        if let Some((previous, current)) = &self.sources {
            let previous = readable::sources(previous).context("reading state_sources_ref")?;
            let current = readable::sources(current).context("reading sources_ref")?;
            write(state_dir.join("sources.json"), &previous)?;
            write(target_dir.join("sources.json"), &current)?;
        }

        let artifacts = StateArtifacts::try_new_with_target_path(
            &state_dir,
            project.root_project_quoting,
            Some(target_dir),
            // A manifest that is present and unreadable is an error whatever
            // this says; absent means no selector asked for one.
            OnManifestLoadFailure::Ignore,
        )
        .context("loading state artifacts")?;
        anyhow::ensure!(
            self.run_results.is_none() || artifacts.run_results.is_some(),
            "state_run_results_ref is not a run_results.json dbt can read"
        );
        anyhow::ensure!(
            self.sources.is_none() || artifacts.source_freshness_results.is_some(),
            "state_sources_ref is not a sources.json dbt can read"
        );
        // dbt v2 shortens long generated test names, dbt Core does not. Without
        // this, every such test looks new against a dbt Core manifest.
        artifacts.set_test_name_truncations(&project.test_name_truncations);
        Ok(Some(LoadedState {
            artifacts,
            _dir: dir,
        }))
    }
}
