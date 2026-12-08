//! `dbt_run` as a [Nexus](https://docs.temporal.io/nexus) operation, so a caller
//! in another namespace can run dbt through a Nexus endpoint.
//!
//! The operation is workflow-backed: the handler starts `dbt_run` on the
//! worker's own task queue and the server completes the operation when that
//! workflow closes. The run therefore outlives the request, shows up as an
//! ordinary `dbt_run` in this namespace, and is cancelled when the caller
//! cancels the operation.

use nexus_rpc::{HandlerError, HandlerErrorRetryBehavior, HandlerErrorType, service};
use temporalio_client::WorkflowIdReusePolicy;
use temporalio_sdk::nexus::{
    NexusContext, TemporalNexusClient, TemporalOperationError, TemporalOperationResult,
    temporal_nexus_service_handler,
};

use crate::types::{DbtCommand, DbtRunInput, DbtRunOutput};
use crate::workflow::DbtRunWorkflow;

/// The Nexus service contract. Rust callers can use it as a typed client;
/// callers in other languages declare the same service and operation names.
#[service(name = "DbtService")]
pub trait DbtService {
    /// Run dbt. Input and output are those of the `dbt_run` workflow.
    #[operation(name = "run")]
    fn run(input: DbtRunInput) -> DbtRunOutput;
}

/// Serves [`DbtService`]. Stateless: everything a run needs is in its input.
#[derive(Debug, Clone, Copy)]
pub struct DbtNexusHandler;

#[temporal_nexus_service_handler(service = DbtService)]
impl DbtNexusHandler {
    #[temporal_operation]
    async fn run(
        &self,
        ctx: NexusContext,
        client: TemporalNexusClient,
        input: DbtRunInput,
    ) -> Result<TemporalOperationResult<DbtRunOutput>, TemporalOperationError> {
        validate(&input)?;
        // The request id is stable across retries of one operation and unique
        // between operations, which is what both halves of this rely on: a
        // retried request finds the run it already started, and because the id
        // is never reused a late cancellation cannot hit somebody else's run.
        // Rejecting duplicates extends that to a run that has already closed,
        // where the default policy would run dbt a second time.
        let options = client
            .workflow_start_options(workflow_id(&ctx.info().request_id))
            .id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
            .build();
        client
            .start_workflow(DbtRunWorkflow::run, input, options)
            .await
    }
}

fn workflow_id(request_id: &str) -> String {
    format!("dbt-run-nexus-{request_id}")
}

/// Refuse input no run could succeed with, before a workflow exists.
///
/// The error is non-retryable because Nexus otherwise retries a failed start
/// until the caller's schedule-to-close timeout, which for a dbt run is hours.
fn validate(input: &DbtRunInput) -> Result<(), HandlerError> {
    if DbtCommand::parse(&input.command).is_none() {
        return Err(bad_request(format!(
            "unknown command {:?}, expected one of: {}",
            input.command,
            DbtCommand::ALL.map(DbtCommand::as_str).join(", ")
        )));
    }
    // Names a location in this worker's artifact store that the run would read
    // back as its own state. Only continue-as-new may set it.
    if input.resume_from.is_some() {
        return Err(bad_request("resume_from cannot be set by a caller".to_string()));
    }
    Ok(())
}

fn bad_request(message: String) -> HandlerError {
    HandlerError::new(HandlerErrorType::BadRequest, message)
        .with_retry_behavior(HandlerErrorRetryBehavior::NonRetryable)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn input(json: serde_json::Value) -> DbtRunInput {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn a_default_input_is_accepted() {
        assert!(validate(&input(serde_json::json!({}))).is_ok());
    }

    #[test]
    fn an_unknown_command_is_refused_without_retry() {
        let error = validate(&input(serde_json::json!({"command": "biuld"}))).unwrap_err();
        assert_eq!(error.error_type(), HandlerErrorType::BadRequest);
        assert_eq!(error.effective_retry_behavior(), HandlerErrorRetryBehavior::NonRetryable);
        assert!(error.message().contains("biuld"), "{}", error.message());
        assert!(error.message().contains("build"), "{}", error.message());
    }

    #[test]
    fn retries_of_one_request_address_one_run() {
        assert_eq!(workflow_id("abc"), workflow_id("abc"));
        assert_ne!(workflow_id("abc"), workflow_id("abd"));
    }
}
