//! `dbt_run` called as a Nexus operation, from a caller workflow on its own
//! worker, through an endpoint on the dev server.

// A workflow's context is not `Send` and its signature is the SDK's.
#![allow(
    clippy::future_not_send,
    clippy::needless_pass_by_ref_mut,
    clippy::significant_drop_tightening
)]

use temporalio_client::tonic::IntoRequest;
use temporalio_client::{WorkflowExecutionStatus, WorkflowListOptions};
use temporalio_common::protos::temporal::api::nexus::v1::{
    EndpointSpec, EndpointTarget, endpoint_target,
};
use temporalio_common::protos::temporal::api::operatorservice::v1::CreateNexusEndpointRequest;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::nexus::{NexusOperationOptions, NexusServiceClientOptions};
use temporalio_sdk::runtime::RuntimeOptions;
use temporalio_sdk::{Runtime, Worker, WorkerOptions, WorkflowContext, WorkflowResult};

use dbt_temporal::nexus::DbtService;

use super::*;

const ENDPOINT: &str = "dbt-endpoint";
const CALLER_QUEUE: &str = "nexus-caller";

/// What an upstream team's workflow looks like: one typed call.
#[workflow]
#[derive(Default)]
struct Caller;

#[workflow_methods]
impl Caller {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        input: DbtRunInput,
    ) -> WorkflowResult<DbtRunOutput> {
        let dbt = ctx.nexus_client(DbtService, NexusServiceClientOptions::new(ENDPOINT).build());
        let options = NexusOperationOptions::builder()
            .schedule_to_close_timeout(std::time::Duration::from_mins(2))
            .build();
        Ok(dbt.execute(DbtService::run, input, options).await?)
    }
}

/// Run `body` against a caller workflow started with `input`, with both workers
/// up and the endpoint in place.
fn called_through_nexus<T, F, Fut>(
    models: &[(String, String)],
    input: DbtRunInput,
    body: F,
) -> Result<T>
where
    F: FnOnce(Client, WorkflowHandle<Client, caller::Run>) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let project = write_project(models)?;
    scenario(&project, 4, |client, task_queue| async move {
        client
            .connection()
            .operator_service()
            .create_nexus_endpoint(
                CreateNexusEndpointRequest {
                    spec: Some(EndpointSpec {
                        name: ENDPOINT.to_string(),
                        description: None,
                        target: Some(EndpointTarget {
                            variant: Some(endpoint_target::Variant::Worker(
                                endpoint_target::Worker {
                                    namespace: "default".to_string(),
                                    task_queue,
                                },
                            )),
                        }),
                    }),
                }
                .into_request(),
            )
            .await
            .context("creating the Nexus endpoint")?;
        // The server acknowledges an endpoint a moment before it can route to it.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let runtime = Runtime::from_current_tokio(RuntimeOptions::default())?;
        let options = WorkerOptions::new(CALLER_QUEUE)
            .register_workflow::<Caller>()
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .build();
        let caller =
            Worker::new(&runtime, client.clone(), options).map_err(|e| anyhow::anyhow!("{e}"))?;
        let handle = client
            .start_workflow(
                Caller::run,
                input,
                WorkflowStartOptions::new(CALLER_QUEUE, "nexus-caller").build(),
            )
            .await?;

        let mut result = None;
        caller
            .run_until(async { result = Some(body(client, handle).await) })
            .await
            .map_err(|e| anyhow::anyhow!("caller worker: {e}"))?;
        result.context("the caller worker stopped before the test body finished")?
    })
}

/// The status of the one `dbt_run` this scenario started, or `None` before it
/// is visible.
async fn dbt_run_status(client: &Client) -> Result<Option<WorkflowExecutionStatus>> {
    use futures::StreamExt as _;

    let mut runs =
        client.list_workflows("WorkflowType = 'dbt_run'", WorkflowListOptions::default());
    Ok(match runs.next().await {
        Some(run) => Some(run?.status()),
        None => None,
    })
}

async fn await_dbt_run(client: &Client, expected: WorkflowExecutionStatus) -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_mins(1), async {
        while dbt_run_status(client).await? != Some(expected) {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        Ok(())
    })
    .await
    .with_context(|| format!("no dbt_run became {expected:?}"))?
}

#[test]
fn a_nexus_caller_gets_the_run_output() -> Result<()> {
    let models = vec![
        ("a".to_string(), "select 1 as id".to_string()),
        ("b".to_string(), "select id from {{ ref('a') }}".to_string()),
    ];
    let output = called_through_nexus(&models, run_input(false), |_, handle| async move {
        Ok(handle
            .get_result(WorkflowGetResultOptions::default())
            .await?)
    })?;
    assert!(output.success);
    assert_eq!(output.node_results.len(), 2);
    assert!(output.artifacts.is_some(), "the caller gets the artifact locations");
    Ok(())
}

/// A run that outgrows its history continues as new. The operation has to
/// follow it to the last execution, not complete with the first.
#[test]
fn a_nexus_operation_follows_a_run_that_continues_as_new() -> Result<()> {
    let models = models_outgrowing_one_history("select 1 as id");
    let output = called_through_nexus(&models, run_input(false), |_, handle| async move {
        Ok(handle
            .get_result(WorkflowGetResultOptions::default())
            .await?)
    })?;
    assert!(output.success);
    assert!(output.node_results_partial, "the run should have handed over at least once");
    Ok(())
}

#[test]
fn cancelling_the_nexus_caller_cancels_the_run() -> Result<()> {
    let slow = "{{ config(materialized='table') }}\n\
                select sum(a.range * b.range) as total \
                from range(120000) as a, range(120000) as b";
    let models = vec![("slow".to_string(), slow.to_string())];
    called_through_nexus(&models, run_input(false), |client, handle| async move {
        await_dbt_run(&client, WorkflowExecutionStatus::Running).await?;
        handle.cancel(WorkflowCancelOptions::default()).await?;
        await_dbt_run(&client, WorkflowExecutionStatus::Canceled).await
    })
}

/// A request no run could satisfy fails at once instead of retrying until the
/// caller's timeout, and starts nothing.
#[test]
fn a_bad_nexus_request_fails_without_starting_a_run() -> Result<()> {
    let models = vec![("a".to_string(), "select 1 as id".to_string())];
    let mut input = run_input(false);
    input.command = "biuld".to_string();
    called_through_nexus(&models, input, |client, handle| async move {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            handle.get_result(WorkflowGetResultOptions::default()),
        )
        .await
        .context("the bad request was retried")?;
        let error = format!("{:?}", result.err().context("the call should have failed")?);
        assert!(error.contains("biuld"), "{error}");
        assert_eq!(dbt_run_status(&client).await?, None);
        Ok(())
    })
}
