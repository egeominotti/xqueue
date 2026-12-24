//! Order saga for the documentation site: `charge` fails, so `reserve` is compensated.
//! Run with `cargo run -p xqueue-workflow --example order_saga`.

use std::sync::Arc;
use xqueue_workflow::{RollbackStatus, SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("order-saga-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("workflows.db");

    // #region docs
    let store = Arc::new(SqliteWorkflowStore::open(&path)?);
    let engine = WorkflowEngine::new(store);

    let order = Workflow::new("order")
        .step(
            "reserve",
            |_| Box::pin(async { Ok(serde_json::json!({ "reserved": true })) }),
            StepOptions {
                compensate: Some(Arc::new(|ctx| {
                    Box::pin(async move {
                        println!("compensated: {}", ctx.step_name);
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step(
            "charge",
            |_| Box::pin(async { Err("card declined".to_string()) }),
            StepOptions::default(),
        );

    engine.register(order);
    let run = engine.start("order", serde_json::json!({ "orderId": 42 })).await?;
    println!("state: {}, rollback: {:?}", run.state.as_str(), run.rollback_status);
    // #endregion

    assert_eq!(run.rollback_status, Some(RollbackStatus::Completed));
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
