//! Add one job and process it. Needs a broker on 127.0.0.1:6789.
//! Run: `cargo run -p xqueue-client --example quickstart`

// #region docs
use serde_json::json;
use xqueue_client::{
    AddJobOptions, ClientTransport, ConnectionOptions, Queue, Worker, WorkerOptions,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = ClientTransport::connect_tcp(ConnectionOptions::default()).await?;

    let worker = Worker::start("emails", broker.clone(), WorkerOptions::default(), |job| {
        Box::pin(async move {
            println!("sent to {}", job.data["to"].as_str().unwrap_or("nobody"));
            Ok(json!({ "sent": true }))
        })
    })
    .await?;

    let queue = Queue::new("emails", broker);
    let email = json!({ "to": "user@example.com" });
    let id = queue
        .add("welcome", email, AddJobOptions::default())
        .await?;

    queue.wait_job(&id, 10_000).await?;
    worker.close().await?;
    Ok(())
}
// #endregion
