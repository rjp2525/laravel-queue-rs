//! Laravel PHP chains, against a real Redis on 127.0.0.1:6391, database 3 (`REDIS_URL`
//! overrides). Skipped when it can't be reached.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{LaravelConfig, LaravelQueue, Worker, WorkerOptions};

async fn client() -> Option<redis::Client> {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6391/3".into());
    let client = redis::Client::open(url).ok()?;
    let mut conn = tokio::time::timeout(
        Duration::from_secs(1),
        client.get_multiplexed_async_connection(),
    )
    .await
    .ok()?
    .ok()?;
    let _: String = redis::cmd("PING").query_async(&mut conn).await.ok()?;
    Some(client)
}

async fn run(
    queue: Arc<LaravelQueue>,
    ran: &Arc<Mutex<Vec<String>>>,
    failed: &Arc<Mutex<Vec<String>>>,
) {
    let mut worker = Worker::new(
        queue,
        WorkerOptions {
            queue: "x".into(),
            stop_when_empty: true,
            sleep: Duration::from_millis(10),
            ..WorkerOptions::default()
        },
    );
    for name in [
        "App\\Jobs\\ChainA",
        "App\\Jobs\\ChainB",
        "App\\Jobs\\ChainC",
    ] {
        let ran = ran.clone();
        worker.on(name, move |job| {
            let ran = ran.clone();
            async move {
                let label = job
                    .command()
                    .and_then(|c| c.get("label"))
                    .and_then(|l| l.as_str());
                ran.lock()
                    .unwrap()
                    .push(format!("{} {}", job.name(), label.unwrap_or("")));
                Ok(())
            }
        });
    }
    let failed = failed.clone();
    worker.on_failed(move |_, error| {
        let failed = failed.clone();
        async move { failed.lock().unwrap().push(error.to_string()) }
    });
    worker.run(std::future::pending()).await;
}

#[tokio::test]
async fn runs_a_chain_dispatched_by_laravel() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/laravel13_chain.json")).unwrap();
    let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    queue
        .push("x", fixture["first"].as_str().unwrap())
        .await
        .unwrap();

    let (ran, failed) = Default::default();
    run(queue.clone(), &ran, &failed).await;
    // The last job was chained with ->delay(1).
    tokio::time::sleep(Duration::from_millis(1100)).await;
    run(queue, &ran, &failed).await;

    assert_eq!(
        *ran.lock().unwrap(),
        [
            "App\\Jobs\\ChainA one",
            "App\\Jobs\\ChainB two",
            "App\\Jobs\\ChainC three"
        ]
    );
    assert!(failed.lock().unwrap().is_empty(), "{failed:?}");

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("{prefix}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}
