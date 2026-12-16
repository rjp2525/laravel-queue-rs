//! Queued closures from Laravel, against a real Redis on 127.0.0.1:6391, database 3
//! (`REDIS_URL` overrides). Skipped when it can't be reached.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{Encrypter, LaravelConfig, LaravelQueue, Worker, WorkerOptions, php};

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

#[tokio::test]
async fn routes_named_closures_and_fails_tampered_ones() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/queued_closures.json")).unwrap();
    let encrypter =
        Encrypter::from_app_key(fixtures["key"].as_str().unwrap(), "aes-256-cbc").unwrap();
    let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    let named = fixtures["use"].to_string();
    for body in [
        named.clone(),
        named.replace("A-1001", "A-9999"),
        fixtures["plain"].to_string(),
    ] {
        queue.push("default", &body).await.unwrap();
    }

    let (ran, failed) = (
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Mutex::new(Vec::new())),
    );
    let mut worker = Worker::new(
        queue,
        WorkerOptions {
            stop_when_empty: true,
            encrypter: Some(encrypter.clone()),
            ..WorkerOptions::default()
        },
    );
    let seen = ran.clone();
    worker.on("ship-order", move |job| {
        let (seen, encrypter) = (seen.clone(), encrypter.clone());
        async move {
            let closure = job.closure(Some(&encrypter))?;
            let order = closure
                .uses
                .get("order")
                .and_then(php::Value::as_str)
                .unwrap_or("");
            seen.lock().unwrap().push(order.to_owned());
            Ok(())
        }
    });
    let seen = failed.clone();
    worker.on_failed(move |_, error| {
        let seen = seen.clone();
        async move { seen.lock().unwrap().push(error.to_string()) }
    });
    worker.run(std::future::pending()).await;

    assert_eq!(*ran.lock().unwrap(), ["A-1001"]);
    let failed = failed.lock().unwrap().clone();
    assert_eq!(failed.len(), 2, "{failed:?}");
    assert!(failed[0].contains("modified"), "{}", failed[0]);
    assert!(failed[1].contains("no handler"), "{}", failed[1]);

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("{prefix}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}
