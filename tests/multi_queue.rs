//! Workers on several queues in priority order, against a real Redis on 127.0.0.1:6391,
//! database 3 (`REDIS_URL` overrides). Skipped when it can't be reached.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use laravel_queue::php::Value;
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{
    Driver, LaravelConfig, LaravelQueue, NativeQueue, Payload, Worker, WorkerOptions,
};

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

async fn cleanup(client: &redis::Client, pattern: &str) {
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(pattern).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}

async fn laravel(
    client: &redis::Client,
    block_for: Option<Duration>,
) -> (Arc<LaravelQueue>, String) {
    let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        block_for,
        ..LaravelConfig::default()
    };
    let queue = LaravelQueue::connect(client.clone(), config).await.unwrap();
    (Arc::new(queue), prefix)
}

async fn work<D: Driver>(driver: Arc<D>, queue: &str, names: &[&str]) -> Vec<String> {
    let ran = Arc::new(Mutex::new(Vec::new()));
    let mut worker = Worker::new(
        driver,
        WorkerOptions {
            queue: queue.into(),
            stop_when_empty: true,
            ..WorkerOptions::default()
        },
    );
    for name in names {
        let ran = ran.clone();
        worker.on(name, move |job| {
            let ran = ran.clone();
            async move {
                ran.lock().unwrap().push(job.queue.clone());
                Ok(())
            }
        });
    }
    worker.run(std::future::pending()).await;
    ran.lock().unwrap().clone()
}

#[tokio::test]
async fn laravel_queues_in_priority_order() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let (queue, prefix) = laravel(&client, None).await;
    let command = Value::object("App\\Jobs\\Ping", [("n", Value::Int(1))]);
    for name in ["low", "default", "high", "low"] {
        queue
            .dispatch(name, Payload::new(&command).unwrap(), None)
            .await
            .unwrap();
    }
    let ran = work(queue, "high,default,low", &["App\\Jobs\\Ping"]).await;
    assert_eq!(ran, ["high", "default", "low", "low"]);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn only_the_first_laravel_queue_blocks() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let (queue, prefix) = laravel(&client, Some(Duration::from_secs(1))).await;
    let command = Value::object("App\\Jobs\\Ping", [("n", Value::Int(1))]);
    for _ in 0..2 {
        queue
            .dispatch("low", Payload::new(&command).unwrap(), None)
            .await
            .unwrap();
    }

    let started = Instant::now();
    let job = queue.pop("high,low").await.unwrap().unwrap();
    assert_eq!(job.queue, "low");
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "high blocked"
    );
    // Like Laravel, right after a lower queue had a job the first one doesn't wait.
    let started = Instant::now();
    assert_eq!(queue.pop("high,low").await.unwrap().unwrap().queue, "low");
    assert!(started.elapsed() < Duration::from_millis(500));
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn native_queues_in_priority_order() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let id = uuid::Uuid::new_v4().simple().to_string();
    let (high, low) = (format!("high-{id}"), format!("low-{id}"));
    let native = Arc::new(
        NativeQueue::connect(client.clone(), Some(Duration::from_millis(200)))
            .await
            .unwrap(),
    );
    for name in [&low, &high, &low] {
        native
            .dispatch(name, "ping", &serde_json::json!({}), Duration::ZERO)
            .await
            .unwrap();
    }
    let ran = work(native.clone(), &format!("{high},{low}"), &["ping"]).await;
    assert_eq!(ran, [high.clone(), low.clone(), low.clone()]);

    // An empty pop waits on every queue it lists.
    let waiting = {
        let native = native.clone();
        let queues = format!("{high},{low}");
        tokio::spawn(async move { native.pop(&queues).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    native
        .dispatch(&low, "ping", &serde_json::json!({}), Duration::ZERO)
        .await
        .unwrap();
    let job = waiting.await.unwrap().unwrap().unwrap();
    assert_eq!(job.queue, low);
    native.delete(&job).await.unwrap();

    cleanup(&client, &format!("queues:{{*-{id}}}*")).await;
}
