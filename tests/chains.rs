//! Native chains from Laravel Go and Laravel Rust, against a real Redis on 127.0.0.1:6391,
//! database 3 (`REDIS_URL` overrides). Skipped when it can't be reached.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{NativeQueue, Worker, WorkerOptions};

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

async fn run_chain(
    client: &redis::Client,
    stored: &str,
    queue: &str,
) -> (Vec<String>, Vec<String>) {
    let native = Arc::new(NativeQueue::connect(client.clone(), None).await.unwrap());
    native.push(queue, stored, Duration::ZERO).await.unwrap();

    let ran = Arc::new(Mutex::new(Vec::new()));
    let failed = Arc::new(Mutex::new(Vec::new()));
    let mut worker = Worker::new(
        native,
        WorkerOptions {
            queue: queue.into(),
            stop_when_empty: true,
            sleep: Duration::from_millis(50),
            ..WorkerOptions::default()
        },
    );
    for name in ["first", "second", "third"] {
        let ran = ran.clone();
        worker.on(name, move |job| {
            let ran = ran.clone();
            async move {
                ran.lock().unwrap().push(job.name().to_owned());
                Ok(())
            }
        });
    }
    let seen = failed.clone();
    worker.on_failed(move |_, error| {
        let seen = seen.clone();
        async move { seen.lock().unwrap().push(error.to_string()) }
    });
    worker.run(std::future::pending()).await;

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("queues:{{{queue}}}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
    let ran = ran.lock().unwrap().clone();
    let failed = failed.lock().unwrap().clone();
    (ran, failed)
}

#[tokio::test]
async fn continues_laravel_go_and_laravel_rust_chains() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let go = format!(
        r#"{{"version":1,"id":"a","job":"first","data":{{}},"dispatched_at":1,"chain":{{"jobs":[{{"job":{{"id":"n","job":"second","data":null}}}},{{"job":{{"id":"m","job":"third","data":null}}}}],"queue":"{queue}"}}}}"#
    );
    let rust = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"chain":{"jobs":[{"id":"n","job":"second","data":null},{"id":"m","job":"third","data":null}]}}"#;
    for stored in [go.as_str(), rust] {
        let (ran, failed) = run_chain(&client, stored, &queue).await;
        assert_eq!(ran, ["first", "second", "third"]);
        assert!(failed.is_empty(), "{failed:?}");
    }
}

#[tokio::test]
async fn fails_a_chain_that_continues_with_a_batch_without_batches() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let stored = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"chain":{"jobs":[{"batch":{"id":"b"}}]}}"#;
    let (ran, failed) = run_chain(&client, stored, &queue).await;
    assert_eq!(ran, ["first"]);
    assert_eq!(failed.len(), 1);
    assert!(failed[0].contains("keeps no batches"), "{}", failed[0]);
}

#[tokio::test]
async fn fails_a_batched_job_without_batches() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let stored =
        r#"{"version":1,"id":"b","job":"first","data":null,"dispatched_at":1,"batch":"batch-1"}"#;
    let (ran, failed) = run_chain(&client, stored, &queue).await;
    assert!(ran.is_empty(), "{ran:?}");
    assert_eq!(failed.len(), 1);
    assert!(failed[0].contains("keeps no batches"), "{}", failed[0]);
}

#[tokio::test]
async fn calls_a_chains_catch_callbacks_when_a_job_fails() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let native = Arc::new(NativeQueue::connect(client, None).await.unwrap());
    let stored = r#"{"version":1,"id":"a","job":"broken","data":null,"dispatched_at":1,"chain":{"jobs":[{"id":"n","job":"second","data":null}],"catch":[{"id":"c","job":"on_catch","data":{"x":1}},{"callback":"missing","data":null}]}}"#;
    native.push(&queue, stored, Duration::ZERO).await.unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut worker = Worker::new(
        native,
        WorkerOptions {
            queue,
            stop_when_empty: true,
            sleep: Duration::from_millis(50),
            ..WorkerOptions::default()
        },
    );
    worker.on("broken", |_| async { Err("boom".into()) });
    let seen = calls.clone();
    worker.on_callback("on_catch", move |call| {
        let seen = seen.clone();
        async move {
            let call = (
                call.method,
                call.data.clone(),
                call.error.clone(),
                call.batch.is_none(),
            );
            seen.lock().unwrap().push(call);
            Ok(())
        }
    });
    worker.run(std::future::pending()).await;
    let calls = calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        [(
            "catch",
            serde_json::json!({"x": 1}),
            Some("boom".to_owned()),
            true
        )]
    );
}
