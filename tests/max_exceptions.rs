//! `maxExceptions`, against 127.0.0.1:6391, database 3 (`REDIS_URL` overrides) and skip themselves when it
//! can't be reached.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use laravel_queue::php::{Key, Value};
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{Cache, JobError, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions};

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

macro_rules! redis_or_skip {
    () => {
        match client().await {
            Some(client) => client,
            None => {
                eprintln!("skipped: Redis is not reachable");
                return;
            }
        }
    };
}

fn prefix() -> String {
    format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple())
}

async fn cleanup(client: &redis::Client, prefix: &str) {
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("{prefix}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}

#[tokio::test]
async fn max_exceptions_fails_the_job_before_its_tries_run_out() {
    let client = redis_or_skip!();
    let prefix = prefix();
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    let cache = Cache::redis(client.clone(), client.clone(), format!("{prefix}c-"))
        .await
        .unwrap();
    let command = Value::object("App\\Jobs\\Flaky", [(Key::protected("queue"), Value::Null)]);
    let payload = Payload {
        max_tries: Some(5),
        max_exceptions: Some(2),
        ..Payload::new(&command).unwrap()
    };
    let uuid = queue.dispatch("default", payload, None).await.unwrap();

    let options = WorkerOptions {
        stop_when_empty: true,
        sleep: Duration::from_millis(20),
        cache: Some(cache.clone()),
        ..WorkerOptions::default()
    };
    let mut worker = Worker::new(queue.clone(), options);
    let runs = Arc::new(Mutex::new(0));
    let seen = runs.clone();
    worker.on("App\\Jobs\\Flaky", move |job| {
        *seen.lock().unwrap() += 1;
        async move {
            match job.attempts {
                1 => Err(JobError::Release(Duration::ZERO)),
                _ => Err("boom".into()),
            }
        }
    });
    let failed = Arc::new(Mutex::new(None));
    let record = failed.clone();
    worker.on_failed(move |job, _| {
        *record.lock().unwrap() = Some(job.attempts);
        async {}
    });
    worker.run(std::future::pending()).await;

    assert_eq!(*runs.lock().unwrap(), 3, "a release isn't an exception");
    assert_eq!(*failed.lock().unwrap(), Some(3), "failed with tries left");
    let key = format!("job-exceptions:{uuid}");
    assert_eq!(cache.get(&key).await.unwrap(), None, "the count is cleared");
    cleanup(&client, &prefix).await;
}
