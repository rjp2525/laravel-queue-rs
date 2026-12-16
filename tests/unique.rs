//! Releasing `ShouldBeUnique` locks, against 127.0.0.1:6391, database 3 (`REDIS_URL` overrides) and skip themselves when it
//! can't be reached.

use std::sync::{Arc, Mutex};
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

const LOCK: &str = "laravel_unique_job:App\\Jobs\\Unique:7";

fn php_string(s: &str) -> String {
    format!("s:{}:\"{s}\";", s.len())
}

/// Runs one Laravel 13 unique job dispatched with `owner` (none before 13) on attempt
/// `attempt`, and tells whether its lock, held by `holder`, is left.
async fn run(
    attempt: u32,
    owner: Option<&str>,
    holder: &str,
    until_processing: bool,
    result: fn() -> Result<(), JobError>,
) -> Option<bool> {
    let client = client().await?;
    let prefix = prefix();
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    let cache = Cache::redis(client.clone(), client.clone(), format!("{prefix}c-"))
        .await
        .unwrap();
    let mut hidden = serde_json::json!({
        "laravel_unique_job_cache_store": php_string("redis"),
        "laravel_unique_job_key": php_string(LOCK),
    });
    if let Some(owner) = owner {
        hidden["laravel_unique_job_lock_owner"] = php_string(owner).into();
    }
    let command = Value::object(
        "App\\Jobs\\Unique",
        [(Key::protected("queue"), Value::Null)],
    );
    let payload = Payload {
        max_tries: Some(3),
        backoff: Some("60".into()),
        log_context: Some(serde_json::json!({"data": [], "hidden": hidden})),
        ..Payload::new(&command).unwrap()
    };
    let mut json: serde_json::Value =
        serde_json::from_str(&payload.to_json(laravel_queue::LaravelVersion::V13).unwrap())
            .unwrap();
    json["attempts"] = (attempt - 1).into();
    queue.push("default", &json.to_string()).await.unwrap();

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let lock = format!("{prefix}c-{LOCK}");
    let () = conn.set(&lock, holder).await.unwrap();
    let held_while_running = Arc::new(Mutex::new(None));
    let seen = held_while_running.clone();
    let check = client.clone();
    let lock_key = lock.clone();
    let options = WorkerOptions {
        stop_when_empty: true,
        cache: Some(cache),
        unique_until_processing: if until_processing {
            vec!["App\\Jobs\\Unique".into()]
        } else {
            vec![]
        },
        ..WorkerOptions::default()
    };
    let mut worker = Worker::new(queue, options);
    worker.on("App\\Jobs\\Unique", move |_| {
        let (seen, check, lock_key) = (seen.clone(), check.clone(), lock_key.clone());
        async move {
            let mut conn = check.get_multiplexed_async_connection().await.unwrap();
            *seen.lock().unwrap() = Some(conn.exists::<_, bool>(&lock_key).await.unwrap());
            result()
        }
    });
    worker
        .run(tokio::time::sleep(Duration::from_millis(300)))
        .await;
    let left: bool = conn.exists(&lock).await.unwrap();
    if until_processing && held_while_running.lock().unwrap().is_some() {
        assert_eq!(
            *held_while_running.lock().unwrap(),
            Some(left),
            "an until-processing lock is settled before the handler runs"
        );
    }
    cleanup(&client, &prefix).await;
    Some(left)
}

fn ok() -> Result<(), JobError> {
    Ok(())
}

fn boom() -> Result<(), JobError> {
    Err("boom".into())
}

fn fail() -> Result<(), JobError> {
    Err(JobError::Fail("no".into()))
}

fn release() -> Result<(), JobError> {
    Err(JobError::Release(Duration::from_secs(60)))
}

/// Name, attempt, owner, lock holder, until processing, outcome and whether the lock is left.
type Case = (
    &'static str,
    u32,
    Option<&'static str>,
    &'static str,
    bool,
    fn() -> Result<(), JobError>,
    bool,
);

#[tokio::test]
async fn unique_locks_are_released_like_call_queued_handler() {
    if client().await.is_none() {
        eprintln!("skipped: Redis is not reachable");
        return;
    }
    let cases: [Case; 9] = [
        (
            "success with owner",
            1,
            Some("own"),
            "own",
            false,
            ok,
            false,
        ),
        (
            "someone else's lock",
            1,
            Some("own"),
            "newer",
            false,
            ok,
            true,
        ),
        (
            "success without owner is forced",
            1,
            None,
            "any",
            false,
            ok,
            false,
        ),
        ("retried keeps it", 1, Some("own"), "own", false, boom, true),
        (
            "released keeps it",
            1,
            Some("own"),
            "own",
            false,
            release,
            true,
        ),
        ("failed for good", 1, Some("own"), "own", false, fail, false),
        (
            "until processing goes first",
            1,
            Some("own"),
            "own",
            true,
            boom,
            false,
        ),
        (
            "until processing retry with owner",
            2,
            Some("own"),
            "own",
            true,
            release,
            false,
        ),
        (
            "until processing retry without owner",
            2,
            None,
            "any",
            true,
            ok,
            true,
        ),
    ];
    for (name, attempt, owner, holder, until_processing, result, left) in cases {
        assert_eq!(
            run(attempt, owner, holder, until_processing, result).await,
            Some(left),
            "{name}"
        );
    }
}
