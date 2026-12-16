//! Native batches in chains from Laravel Go and Laravel Rust, kept in SQLite, against a real
//! Redis on 127.0.0.1:6391, database 3 (`REDIS_URL` overrides). Skipped when it can't be reached.
#![cfg(feature = "sqlite")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::redis;
use laravel_queue::sqlx::{self, AnyPool, any::AnyPoolOptions};
use laravel_queue::{NativeBatches, NativeQueue, Worker, WorkerOptions};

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

/// The tables as Laravel Go's `queue.CreateTables` creates them on SQLite.
async fn sqlite() -> AnyPool {
    sqlx::any::install_default_drivers();
    let pool = AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    for table in [
        "CREATE TABLE job_batches (id varchar(36) PRIMARY KEY NOT NULL, name varchar(255), total_jobs integer NOT NULL, pending_jobs integer NOT NULL, failed_jobs integer NOT NULL, options text NOT NULL, created_at datetime NOT NULL, cancelled_at datetime, finished_at datetime)",
        "CREATE TABLE job_batch_jobs (batch_id varchar(36) NOT NULL, job_id varchar(36) NOT NULL, status varchar(16) NOT NULL, PRIMARY KEY (batch_id, job_id))",
    ] {
        sqlx::query(table).execute(&pool).await.unwrap();
    }
    pool
}

/// Job A whose chain goes on to a batch of `members` and then D, in Laravel Go's shape (links
/// nested as `{"job":{...}}`, callbacks named by `job`) or Laravel Rust's (flat links, callbacks
/// named by `callback`).
fn chain_with_batch(rust: bool, members: &[&str], options: &str) -> String {
    let link = |id: &str, job: &str| {
        let flat = format!(r#"{{"id":"{id}","job":"{job}","data":null}}"#);
        if rust {
            flat
        } else {
            format!(r#"{{"job":{flat}}}"#)
        }
    };
    let options = if rust {
        options.replace(r#""job":"#, r#""callback":"#)
    } else {
        options.to_owned()
    };
    let jobs: Vec<String> = members
        .iter()
        .enumerate()
        .map(|(i, job)| format!(r#"{{"jobs":[{}]}}"#, link(&format!("m{i}"), job)))
        .collect();
    format!(
        r#"{{"version":1,"id":"a","job":"app.A","data":{{}},"dispatched_at":1,"chain":{{"jobs":[{{"batch":{{"id":"batch-1","jobs":[{}],"options":{options}}}}},{}]}}}}"#,
        jobs.join(","),
        link("d", "app.D")
    )
}

/// Runs `stored` until the queue is empty and returns what ran, callbacks included.
async fn run(client: &redis::Client, pool: &AnyPool, stored: &str) -> Vec<String> {
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let native = Arc::new(NativeQueue::connect(client.clone(), None).await.unwrap());
    native.push(&queue, stored, Duration::ZERO).await.unwrap();
    let ran = Arc::new(Mutex::new(Vec::new()));
    let mut worker = Worker::new(
        native,
        WorkerOptions {
            queue,
            stop_when_empty: true,
            sleep: Duration::from_millis(50),
            native_batches: Some(
                NativeBatches::new(pool.clone(), "job_batches", "job_batch_jobs").unwrap(),
            ),
            ..WorkerOptions::default()
        },
    );
    for name in ["app.A", "app.B", "app.C", "app.D", "app.Boom"] {
        let ran = ran.clone();
        worker.on(name, move |job| {
            let ran = ran.clone();
            async move {
                ran.lock().unwrap().push(job.name().to_owned());
                if job.name() == "app.Boom" {
                    return Err("boom".into());
                }
                Ok(())
            }
        });
    }
    let calls = ran.clone();
    worker.on_callback("app.Done", move |call| {
        let calls = calls.clone();
        async move {
            assert_eq!(call.batch.as_ref().unwrap().id, "batch-1");
            let entry = match &call.error {
                Some(error) => format!("{}:{error}", call.method),
                None => call.method.to_owned(),
            };
            calls.lock().unwrap().push(entry);
            Ok(())
        }
    });
    worker.run(std::future::pending()).await;
    ran.lock().unwrap().clone()
}

/// Pending, failed, cancelled, finished, the members' statuses and the options of `batch-1`.
async fn batch(pool: &AnyPool) -> (i64, i64, bool, bool, String, String) {
    let (pending, failed, cancelled, finished, options): (i64, i64, i64, i64, String) =
        sqlx::query_as("SELECT pending_jobs, failed_jobs, cancelled_at IS NOT NULL, finished_at IS NOT NULL, options FROM job_batches WHERE id = 'batch-1'")
            .fetch_one(pool)
            .await
            .unwrap();
    let statuses: Vec<(String,)> = sqlx::query_as(
        "SELECT status FROM job_batch_jobs WHERE batch_id = 'batch-1' ORDER BY job_id",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let statuses: Vec<String> = statuses.into_iter().map(|(s,)| s).collect();
    (
        pending,
        failed,
        cancelled != 0,
        finished != 0,
        statuses.join(","),
        options,
    )
}

#[tokio::test]
async fn runs_a_batch_in_a_chain_and_continues_after_it() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    for rust in [false, true] {
        let pool = sqlite().await;
        let stored = chain_with_batch(
            rust,
            &["app.B", "app.C"],
            r#"{"then":[{"job":"app.Done","data":null}],"finally":[{"job":"app.Done","data":null}]}"#,
        );
        let ran = run(&client, &pool, &stored).await;
        assert_eq!(
            ran,
            ["app.A", "app.B", "app.C", "then", "finally", "app.D"],
            "rust: {rust}"
        );
        let (pending, failed, cancelled, finished, statuses, options) = batch(&pool).await;
        assert_eq!(
            (pending, failed, cancelled, finished, statuses.as_str()),
            (0, 0, false, true, "succeeded,succeeded")
        );
        if rust {
            assert!(
                options.contains(r#""continuation":{"chain":{"jobs":[{"data":null,"id":"d""#),
                "{options}"
            );
        } else {
            assert!(
                options.contains(r#""next":{"jobs":[{"job":{"data":null,"id":"d""#),
                "{options}"
            );
        }
    }
}

#[tokio::test]
async fn cancels_a_batch_when_a_job_fails() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    for rust in [false, true] {
        let pool = sqlite().await;
        let stored = chain_with_batch(
            rust,
            &["app.B", "app.Boom", "app.C"],
            r#"{"then":[{"job":"app.Done","data":null}],"catch":[{"job":"app.Done","data":null}],"finally":[{"job":"app.Done","data":null}]}"#,
        );
        let ran = run(&client, &pool, &stored).await;
        assert_eq!(
            ran,
            ["app.A", "app.B", "app.Boom", "catch:boom", "finally"],
            "rust: {rust}"
        );
        let (pending, failed, cancelled, finished, statuses, _) = batch(&pool).await;
        assert_eq!(
            (pending, failed, cancelled, finished, statuses.as_str()),
            (1, 1, true, true, "succeeded,failed,skipped")
        );
    }
}

#[tokio::test]
async fn an_empty_batch_finishes_on_the_spot() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let pool = sqlite().await;
    let stored = chain_with_batch(
        false,
        &[],
        r#"{"then":[{"job":"app.Done","data":null}],"finally":[{"job":"app.Done","data":null}]}"#,
    );
    let ran = run(&client, &pool, &stored).await;
    assert_eq!(ran, ["app.A", "then", "finally", "app.D"]);
    let (pending, _, _, finished, ..) = batch(&pool).await;
    assert_eq!((pending, finished), (0, true));
}

#[tokio::test]
async fn refuses_bad_table_names() {
    let pool = sqlite().await;
    assert!(NativeBatches::new(pool.clone(), "job_batches", "x; DROP TABLE users").is_err());
    assert!(NativeBatches::new(pool, "job_batches", "job_batch_jobs").is_ok());
}
